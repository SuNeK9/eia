#!/usr/bin/env python3
"""Synthetic Zipfian read/fill workload with actual eviction and hit accounting."""
import argparse
import bisect
import csv
import json
import random
import shutil
import statistics
import sys
import time
from pathlib import Path
from urllib.request import urlopen

from bench_protocol import MemClient, RespClient
from tcp_compare import quantile, rss, server

SERVERS = {'eia-lru': ('eia', 'lru'), 'eia-gdsf': ('eia', 'gdsf'),
           'eia-adaptive': ('eia', 'adaptive'), 'redis': ('redis-server', 'allkeys-lru'),
           'valkey': ('valkey-server', 'allkeys-lru'), 'memcached': ('memcached', 'default')}


def workload(count, keyspace, warmup):
    rng = random.Random(19)
    weights = [1 / ((rank + 1) ** 1.1) for rank in range(keyspace // 2)]
    total = sum(weights)
    cumulative = []
    running = 0.0
    for weight in weights:
        running += weight / total
        cumulative.append(running)
    for index in range(warmup + count):
        # A cold tail makes every policy face sustained pressure; the other 80%
        # follows a deterministic Zipf(alpha=1.1) distribution with a phase shift.
        rank = (rng.randrange(keyspace // 2) if rng.random() < 0.2 else
                min(len(cumulative) - 1, bisect.bisect_left(cumulative, rng.random())))
        key_id = rank + (keyspace // 2 if index >= (warmup + count) // 2 else 0)
        size = 64 if key_id % 2 else 16 * 1024
        cost = 10_000 if size == 64 else 100  # explicit synthetic/assumed µUSD
        yield f'pressure:{key_id}', size, cost


def info_stats(client):
    info = client.command('INFO', 'stats').decode()
    result = {}
    for line in info.splitlines():
        if ':' in line:
            key, value = line.split(':', 1)
            result[key] = value.strip()
    return result


def eia_metrics(pid):
    args = Path(f'/proc/{pid}/cmdline').read_bytes().split(b'\0')
    port = int(args[args.index(b'--metrics-port') + 1])
    lines = urlopen(f'http://127.0.0.1:{port}/metrics', timeout=5).read().decode().splitlines()
    return {line.split(' ', 1)[0]: int(line.split(' ', 1)[1]) for line in lines
            if line.startswith(('eia_evictions_total ', 'eia_expirations_total '))}


def run(args, name, binary, policy, round_number, trace):
    with server(binary, policy, args.max_bytes) as (port, pid):
        client = MemClient(port) if binary == 'memcached' else RespClient(port)
        try:
            hits = misses = hit_bytes = requested_bytes = estimated_cost = 0
            latencies = []
            before = None
            start = None
            for index, (key, size, cost) in enumerate(trace):
                if index == args.warmup_ops:
                    if binary == 'eia':
                        client.command('COST.STATS', 'RESET')
                        before = eia_metrics(pid)
                    else:
                        before = client.stats() if binary == 'memcached' else info_stats(client)
                    start = time.perf_counter()
                value = b'x' * size
                begin = time.perf_counter_ns()
                result = client.get(key) if binary == 'memcached' else client.command('GET', key)
                if result is None:
                    if binary == 'memcached':
                        client.set(key, value)
                    elif binary == 'eia':
                        client.command('SET', key, value, 'COST_MICROUSD', cost)
                    else:
                        client.command('SET', key, value)
                    if start is not None:
                        misses += 1
                        estimated_cost += cost
                elif start is not None:
                    hits += 1
                    hit_bytes += size
                if start is not None:
                    requested_bytes += size
                    latencies.append((time.perf_counter_ns() - begin) / 1000)
            elapsed = time.perf_counter() - start
            if binary == 'eia':
                stats = json.loads(client.command('COST.STATS'))
                # The client independently counts hits/misses to detect harness drift.
                if stats['production']['hits'] != hits or stats['production']['misses'] != misses:
                    raise RuntimeError(f'EIA hit accounting differs: {stats["production"]} vs {hits=} {misses=}')
                if int(stats['production']['estimated_cost_micro_usd']) != estimated_cost:
                    raise RuntimeError('EIA recomputation cost differs from the assumed miss cost')
                # Evictions/expirations are exported as metrics, not COST.STATS fields.
                after = eia_metrics(pid)
                evictions = after['eia_evictions_total'] - before['eia_evictions_total']
                expirations = after['eia_expirations_total'] - before['eia_expirations_total']
            else:
                after = client.stats() if binary == 'memcached' else info_stats(client)
                field = 'evictions' if binary == 'memcached' else 'evicted_keys'
                evictions = int(after.get(field, 0)) - int(before.get(field, 0))
                expirations = 0  # No TTL in this workload.
            return dict(round=round_number, server=name, policy=policy, ops=args.ops,
                        ops_s=round(args.ops / elapsed, 2), p50_us=round(quantile(latencies, 50), 2),
                        p95_us=round(quantile(latencies, 95), 2), p99_us=round(quantile(latencies, 99), 2),
                        hits=hits, misses=misses, hit_rate_pct=round(hits * 100 / args.ops, 3),
                        byte_hit_rate_pct=round(hit_bytes * 100 / requested_bytes, 3),
                        evictions=evictions, expirations=expirations,
                        assumed_recomputation_micro_usd=estimated_cost if binary == 'eia' else 'NA',
                        rss_bytes=rss(pid), peak_rss_bytes=rss(pid, 'VmHWM:'))
        finally:
            client.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--rounds', type=int, default=5)
    ap.add_argument('--ops', type=int, default=20000)
    ap.add_argument('--warmup-ops', type=int, default=2000)
    ap.add_argument('--keyspace', type=int, default=10000)
    ap.add_argument('--max-bytes', type=int, default=2 * 1024 * 1024)
    ap.add_argument('--servers', default=','.join(SERVERS))
    ap.add_argument('--raw-csv', required=True)
    ap.add_argument('--summary-md', required=True)
    args = ap.parse_args()
    if min(args.rounds, args.ops, args.keyspace, args.max_bytes) < 1 or args.keyspace < 2 or args.warmup_ops < 0:
        ap.error('invalid run settings')
    selected = []
    for name in args.servers.split(','):
        if name not in SERVERS:
            ap.error(f'unknown server {name}')
        binary, policy = SERVERS[name]
        if binary != 'eia' and not shutil.which(binary):
            print(f'SKIP {name}: {binary} unavailable', file=sys.stderr)
        else:
            selected.append((name, binary, policy))
    if not selected:
        ap.error('no requested server binary is available')
    trace = list(workload(args.ops, args.keyspace, args.warmup_ops))
    rows = []
    Path(args.raw_csv).parent.mkdir(parents=True, exist_ok=True)
    try:
        for round_number in range(1, args.rounds + 1):
            order = selected[(round_number - 1) % len(selected):] + selected[:(round_number - 1) % len(selected):]
            for name, binary, policy in order:
                row = run(args, name, binary, policy, round_number, trace)
                rows.append(row)
                print(f'{round_number} {name} hits={row["hits"]} evictions={row["evictions"]} '
                      f'ops/s={row["ops_s"]}', file=sys.stderr)
    finally:
        with open(args.raw_csv, 'w', newline='') as out:
            writer = csv.DictWriter(out, fieldnames=list(rows[0]) if rows else ['round'])
            writer.writeheader()
            writer.writerows(rows)
        with open(args.summary_md, 'w') as out:
            out.write('# Track 2 — Synthetic eviction pressure\n\n')
            out.write('Zipf α=1.1 plus 20% uniform tail, phase shift, 64 B/16 KiB values. '
                      'Small objects assume 10,000 µUSD recomputation; large ones assume 100 µUSD. '
                      'External cost is NA. Logical GET latency includes fill SET on miss. '
                      'External policies: Redis/Valkey allkeys-lru; Memcached default.\n\n')
            out.write('| Server | Runs | ops/s min/median/max | median p50/p95/p99 µs | '
                      'median hits/misses | hit/byte-hit % | evictions/expirations | assumed cost µUSD | RSS MiB |\n')
            out.write('|---|---:|---:|---:|---:|---:|---:|---:|---:|\n')
            for name in [item[0] for item in selected]:
                subset = [r for r in rows if r['server'] == name]
                if not subset:
                    continue
                med = lambda field: statistics.median(float(r[field]) for r in subset)
                rates = [r['ops_s'] for r in subset]
                cost = 'NA' if name in ('redis', 'valkey', 'memcached') else f'{med("assumed_recomputation_micro_usd"):.0f}'
                out.write(f'| {name} | {len(subset)} | {min(rates):.0f}/{statistics.median(rates):.0f}/{max(rates):.0f} | '
                          f'{med("p50_us"):.1f}/{med("p95_us"):.1f}/{med("p99_us"):.1f} | '
                          f'{med("hits"):.0f}/{med("misses"):.0f} | '
                          f'{med("hit_rate_pct"):.1f}/{med("byte_hit_rate_pct"):.1f} | '
                          f'{med("evictions"):.0f}/{med("expirations"):.0f} | {cost} | '
                          f'{med("rss_bytes")/1048576:.2f} |\n')


if __name__ == '__main__':
    main()
