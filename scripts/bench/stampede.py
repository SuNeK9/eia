#!/usr/bin/env python3
"""End-to-end EIA lease stampede with a measured uncoalesced baseline."""
import argparse
import concurrent.futures
import csv
import json
import statistics
import threading
import time
from pathlib import Path

from bench_protocol import RespClient
from tcp_compare import quantile, rss, server


def cycle(port, clients, key, delay_ms, cost, leased):
    barrier = threading.Barrier(clients)

    def request(_index):
        conn = RespClient(port)
        waited = False
        waits = 0
        fills = 0
        start = time.perf_counter_ns()
        try:
            barrier.wait(timeout=10)
            if not leased:
                if conn.command('GET', key) is None:
                    time.sleep(delay_ms / 1000)
                    conn.command('SET', key, b'x' * 64, 'COST_MICROUSD', cost)
                    fills = 1
            else:
                deadline = time.monotonic() + 10
                while True:
                    reply = conn.command('CACHE.LEASE.ACQUIRE', key)
                    if reply[0] == b'HIT':
                        break
                    if reply[0] == b'LEASE':
                        time.sleep(delay_ms / 1000)
                        conn.command('CACHE.LEASE.COMMIT', key, reply[1], b'x' * 64,
                                     'COST_MICROUSD', cost)
                        fills = 1
                        break
                    if reply[0] != b'WAIT' or time.monotonic() > deadline:
                        raise RuntimeError(f'unexpected acquire result: {reply!r}')
                    waited = True
                    waits += 1
                    time.sleep(0.001 + (_index % 3) * 0.0003)
            return (fills, int(waited), waits, (time.perf_counter_ns() - start) / 1000)
        finally:
            conn.close()

    with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as pool:
        return list(pool.map(request, range(clients)))


def run(args, policy, round_number):
    with server('eia', policy, args.max_bytes) as (port, pid):
        admin = RespClient(port)
        try:
            admin.command('COST.STATS', 'RESET')
            latencies = []
            leased_fills = baseline_fills = waits = waited_requests = 0
            for index in range(args.cycles):
                key = f'burst:{index % args.hot_keys}'
                admin.command('DEL', key)
                baseline = cycle(port, args.clients, key, args.fill_ms, args.cost_micro_usd, False)
                baseline_fills += sum(row[0] for row in baseline)
                admin.command('DEL', key)
                leased = cycle(port, args.clients, key, args.fill_ms, args.cost_micro_usd, True)
                leased_fills += sum(row[0] for row in leased)
                waited_requests += sum(row[1] for row in leased)
                waits += sum(row[2] for row in leased)
                latencies.extend(row[3] for row in leased)
                if admin.command('CACHE.LEASE.STATUS', key)[0] != b'NONE':
                    raise RuntimeError('active lease leaked after cycle')
            stats = json.loads(admin.command('COST.STATS'))
            avoided = int(stats['stampede_avoided_micro_usd'])
            coalesced = int(stats['coalesced_waits'])
            contended = int(stats['contended_lease_commits'])
            if leased_fills != args.cycles or waited_requests < 1 or avoided != coalesced * args.cost_micro_usd:
                raise RuntimeError(f'inconsistent lease accounting: {leased_fills=} {waited_requests=} '
                                   f'{avoided=} {coalesced=}')
            if not 0 < contended <= leased_fills or waits != coalesced:
                raise RuntimeError(f'inconsistent contention counters: {contended=} {waits=} {coalesced=}')
            return dict(round=round_number, policy=policy, clients=args.clients,
                        logical_requests=args.cycles * args.clients,
                        baseline_actual_fills=baseline_fills, leased_actual_fills=leased_fills,
                        duplicate_fills_prevented=baseline_fills - leased_fills,
                        waited_requests=waited_requests, wait_replies=waits,
                        contended_lease_commits=contended,
                        stampede_avoided_micro_usd=avoided,
                        eviction_savings_micro_usd=stats['eviction_savings_micro_usd'],
                        p50_us=round(quantile(latencies, 50), 2),
                        p95_us=round(quantile(latencies, 95), 2),
                        p99_us=round(quantile(latencies, 99), 2),
                        rss_bytes=rss(pid), active_leases_after=0, stale_token_errors=0)
        finally:
            admin.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--rounds', type=int, default=5)
    ap.add_argument('--clients', type=int, default=16)
    ap.add_argument('--cycles', type=int, default=20)
    ap.add_argument('--hot-keys', type=int, default=4)
    ap.add_argument('--fill-ms', type=int, default=10)
    ap.add_argument('--cost-micro-usd', type=int, default=10000)
    ap.add_argument('--max-bytes', type=int, default=4 * 1024 * 1024)
    ap.add_argument('--raw-csv', required=True)
    ap.add_argument('--summary-md', required=True)
    args = ap.parse_args()
    if min(args.rounds, args.clients, args.cycles, args.hot_keys, args.fill_ms, args.cost_micro_usd) < 1:
        ap.error('run settings must be positive')
    rows = []
    Path(args.raw_csv).parent.mkdir(parents=True, exist_ok=True)
    try:
        for round_number in range(1, args.rounds + 1):
            policies = ['lru', 'gdsf', 'adaptive']
            policies = policies[(round_number - 1) % 3:] + policies[:(round_number - 1) % 3]
            for policy in policies:
                row = run(args, policy, round_number)
                rows.append(row)
                print(row, flush=True)
    finally:
        with open(args.raw_csv, 'w', newline='') as out:
            writer = csv.DictWriter(out, fieldnames=list(rows[0]) if rows else ['round'])
            writer.writeheader()
            writer.writerows(rows)
        with open(args.summary_md, 'w') as out:
            out.write('# Track 4 — EIA stampede lifecycle\n\n')
            out.write('Baseline actual fills are measured from concurrent GET→sleep→SET. '
                      'Lease fills are measured from successful GRANT→sleep→COMMIT. '
                      'Contended lease commits count committed leases with at least one WAIT. '
                      'WAIT replies are retry-inclusive, distinct from unique waited requests and actual prevented fills. '
                      'The v1 stampede value is a WAIT-reply-weighted estimate, not prevented expenditure.\n\n')
            out.write('| Policy | Runs | Logical requests | Baseline / lease fills | Duplicate fills prevented | '
                      'Waited requests / WAIT replies | Contended commits | v1 WAIT-weighted estimate µUSD | median p50/p95/p99 µs |\n')
            out.write('|---|---:|---:|---:|---:|---:|---:|---:|---:|\n')
            for policy in ('lru', 'gdsf', 'adaptive'):
                subset = [r for r in rows if r['policy'] == policy]
                if not subset:
                    continue
                med = lambda field: statistics.median(r[field] for r in subset)
                out.write(f'| {policy} | {len(subset)} | {med("logical_requests")} | '
                          f'{med("baseline_actual_fills")} / {med("leased_actual_fills")} | '
                          f'{med("duplicate_fills_prevented")} | '
                          f'{med("waited_requests")} / {med("wait_replies")} | '
                          f'{med("contended_lease_commits")} | '
                          f'{med("stampede_avoided_micro_usd")} | '
                          f'{med("p50_us"):.1f}/{med("p95_us"):.1f}/{med("p99_us"):.1f} |\n')


if __name__ == '__main__':
    main()
