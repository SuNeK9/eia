#!/usr/bin/env python3
"""Loopback RESP/ASCII contention measurements; no external Python packages."""
import argparse, concurrent.futures, csv, os, shutil, socket, statistics, subprocess, sys, threading, time
from collections import defaultdict
from contextlib import contextmanager

LEVELS = (1, 4, 8, 16, 32, 64)
MIXES = {'read95': 95, 'balanced': 50, 'write90': 10}

def free_port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]

def rss(pid, field='VmRSS:'):
    try:
        for line in open(f'/proc/{pid}/status'):
            if line.startswith(field):
                return int(line.split()[1]) * 1024
    except (OSError, ValueError):
        pass
    return 0

@contextmanager
def server(binary, policy, cap, cpu_set=None):
    port, metrics = free_port(), free_port()
    if binary == 'eia':
        cmd = ['target/release/eia', '--host', '127.0.0.1', '--port', str(port), '--metrics-port', str(metrics), '--max-bytes', str(cap), '--eviction-policy', policy]
    elif binary in ('redis-server', 'valkey-server'):
        cmd = [shutil.which(binary), '--bind', '127.0.0.1', '--port', str(port), '--save', '', '--appendonly', 'no', '--maxmemory', str(cap), '--maxmemory-policy', 'allkeys-lru', '--daemonize', 'no']
    else:
        cmd = [shutil.which('memcached'), '-l', '127.0.0.1', '-p', str(port), '-m', str(max(1, cap // 1048576)), '-U', '0']
    if cpu_set:
        cmd = [shutil.which("taskset"), "-c", cpu_set] + cmd
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    try:
        for _ in range(100):
            if proc.poll() is not None:
                raise RuntimeError(f'{binary} exited: {proc.stderr.read().decode(errors="replace")[:500]}')
            try:
                with socket.create_connection(('127.0.0.1', port), .1):
                    break
            except OSError:
                time.sleep(.02)
        else:
            raise RuntimeError(f'{binary} did not become ready')
        yield port, proc.pid
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill(); proc.wait(timeout=3)
        proc.stderr.close()

def resp(sock, parts, reader=None):
    reader = reader or sock.makefile('rb')
    data = b'*' + str(len(parts)).encode() + b'\r\n'
    for part in parts:
        b = str(part).encode()
        data += b'$' + str(len(b)).encode() + b'\r\n' + b + b'\r\n'
    sock.sendall(data)
    line = reader.readline()
    if not line:
        raise RuntimeError('connection closed')
    if not line.endswith(b'\r\n'):
        raise RuntimeError('incomplete response')
    first, line = line[:1], line[1:]
    if first in (b'+', b':', b'-'):
        if first == b'-': raise RuntimeError(line.decode(errors='replace'))
        return bytes(line)
    if first == b'$':
        n = int(line)
        if n >= 0:
            if len(reader.read(n + 2)) != n + 2:
                raise RuntimeError('incomplete bulk response')
        return bytes(line)
    if first == b'*':
        # Lease replies are short arrays of bulk strings and integers.
        for _ in range(int(line)):
            item = reader.readline()
            typ, size = item[:1], item[1:]
            if typ == b'$':
                if len(reader.read(int(size) + 2)) != int(size) + 2:
                    raise RuntimeError('incomplete array bulk response')
        return bytes(line)
    raise RuntimeError(f'unexpected RESP prefix {first!r}')

def memcmd(sock, command, key, value, reader=None):
    reader = reader or sock.makefile('rb')
    if command == 'GET':
        sock.sendall(f'get {key}\r\n'.encode())
        first = reader.readline()
        if first.startswith(b'VALUE '):
            n = int(first.split()[3]); remaining = n + 2
            if len(reader.read(remaining)) != remaining:
                raise RuntimeError('incomplete memcached value')
            reader.readline()
    else:
        sock.sendall(f'set {key} 0 0 {len(value)}\r\n'.encode() + value + b'\r\n')
        reply = reader.readline()
        if reply != b'STORED\r\n': raise RuntimeError(f'memcached SET failed: {reply!r}')

def worker(port, kind, mix, count, warmup, seed, ready, go, stampede=False):
    timings = []
    value = b'x' * 64
    with socket.create_connection(('127.0.0.1', port), 2) as sock:
        sock.settimeout(10)
        reader = sock.makefile('rb')
        def request(i):
            key = f'k{(seed * 17 + i * 31) % 128}'
            op = 'GET' if (i * 37 + seed * 11) % 100 < mix else 'SET'
            if stampede:
                resp(sock, ('CACHE.LEASE.ACQUIRE', f'hot{seed % 4}'), reader)
            elif kind == 'memcached':
                memcmd(sock, op, key, value, reader)
            else:
                resp(sock, (op, key) if op == 'GET' else (op, key, value.decode()), reader)
        try:
            for i in range(warmup):
                request(i)
            ready.wait()
            go.wait()
            for i in range(warmup, warmup + count):
                begin = time.perf_counter_ns()
                request(i)
                timings.append((time.perf_counter_ns() - begin) / 1000)
        except BaseException:
            ready.abort()
            go.abort()
            raise
    return timings

def quantile(values, percent):
    values = sorted(values)
    return values[min(len(values) - 1, (len(values) * percent + 99) // 100 - 1)]

def measure(port, pid, kind, mix, clients, ops, warmup, stampede=False):
    ready = threading.Barrier(clients + 1, timeout=30)
    go = threading.Barrier(clients + 1, timeout=30)
    with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as pool:
        futures = [pool.submit(worker, port, kind, mix, ops, warmup, c, ready, go, stampede) for c in range(clients)]
        try:
            ready.wait()
        except threading.BrokenBarrierError:
            for future in futures:
                if future.done(): future.result()
            raise
        start = time.perf_counter()
        go.wait()
        latencies = [x for future in futures for x in future.result()]
        elapsed = time.perf_counter() - start
    return (len(latencies) / elapsed, quantile(latencies, 50), quantile(latencies, 95), quantile(latencies, 99), rss(pid), rss(pid, 'VmHWM:'))

def summary(raw, output):
    groups = defaultdict(list)
    for row in raw:
        groups[(row['server'], row['policy'], row['mix'], row['clients'])].append(row)
    with open(output, 'w') as file:
        file.write('# TCP contention benchmark\n\n')
        file.write('RESP2: EIA/Redis/Valkey. Memcached: ASCII. One outstanding request per client. Lease WAIT is EIA-only. RSS is Linux VmRSS/VmHWM.\n\n')
        for lease in (False, True):
            file.write('## EIA lease WAIT (separate)\n\n' if lease else '## GET/SET mixes\n\n')
            file.write('| Server | Policy | Mix | Clients | Runs | ops/s min / median / max | p50 / p95 / p99 µs (median) | Steady / peak RSS bytes |\n|---|---|---|---:|---:|---:|---:|---:|\n')
            for (server_name, policy, mix, clients), rows in sorted(groups.items()):
                if (mix == 'lease_wait') != lease: continue
                median = lambda field: statistics.median(row[field] for row in rows)
                throughput = [row['ops_s'] for row in rows]
                file.write(f'| {server_name} | {policy} | {mix} | {clients} | {len(rows)} | {min(throughput):.0f} / {statistics.median(throughput):.0f} / {max(throughput):.0f} | {median("p50_us"):.1f} / {median("p95_us"):.1f} / {median("p99_us"):.1f} | {median("rss_bytes"):.0f} / {max(row["peak_rss_bytes"] for row in rows)} |\n')
            file.write('\n')

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--ops-per-client', type=int, default=500)
    ap.add_argument('--warmup-ops', type=int, default=50)
    ap.add_argument('--rounds', type=int, default=5)
    ap.add_argument('--cooldown-s', type=float, default=2.0)
    ap.add_argument('--clients', default='1,4,8,16,32,64')
    ap.add_argument('--cpu-set')
    ap.add_argument('--servers', default='eia-lru,eia-gdsf,eia-adaptive,redis,valkey,memcached')
    ap.add_argument('--max-bytes', type=int, default=4 * 1024 * 1024)
    ap.add_argument('--raw-csv', default='tcp-raw.csv')
    ap.add_argument('--summary-md', default='tcp-summary.md')
    args = ap.parse_args()
    clients = [int(x) for x in args.clients.split(',')]
    if args.ops_per_client < 1 or args.warmup_ops < 0 or args.rounds < 1 or args.cooldown_s < 0 or any(x < 1 for x in clients):
        ap.error('invalid run settings')
    if args.cpu_set and not shutil.which('taskset'): ap.error('--cpu-set requires taskset')
    servers = []
    names = {'eia-lru': ('eia','lru'), 'eia-gdsf': ('eia','gdsf'), 'eia-adaptive': ('eia','adaptive'), 'redis': ('redis-server','allkeys-lru'), 'valkey': ('valkey-server','allkeys-lru'), 'memcached': ('memcached','default')}
    for name in args.servers.split(','):
        if name not in names: ap.error(f'unknown server: {name}')
        kind, policy = names[name]
        binary = 'target/release/eia' if kind == 'eia' else kind
        if not shutil.which(binary) and not os.path.isfile(binary):
            print(f'SKIP {name}: {binary} not installed', file=sys.stderr)
        else: servers.append((name, kind, policy))
    if not servers: ap.error('no requested server is available')
    original_affinity = os.sched_getaffinity(0) if args.cpu_set else None
    if args.cpu_set:
        os.sched_setaffinity(0, {int(x) for x in args.cpu_set.split(',')})
    raw = []
    try:
        for round_number in range(1, args.rounds + 1):
            rotated = servers[(round_number - 1) % len(servers):] + servers[:(round_number - 1) % len(servers)]
            for mix_name, mix in MIXES.items():
                for count in clients:
                    for name, kind, policy in rotated:
                        with server(kind, policy, args.max_bytes, args.cpu_set) as (port, pid):
                            sample = measure(port, pid, kind, mix, count, args.ops_per_client, args.warmup_ops)
                        raw.append(dict(round=round_number, server=name, policy=policy, mix=mix_name, clients=count, ops_per_client=args.ops_per_client, ops_s=round(sample[0], 2), p50_us=round(sample[1], 2), p95_us=round(sample[2], 2), p99_us=round(sample[3], 2), rss_bytes=sample[4], peak_rss_bytes=sample[5]))
                        print(f'round={round_number} mix={mix_name} clients={count} server={name} ops_s={sample[0]:.0f}', file=sys.stderr)
                        time.sleep(args.cooldown_s)
            for count in clients:
                for name, kind, policy in rotated:
                    if kind != 'eia': continue
                    with server(kind, policy, args.max_bytes, args.cpu_set) as (port, pid):
                        sample = measure(port, pid, kind, 0, count, args.ops_per_client, args.warmup_ops, True)
                    raw.append(dict(round=round_number, server=name, policy=policy, mix='lease_wait', clients=count, ops_per_client=args.ops_per_client, ops_s=round(sample[0], 2), p50_us=round(sample[1], 2), p95_us=round(sample[2], 2), p99_us=round(sample[3], 2), rss_bytes=sample[4], peak_rss_bytes=sample[5]))
                    time.sleep(args.cooldown_s)
    finally:
        if original_affinity is not None: os.sched_setaffinity(0, original_affinity)
        os.makedirs(os.path.dirname(os.path.abspath(args.raw_csv)), exist_ok=True)
        with open(args.raw_csv, 'w', newline='') as file:
            writer = csv.DictWriter(file, fieldnames=['round','server','policy','mix','clients','ops_per_client','ops_s','p50_us','p95_us','p99_us','rss_bytes','peak_rss_bytes'], lineterminator='\n')
            writer.writeheader(); writer.writerows(raw)
        summary(raw, args.summary_md)
if __name__ == '__main__': main()
