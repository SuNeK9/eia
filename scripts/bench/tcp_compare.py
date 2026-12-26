#!/usr/bin/env python3
"""Loopback RESP/ASCII contention measurements; no external Python packages."""
import argparse, concurrent.futures, csv, os, shutil, socket, statistics, subprocess, sys, time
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
def server(binary, policy, cap):
    port, metrics = free_port(), free_port()
    if binary == 'eia':
        cmd = ['target/release/eia', '--host', '127.0.0.1', '--port', str(port), '--metrics-port', str(metrics), '--max-bytes', str(cap), '--eviction-policy', policy]
    elif binary in ('redis-server', 'valkey-server'):
        cmd = [shutil.which(binary), '--bind', '127.0.0.1', '--port', str(port), '--save', '', '--appendonly', 'no', '--maxmemory', str(cap), '--maxmemory-policy', 'allkeys-lru', '--daemonize', 'no']
    else:
        cmd = [shutil.which('memcached'), '-l', '127.0.0.1', '-p', str(port), '-m', str(max(1, cap // 1048576)), '-U', '0']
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

def resp(sock, parts):
    data = b'*' + str(len(parts)).encode() + b'\r\n'
    for part in parts:
        b = str(part).encode()
        data += b'$' + str(len(b)).encode() + b'\r\n' + b + b'\r\n'
    sock.sendall(data)
    first = sock.recv(1)
    if not first:
        raise RuntimeError('connection closed')
    line = bytearray()
    while not line.endswith(b'\r\n'):
        ch = sock.recv(1)
        if not ch: raise RuntimeError('incomplete response')
        line.extend(ch)
    if first in (b'+', b':', b'-'):
        if first == b'-': raise RuntimeError(line.decode(errors='replace'))
        return bytes(line)
    if first == b'$':
        n = int(line)
        if n >= 0:
            remaining = n + 2
            while remaining:
                remaining -= len(sock.recv(remaining))
        return bytes(line)
    if first == b'*':
        # Lease replies are short arrays of bulk strings and integers.
        for _ in range(int(line)):
            typ = sock.recv(1)
            size = bytearray()
            while not size.endswith(b'\r\n'): size.extend(sock.recv(1))
            if typ == b'$':
                remaining = int(size) + 2
                while remaining: remaining -= len(sock.recv(remaining))
        return bytes(line)
    raise RuntimeError(f'unexpected RESP prefix {first!r}')

def memcmd(sock, command, key, value):
    if command == 'GET':
        sock.sendall(f'get {key}\r\n'.encode())
        first = sock.makefile('rb', buffering=0).readline()
        if first.startswith(b'VALUE '):
            n = int(first.split()[3]); remaining = n + 2
            while remaining: remaining -= len(sock.recv(remaining))
            sock.makefile('rb', buffering=0).readline()
    else:
        sock.sendall(f'set {key} 0 0 {len(value)}\r\n{value}\r\n'.encode())
        if not sock.makefile('rb', buffering=0).readline().startswith(b'STORED'): raise RuntimeError('memcached SET failed')

def worker(port, kind, mix, count, seed, stampede=False):
    timings = []
    value = b'x' * 64
    with socket.create_connection(('127.0.0.1', port), 2) as sock:
        sock.settimeout(5)
        for i in range(count):
            key = f'k{(seed * 17 + i * 31) % 128}'
            op = 'GET' if (i * 37 + seed * 11) % 100 < mix else 'SET'
            begin = time.perf_counter_ns()
            if stampede:
                resp(sock, ('CACHE.LEASE.ACQUIRE', f'hot{seed % 4}'))
            elif kind == 'memcached':
                memcmd(sock, op, key, value)
            else:
                resp(sock, (op, key) if op == 'GET' else (op, key, value.decode()))
            timings.append((time.perf_counter_ns() - begin) / 1000)
    return timings

def quantile(values, percent):
    return sorted(values)[min(len(values)-1, (len(values) * percent + 99) // 100 - 1)]

def measure(port, pid, kind, mix, clients, ops, repeats, stampede=False):
    out = []
    for run in range(repeats):
        # Fresh keys per run; warm all reads through the same protocol.
        with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as pool:
            list(pool.map(lambda c: worker(port, kind, 0, 8, c + run * 1000), range(clients)))
            start = time.perf_counter()
            futures = [pool.submit(worker, port, kind, mix, ops, c + run * 1000, stampede) for c in range(clients)]
            latencies = [x for future in futures for x in future.result()]
            elapsed = time.perf_counter() - start
        out.append((len(latencies) / elapsed, quantile(latencies, 50), quantile(latencies, 95), quantile(latencies, 99), rss(pid), rss(pid, 'VmHWM:')))
    return out

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--ops-per-client', type=int, default=100)
    ap.add_argument('--runs', type=int, default=3)
    ap.add_argument('--max-bytes', type=int, default=4 * 1024 * 1024)
    ap.add_argument('--levels', default='1,4,8,16,32,64')
    args = ap.parse_args()
    levels = [int(x) for x in args.levels.split(',')]
    if args.ops_per_client < 1 or args.runs < 1 or any(x < 1 for x in levels): ap.error('positive values required')
    available = [x for x in ('redis-server', 'valkey-server', 'memcached') if shutil.which(x)]
    print('external_servers=' + (','.join(available) or 'none'), file=sys.stderr)
    writer = csv.writer(sys.stdout, lineterminator='\n')
    writer.writerow(('server','policy','mix','clients','runs','ops_per_client','throughput_min','throughput_median','throughput_max','p50_us_median','p95_us_median','p99_us_median','rss_steady_bytes_median','rss_peak_bytes'))
    for kind, policy in [('eia', 'lru'), ('eia', 'gdsf'), ('eia', 'adaptive')] + [(x, 'allkeys-lru' if x != 'memcached' else 'default') for x in available]:
        with server(kind, policy, args.max_bytes) as (port, pid):
            for mix_name, mix in list(MIXES.items()) + ([('lease_wait', 0)] if kind == 'eia' else []):
                for clients in levels:
                    rows = measure(port, pid, kind, mix, clients, args.ops_per_client, args.runs, mix_name == 'lease_wait')
                    throughput = [r[0] for r in rows]
                    median = lambda index: statistics.median(r[index] for r in rows)
                    writer.writerow((kind, policy, mix_name, clients, args.runs, args.ops_per_client, round(min(throughput)), round(statistics.median(throughput)), round(max(throughput)), round(median(1), 1), round(median(2), 1), round(median(3), 1), int(median(4)), max(r[5] for r in rows)))
                    sys.stdout.flush()
if __name__ == '__main__': main()
