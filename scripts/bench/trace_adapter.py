#!/usr/bin/env python3
"""Stream a bounded read-only projection of Twitter cache-trace CSV into EIA CSV."""
import argparse
import csv
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from urllib.request import urlopen
from urllib.parse import quote

HEADER = ['timestamp_ms', 'key', 'value_bytes', 'cost_micro_usd_optional', 'ttl_s_optional']


def convert(source, destination, max_ops=500_000):
    if max_ops < 1:
        raise ValueError('max_ops must be positive')
    compressed = str(source).endswith('.zst')
    proc = None
    if compressed:
        if not shutil.which('zstd'):
            raise RuntimeError('zstd is required for .zst traces')
        proc = subprocess.Popen(['zstd', '-dc', str(source)], stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, text=True)
        stream = proc.stdout
    else:
        stream = open(source, newline='')
    kept = skipped = scanned = 0
    truncated = False
    sizes = {}
    first_ms = None
    try:
        with stream, open(destination, 'w', newline='') as out:
            writer = csv.writer(out)
            writer.writerow(HEADER)
            for row in csv.reader(stream):
                scanned += 1
                if scanned > max_ops * 10 or kept >= max_ops:
                    truncated = True
                    break
                if len(row) != 7:
                    raise ValueError(f'input row {scanned}: expected seven fields')
                timestamp, key, _key_size, value_size, _client, operation, _ttl = row
                if operation.lower() not in ('get', 'gets'):
                    skipped += 1
                    continue
                try:
                    absolute_ms = int(Decimal(timestamp) * 1000)
                    size = int(value_size)
                except (InvalidOperation, ValueError) as exc:
                    raise ValueError(f'input row {scanned}: invalid timestamp or value size') from exc
                if absolute_ms < 0 or size < 0 or not key:
                    raise ValueError(f'input row {scanned}: negative size/time or empty key')
                if first_ms is None:
                    first_ms = absolute_ms
                if absolute_ms < first_ms:
                    raise ValueError('timestamps must be nondecreasing')
                encoded_key = quote(key, safe=':._-')
                writer.writerow((absolute_ms - first_ms, encoded_key, size, '', ''))
                sizes[encoded_key] = size
                kept += 1
    finally:
        if proc:
            if truncated and proc.poll() is None:
                proc.terminate()
            proc.wait()
            if proc.returncode and not truncated:
                raise RuntimeError(f'zstd failed: {proc.stderr.read()[-500:]}')
            proc.stderr.close()
    return {'source': str(source), 'kind': 'Twitter-schema read-only projection; provenance unverified',
            'kept_gets': kept, 'skipped_other_ops': skipped, 'scanned': scanned,
            'unique_keys': len(sizes),
            'observed_working_set_bytes': sum(len(k.encode()) + v + 64 for k, v in sizes.items())}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('source', help='Plain or .zst Twitter cache-trace CSV path or URL')
    parser.add_argument('output')
    parser.add_argument('--max-ops', type=int, default=500_000)
    parser.add_argument('--stats-json')
    args = parser.parse_args()
    if args.source.startswith(('https://', 'http://')):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / ('trace.zst' if args.source.endswith('.zst') else 'trace.csv')
            with urlopen(args.source, timeout=30) as response, path.open('wb') as out:
                while block := response.read(1024 * 1024):
                    out.write(block)
                    if out.tell() > 256 * 1024 * 1024:
                        raise ValueError('download exceeds 256 MiB cap; use a bounded segment')
            result = convert(path, args.output, args.max_ops)
            result['source'] = args.source
    else:
        result = convert(args.source, args.output, args.max_ops)
    text = json.dumps(result, indent=2)
    if args.stats_json:
        Path(args.stats_json).write_text(text + '\n')
    print(text)


if __name__ == '__main__':
    main()
