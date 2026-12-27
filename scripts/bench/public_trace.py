#!/usr/bin/env python3
"""Convert an optional Twitter trace and replay hit-only at observed-capacity ratios."""
import argparse
import csv
import io
import json
from pathlib import Path
import subprocess
import sys

from trace_adapter import convert


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('source')
    ap.add_argument('--output-dir', required=True)
    ap.add_argument('--max-ops', type=int, default=500_000)
    ap.add_argument('--synthetic-smoke', action='store_true')
    args = ap.parse_args()
    directory = Path(args.output_dir)
    directory.mkdir(parents=True, exist_ok=True)
    converted = directory / 'twitter-converted.csv'
    metadata_path = directory / 'trace-adapter.json'
    if args.source.startswith(('https://', 'http://')):
        subprocess.run([sys.executable, 'scripts/bench/trace_adapter.py', args.source,
                        str(converted), '--max-ops', str(args.max_ops),
                        '--stats-json', str(metadata_path)], check=True)
        metadata = json.loads(metadata_path.read_text())
    else:
        metadata = convert(args.source, converted, args.max_ops)
        metadata_path.write_text(json.dumps(metadata, indent=2) + '\n')
    if not metadata['kept_gets']:
        raise ValueError('trace contains no supported get/gets rows')
    if args.synthetic_smoke or metadata['kept_gets'] < 1000:
        caps = [('smoke', max(1024, metadata['observed_working_set_bytes']))]
        kind = 'SYNTHETIC/SMALL FORMAT SMOKE — NOT POLICY EVIDENCE'
    else:
        caps = [(f'{ratio}%', max(64, metadata['observed_working_set_bytes'] * ratio // 100))
                for ratio in (1, 5, 10)]
        kind = 'USER-SUPPLIED TRACE READ-ONLY PROJECTION — HIT-RATE ONLY (PROVENANCE UNVERIFIED)'
    with (directory / 'trace-summary.md').open('w') as out:
        out.write(f'# Track 3 — {kind}\n\n')
        out.write(f'Source: `{metadata["source"]}`. Kept {metadata["kept_gets"]} GET/GETS; '
                  f'skipped {metadata["skipped_other_ops"]} other operations; '
                  f'observed working set {metadata["observed_working_set_bytes"]} logical bytes. '
                  'Write/delete effects are omitted; this is not a full production replay. '
                  'No recomputation costs or savings are inferred.\n\n')
        out.write('| Capacity | Policy | Hits | Misses | Hit % | Byte-hit % | Evictions | Expirations |\n')
        out.write('|---|---|---:|---:|---:|---:|---:|---:|\n')
        for label, cap in caps:
            cmd = ['cargo', 'bench', '--locked', '--bench', 'trace_replay', '--',
                   str(converted), str(cap), 'hit']
            result = subprocess.run(cmd, capture_output=True, text=True, check=True)
            rows = list(csv.DictReader(io.StringIO(result.stdout)))
            if len(rows) != 4:
                raise RuntimeError(f'expected four policies, got {len(rows)}: {result.stdout[-1000:]}')
            for row in rows:
                out.write(f'| {label} ({cap} B) | {row["policy"]} | {row["hits"]} | '
                          f'{row["misses"]} | {row["hit_rate_pct"]} | '
                          f'{row["byte_hit_rate_pct"]} | {row["evictions"]} | '
                          f'{row["expirations"]} |\n')
    print((directory / 'trace-summary.md').read_text())


if __name__ == '__main__':
    main()
