#!/usr/bin/env python3
"""Replay a bounded public read-only trace at observed-capacity ratios."""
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
    ap.add_argument('--format', choices=('twitter-csv', 'wikimedia-2019-text', 'eia-csv'),
                    default='twitter-csv')
    ap.add_argument('--ttfb-proxy', action='store_true',
                    help='Wikimedia only: separately replay integer TTFB microseconds as a latency proxy')
    ap.add_argument('--download-metadata', help='JSON with URL, downloaded bytes, SHA-256, fetch date')
    ap.add_argument('--real-trace', action='store_true')
    ap.add_argument('--synthetic-smoke', action='store_true')
    args = ap.parse_args()
    directory = Path(args.output_dir)
    directory.mkdir(parents=True, exist_ok=True)
    converted = directory / 'trace-converted.csv'
    metadata_path = directory / 'trace-adapter.json'
    if args.source.startswith(('https://', 'http://')):
        subprocess.run([sys.executable, 'scripts/bench/trace_adapter.py', args.source,
                        str(converted), '--format', args.format, '--max-ops', str(args.max_ops),
                        '--stats-json', str(metadata_path)], check=True)
        metadata = json.loads(metadata_path.read_text())
    else:
        metadata = convert(args.source, converted, args.max_ops, args.format)
        metadata_path.write_text(json.dumps(metadata, indent=2) + '\n')
    if not metadata['kept_gets']:
        raise ValueError('trace contains no supported get/gets rows')
    if args.synthetic_smoke or metadata['kept_gets'] < 1000:
        caps = [('smoke', max(1024, metadata['observed_working_set_bytes']))]
        kind = ('SMALL REAL-TRACE FORMAT SMOKE — NOT POLICY EVIDENCE' if args.real_trace
                and not args.synthetic_smoke else
                'SYNTHETIC FORMAT SMOKE — NOT POLICY EVIDENCE')
    else:
        caps = [(f'{ratio}%', max(64, metadata['observed_working_set_bytes'] * ratio // 100))
                for ratio in (1, 5, 10)]
        kind = (('REAL TRACE: Wikimedia 2019 cache-t slice' if args.format ==
                 'wikimedia-2019-text' else 'REAL TRACE: Twitter cache-trace slice'
                 if args.format == 'twitter-csv' else 'REAL TRACE: EIA CSV slice')
                if args.real_trace else 'USER-SUPPLIED TRACE READ-ONLY PROJECTION')
    download = json.loads(Path(args.download_metadata).read_text()) if args.download_metadata else None
    if download:
        metadata['source'] = download['url']
        metadata_path.write_text(json.dumps(metadata, indent=2) + '\n')
    rows_out = []
    with (directory / 'trace-summary.md').open('w') as out:
        out.write(f'# Track 3 — {kind}\n\n')
        out.write(f'Source: `{metadata["source"]}`. Kept {metadata["kept_gets"]} GET/GETS; '
                  f'skipped {metadata["skipped_other_ops"]} other operations; '
                  f'skipped {metadata["skipped_malformed_or_nonpositive"]} malformed/nonpositive rows; '
                  f'scanned {metadata["scanned"]} rows; unique keys {metadata["unique_keys"]}; '
                  f'observed working set {metadata["observed_working_set_bytes"]} logical bytes. '
                  'Write/delete effects are omitted; this is not a full production replay. '
                  'No recomputation costs or savings are inferred.\n\n')
        if download:
            out.write(f'Downloaded `{download["url"]}` on {download["fetched_at"]}; '
                      f'{download["bytes"]} archive bytes; SHA-256 `{download["sha256"]}`.\n\n')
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
                row.pop('estimated_cost_micro_usd')
                rows_out.append({'mode': 'hit', 'capacity_ratio': label,
                                 'byte_cap': cap, **row})
                out.write(f'| {label} ({cap} B) | {row["policy"]} | {row["hits"]} | '
                          f'{row["misses"]} | {row["hit_rate_pct"]} | '
                          f'{row["byte_hit_rate_pct"]} | {row["evictions"]} | '
                          f'{row["expirations"]} |\n')
        if args.ttfb_proxy:
            if args.format != 'wikimedia-2019-text':
                raise ValueError('--ttfb-proxy requires wikimedia-2019-text')
            proxy_csv = directory / 'trace-ttfb-proxy.csv'
            if args.source.startswith(('https://', 'http://')):
                subprocess.run([sys.executable, 'scripts/bench/trace_adapter.py', args.source,
                                str(proxy_csv), '--format', args.format, '--ttfb-proxy',
                                '--max-ops', str(args.max_ops)], check=True, capture_output=True)
            else:
                proxy_metadata = convert(args.source, proxy_csv, args.max_ops, args.format,
                                         ttfb_proxy=True)
                if proxy_metadata['kept_gets'] != metadata['kept_gets']:
                    raise RuntimeError('TTFB proxy replay retained a different number of rows')
            out.write('\n## TTFB latency-proxy sensitivity (not origin cost or USD)\n\n'
                      'The 2019 cache-t rows lack hit/miss X-Cache flags; TTFB measures '
                      'response timing, not verified origin recomputation.\n\n')
            out.write('| Capacity | Policy | TTFB proxy µs on misses | Hits | Misses |\n'
                      '|---|---|---:|---:|---:|\n')
            for label, cap in caps:
                cmd = ['cargo', 'bench', '--locked', '--bench', 'trace_replay', '--',
                       str(proxy_csv), str(cap), 'cost']
                result = subprocess.run(cmd, capture_output=True, text=True, check=True)
                proxy_rows = list(csv.DictReader(io.StringIO(result.stdout)))
                if len(proxy_rows) != 4:
                    raise RuntimeError(f'expected four proxy policies, got {len(proxy_rows)}')
                for row in proxy_rows:
                    proxy_total = row.pop('estimated_cost_micro_usd')
                    rows_out.append({'mode': 'ttfb_latency_proxy', 'capacity_ratio': label,
                                     'byte_cap': cap, **row,
                                     'ttfb_proxy_us_on_misses': proxy_total})
                    out.write(f'| {label} ({cap} B) | {row["policy"]} | '
                              f'{proxy_total} | {row["hits"]} | '
                              f'{row["misses"]} |\n')
    with (directory / 'trace-summary.csv').open('w', newline='') as out:
        fields = list(rows_out[0])
        if args.ttfb_proxy:
            fields.append('ttfb_proxy_us_on_misses')
        writer = csv.DictWriter(out, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows_out)
    print((directory / 'trace-summary.md').read_text())


if __name__ == '__main__':
    main()
