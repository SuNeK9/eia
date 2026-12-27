#!/usr/bin/env python3
"""Fetch one bounded public trace archive and record reproducibility metadata."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import time
from urllib.request import Request, urlopen

MAX_ARCHIVE_BYTES = 256 * 1024 * 1024


def download(url, output):
    last_error = None
    for attempt in range(3):
        try:
            digest = hashlib.sha256()
            size = 0
            request = Request(url, headers={'User-Agent': 'EIA-benchmark-harness/0.1 '
                                             '(https://github.com/shayen71421/eia)'})
            with urlopen(request, timeout=45) as response, open(output, 'wb') as target:
                while block := response.read(1024 * 1024):
                    size += len(block)
                    if size > MAX_ARCHIVE_BYTES:
                        raise ValueError(f'archive exceeds {MAX_ARCHIVE_BYTES} byte cap')
                    target.write(block)
                    digest.update(block)
            return {'url': url, 'bytes': size, 'sha256': digest.hexdigest(),
                    'fetched_at': datetime.now(timezone.utc).isoformat()}
        except (OSError, ValueError) as error:
            last_error = error
            Path(output).unlink(missing_ok=True)
            if attempt < 2:
                time.sleep(attempt + 1)
    raise RuntimeError(f'failed to download {url} after 3 attempts: {last_error}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('url')
    parser.add_argument('output')
    parser.add_argument('--metadata', required=True)
    args = parser.parse_args()
    metadata = download(args.url, args.output)
    Path(args.metadata).write_text(json.dumps(metadata, indent=2) + '\n')
    print(json.dumps(metadata, indent=2))
