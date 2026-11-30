"""Clean-subprocess worker for the large-catalog export acceptance check.

Runs under ``python -I`` so only the standard library and an explicit path
are importable.  It measures its own RSS before opening the database and its
peak RSS at the end, then prints one JSON line with the delivery evidence.
"""

import argparse
import asyncio
import hashlib
import json
import resource
import sys
from pathlib import Path


def rss_peak_kb():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss


def rss_current_kb():
    for line in Path('/proc/self/status').read_text().splitlines():
        if line.startswith('VmRSS:'):
            return int(line.split()[1])
    raise RuntimeError('VmRSS unavailable')


async def run(args):
    sys.path.insert(0, args.module_path)
    from batch_read import ExportingCatalogReader  # imported after baseline point

    baseline_peak = rss_peak_kb()
    baseline_current = rss_current_kb()

    reader = ExportingCatalogReader(
        args.database,
        max_keys=32,
        retained_limit=8 * 1024 * 1024,
        export_limit=256 * 1024 * 1024,
    )
    try:
        export_id, revision = reader.begin_export(args.start, args.stop)
        # Apply the output file-size cap only now, so catalog writes are
        # unaffected and the cap bites solely while streaming the delivery.
        if args.fsize_limit:
            _soft, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
            cap = args.fsize_limit
            if hard != resource.RLIM_INFINITY:
                cap = min(cap, hard)
            resource.setrlimit(resource.RLIMIT_FSIZE, (args.fsize_limit, cap))
        digest = reader.write_export(export_id, args.destination)
    finally:
        reader.close()

    output = Path(args.destination)
    # Verify the delivery with bounded, streaming reads so the worker never
    # materializes the whole export file in memory.
    hasher = hashlib.sha256()
    file_size = 0
    lines = 0
    with output.open('rb') as stream:
        while True:
            chunk = stream.read(1024 * 1024)
            if not chunk:
                break
            hasher.update(chunk)
            file_size += len(chunk)
            lines += chunk.count(b'\n')
    keys = lines - 1
    result = {
        'export_id': export_id,
        'revision': revision,
        'digest': digest,
        'file_digest': hasher.hexdigest(),
        'file_size': file_size,
        'key_count': keys,
        'baseline_peak_kb': baseline_peak,
        'baseline_current_kb': baseline_current,
        'peak_kb': rss_peak_kb(),
        'peak_delta_kb': rss_peak_kb() - baseline_peak,
    }
    print(json.dumps(result))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--module-path', required=True)
    parser.add_argument('--database', required=True)
    parser.add_argument('--destination', required=True)
    parser.add_argument('--start', required=True)
    parser.add_argument('--stop', required=True)
    parser.add_argument('--fsize-limit', type=int, default=0)
    args = parser.parse_args()
    asyncio.run(run(args))


if __name__ == '__main__':
    main()
