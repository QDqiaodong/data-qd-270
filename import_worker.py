"""Clean-subprocess worker for the large-catalog import acceptance check.

Runs under ``python -I`` so only the standard library and an explicit module
path are importable.  It opens a full-capacity legacy target, fences one
handover range, streams a one-pass short-read source through ``stage_import``
and twice calls ``install_import`` (the first is expected to raise
``ImportCapacity``), then prints one JSON line of evidence including RSS,
staging usage, revision and the decision counts.
"""

import argparse
import asyncio
import base64
import hashlib
import json
import os
import resource
from pathlib import Path


def rss_peak_kb():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss


def rss_current_kb():
    for line in Path('/proc/self/status').read_text().splitlines():
        if line.startswith('VmRSS:'):
            return int(line.split()[1])
    raise RuntimeError('VmRSS unavailable')


def staging_logical_bytes(staging_dir):
    total = 0
    for name in os.listdir(staging_dir):
        if name.startswith('.import-'):
            total += os.path.getsize(os.path.join(staging_dir, name))
    return total


class OnePassShortReader:
    """Source whose only surface is read(n), honouring short reads."""

    def __init__(self, path, chunk):
        self._file = open(path, 'rb')
        self._chunk = chunk

    def read(self, n):
        if not 1 <= n <= 128 * 1024:
            raise AssertionError('read size out of contract')
        return self._file.read(min(n, self._chunk))

    def close(self):
        self._file.close()


def write_stream(path, export_id, revision, entries):
    """Stream catalog-v1 lines to disk, hashing incrementally.

    The full file is never held in Python memory, so building an 89 MiB
    handover does not register against the measured RSS budget.
    """
    hasher = hashlib.sha256()
    with open(path, 'wb') as stream:
        line = json.dumps(
            ['catalog-v1', export_id, revision],
            ensure_ascii=True, separators=(',', ':'),
        ).encode('ascii') + b'\n'
        stream.write(line)
        hasher.update(line)
        for key, body in entries:
            line = json.dumps(
                [key, base64.standard_b64encode(body).decode('ascii')],
                ensure_ascii=True, separators=(',', ':'),
            ).encode('ascii') + b'\n'
            stream.write(line)
            hasher.update(line)
    return hasher.hexdigest()


async def run(args):
    import sys
    sys.path.insert(0, args.module_path)
    from batch_read import ImportCapacity, ImportingCatalogReader

    baseline_peak = rss_peak_kb()
    baseline_current = rss_current_kb()

    staging_dir = Path(args.staging_dir)
    reader = ImportingCatalogReader(
        args.database,
        max_keys=32,
        retained_limit=8 * 1024 * 1024,
        export_limit=256 * 1024 * 1024,
        staging_dir=staging_dir,
    )
    revision_at_open = reader.revision
    received = 0

    class CountingReader(OnePassShortReader):
        def read(self, n):
            nonlocal received
            chunk = super().read(n)
            received += len(chunk)
            return chunk

    result = {
        'baseline_peak_kb': baseline_peak,
        'baseline_current_kb': baseline_current,
        'revision_at_open': revision_at_open,
    }
    stream_path = Path(args.stream_file)
    try:
        ticket = reader.open_import(args.start, args.stop)

        # The 1,024 new range keys, each a distinct 64 KiB body.  The bodies
        # are emitted one line at a time straight to disk.
        body = bytes(range(256)) * 256  # exactly 64 KiB

        def entry_iter():
            for index in range(args.new_keys):
                yield ('imp/%04d' % index, body)

        digest = write_stream(
            stream_path, args.export_id, args.source_revision, entry_iter()
        )
        source = CountingReader(stream_path, chunk=args.read_chunk)
        try:
            export_id, source_revision, key_count = reader.stage_import(
                ticket, source, args.export_id, args.source_revision, digest
            )
        finally:
            source.close()
        result['staged'] = [export_id, source_revision, key_count]
        result['received_bytes'] = received
        result['staging_bytes_after_stage'] = staging_logical_bytes(staging_dir)

        # First install must refuse: the net key count exceeds 4,096.
        capacity = None
        try:
            reader.install_import(ticket)
        except ImportCapacity as error:
            capacity = {
                'required_keys': error.required_keys,
                'limit': error.limit,
            }
        result['capacity_refusal'] = capacity
        result['revision_after_refusal'] = reader.revision
        result['staging_bytes_after_refusal'] = staging_logical_bytes(
            staging_dir
        )
        result['ticket_still_present'] = reader._ticket is not None

        # The coordinating instance performs one ordinary out-of-range
        # publish deletion, then retries the SAME verified ticket: the stream
        # is never re-sent.  When no delete key is given the first refusal is
        # terminal for this run (used to assert the capacity path alone).
        if capacity is not None and args.delete_key:
            reader.publish({args.delete_key: None})
        result['revision_before_retry'] = reader.revision

        if capacity is None or not args.delete_key:
            # Nothing further to install in this invocation.
            result['skipped_retry'] = True
        else:
            revision, decisions = reader.install_import(ticket)
            result['skipped_retry'] = False
            result['revision_after_install'] = revision
            result['decision_counts'] = {
                status: sum(1 for _key, s in decisions if s == status)
                for status in ('kept_local', 'installed', 'removed', 'unchanged')
            }
            result['decision_total'] = len(decisions)

            import sqlite3
            with sqlite3.connect(args.database) as db:
                result['final_key_count'] = db.execute(
                    'SELECT COUNT(*) FROM objects'
                ).fetchone()[0]
                result['final_new_key_present'] = db.execute(
                    "SELECT COUNT(*) FROM objects WHERE key >= ? AND key < ?",
                    (args.start, args.stop),
                ).fetchone()[0]
        result['staging_bytes_after_install'] = staging_logical_bytes(
            staging_dir
        )
        result['staging_entries'] = sorted(os.listdir(staging_dir))
    finally:
        reader.close()
        try:
            stream_path.unlink()
        except OSError:
            pass

    result['peak_kb'] = rss_peak_kb()
    result['peak_delta_kb'] = rss_peak_kb() - baseline_peak
    result['end_current_kb'] = rss_current_kb()
    print(json.dumps(result))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--module-path', required=True)
    parser.add_argument('--database', required=True)
    parser.add_argument('--staging-dir', required=True)
    parser.add_argument('--start', required=True)
    parser.add_argument('--stop', required=True)
    parser.add_argument('--export-id', default='source-1')
    parser.add_argument('--source-revision', type=int, default=1)
    parser.add_argument('--new-keys', type=int, default=1024)
    parser.add_argument('--read-chunk', type=int, default=4096)
    parser.add_argument('--delete-key', default=None)
    parser.add_argument('--stream-file', required=True)
    args = parser.parse_args()
    asyncio.run(run(args))


if __name__ == '__main__':
    main()
