"""Clean-subprocess worker for the large three-volume handoff check.

It builds a legal, at-least-30-MiB ``catalog-v1`` stream on disk, seals it into
three volumes, deletes one volume and reads the reconstructed stream through
``open_handoff``, repopulates the missing volume with ``repair_handoff``, then
feeds the restored stream into the ordinary receiving path.  All heavy data is
streamed in small chunks, and the process prints one JSON line of evidence
whose resident high-water mark is sampled right after the repair.
"""

import argparse
import asyncio
import base64
import hashlib
import json
import resource
import sys
from pathlib import Path


def rss_peak_kb():
    # ``ru_maxrss`` on Linux carries the parent's high-water mark across
    # fork+exec; ``VmHWM`` is this process's own real peak.
    try:
        for line in Path('/proc/self/status').read_text().splitlines():
            if line.startswith('VmHWM:'):
                return int(line.split()[1])
    except OSError:
        pass
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss


def rss_current_kb():
    for line in Path('/proc/self/status').read_text().splitlines():
        if line.startswith('VmRSS:'):
            return int(line.split()[1])
    raise RuntimeError('VmRSS unavailable')


class FileSource:
    """One-pass short-read source: read(n) honours a smaller chunk size."""

    def __init__(self, path, chunk):
        self._file = open(path, 'rb')
        self._chunk = chunk

    def read(self, n):
        if not 1 <= n <= 128 * 1024:
            raise AssertionError('read size out of contract')
        return self._file.read(min(n, self._chunk))

    def close(self):
        self._file.close()


def write_stream(path, export_id, revision, records, body):
    """Stream a legal catalog-v1 file, hashing incrementally."""
    hasher = hashlib.sha256()
    with open(path, 'wb') as stream:
        line = json.dumps(
            ['catalog-v1', export_id, revision],
            ensure_ascii=True, separators=(',', ':'),
        ).encode('ascii') + b'\n'
        stream.write(line)
        hasher.update(line)
        for index in range(records):
            line = json.dumps(
                ['h/%04d' % index, base64.standard_b64encode(body).decode('ascii')],
                ensure_ascii=True, separators=(',', ':'),
            ).encode('ascii') + b'\n'
            stream.write(line)
            hasher.update(line)
    return hasher.hexdigest()


def read_all(reader, chunk=64 * 1024):
    hasher = hashlib.sha256()
    total = 0
    while True:
        data = reader.read(chunk)
        if not data:
            break
        hasher.update(data)
        total += len(data)
    return total, hasher.hexdigest()


def file_digest(path, chunk=64 * 1024):
    hasher = hashlib.sha256()
    total = 0
    with open(path, 'rb') as stream:
        while True:
            data = stream.read(chunk)
            if not data:
                break
            hasher.update(data)
            total += len(data)
    return total, hasher.hexdigest()


async def run(args):
    sys.path.insert(0, args.module_path)
    from handoff_store import open_handoff, repair_handoff, seal_handoff
    from batch_read import ImportingCatalogReader

    body = bytes(range(256)) * 256  # exactly 64 KiB, legal record body
    stream_path = Path(args.stream_file)
    digest = write_stream(
        stream_path, args.export_id, args.source_revision, args.records, body
    )
    source_size = stream_path.stat().st_size

    baseline_peak = rss_peak_kb()
    baseline_current = rss_current_kb()

    dirs = [Path(item) for item in args.volumes]
    for directory in dirs:
        if not directory.exists():
            directory.mkdir(parents=True)
    source = FileSource(stream_path, chunk=args.read_chunk)
    try:
        manifest = seal_handoff(
            dirs, source,
            export_id=args.export_id,
            source_revision=args.source_revision,
            sha256=digest,
        )
    finally:
        source.close()

    volume_paths = [directory / 'catalog.handoff' for directory in dirs]
    manifest_doc = json.loads(manifest.decode('ascii'))
    result = {
        'source_size': source_size,
        'source_digest': digest,
        'manifest_bytes': len(manifest),
        'volume_sizes': [path.stat().st_size for path in volume_paths],
        'volume_digests_before': [
            file_digest(path)[1] for path in volume_paths
        ],
        'baseline_peak_kb': baseline_peak,
        'baseline_current_kb': baseline_current,
    }

    # Drop one volume and read the reconstructed stream through the other two.
    missing = args.missing_volume
    removed_digest = file_digest(volume_paths[missing])[1]
    volume_paths[missing].unlink()
    with open_handoff(dirs, manifest, sha256=digest) as reader:
        result['bad_volumes_on_read'] = list(reader.bad_volumes)
        read_size, read_digest = read_all(reader, chunk=args.read_chunk)
    result['read_size'] = read_size
    result['read_digest'] = read_digest
    result['read_matches_source'] = read_digest == digest

    rebuilt = repair_handoff(dirs, manifest, missing, sha256=digest)
    result['repair_result'] = list(rebuilt)
    result['volume_sizes_after_repair'] = [
        path.stat().st_size for path in volume_paths
    ]
    result['volume_digests_after'] = [
        file_digest(path)[1] for path in volume_paths
    ]
    result['manifest_volume_digests'] = [
        entry['sha256'] for entry in manifest_doc['volumes']
    ]
    result['replaced_volume_matches'] = (
        result['volume_digests_after'][missing]
        == result['manifest_volume_digests'][missing]
    )
    result['removed_volume_matches'] = (
        removed_digest == result['manifest_volume_digests'][missing]
    )
    result['peak_after_repair_kb'] = rss_peak_kb()
    result['peak_delta_kb'] = rss_peak_kb() - baseline_peak
    result['peak_over_start_kb'] = max(
        0, rss_peak_kb() - baseline_current
    )

    # Feed the restored stream through the real receiving entry points.
    staging = Path(args.staging_dir)
    staging.mkdir(parents=True, exist_ok=True)
    target = ImportingCatalogReader(
        args.database,
        max_keys=32,
        retained_limit=8 * 1024 * 1024,
        export_limit=64 * 1024 * 1024,
        staging_dir=staging,
    )
    try:
        ticket = target.open_import('h/', 'h0')
        with open_handoff(dirs, manifest, sha256=digest) as reader:
            staged = target.stage_import(
                ticket, reader, args.export_id, args.source_revision, digest
            )
        revision, decisions = target.install_import(ticket)
        result['install'] = {
            'staged': list(staged),
            'revision': revision,
            'decision_total': len(decisions),
            'status_counts': {
                status: sum(1 for _key, value in decisions if value == status)
                for status in ('kept_local', 'installed', 'removed', 'unchanged')
            },
        }
    finally:
        target.close()
        try:
            stream_path.unlink()
        except OSError:
            pass

    result['peak_total_kb'] = rss_peak_kb()
    result['end_current_kb'] = rss_current_kb()
    print(json.dumps(result))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--module-path', required=True)
    parser.add_argument('--stream-file', required=True)
    parser.add_argument('--volumes', nargs=3, required=True)
    parser.add_argument('--staging-dir', required=True)
    parser.add_argument('--database', required=True)
    parser.add_argument('--export-id', default='source-1')
    parser.add_argument('--source-revision', type=int, default=1)
    parser.add_argument('--records', type=int, default=512)
    parser.add_argument('--read-chunk', type=int, default=64 * 1024)
    parser.add_argument('--missing-volume', type=int, default=1)
    args = parser.parse_args()
    asyncio.run(run(args))


if __name__ == '__main__':
    main()
