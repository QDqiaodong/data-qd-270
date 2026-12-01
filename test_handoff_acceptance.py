"""Acceptance scenarios for the three-volume catalog handoff.

Scenario 1 builds a real ``catalog-v1`` export, seals it, corrupts volume 0 and
installs the recovered stream through the ordinary receiving API.  Scenario 2
exercises repair under a real OS file-size limit, then missing volumes 1 and 2.
Scenario 3 runs the whole seal / degraded read / repair cycle on a 30+ MiB
stream inside a clean subprocess and measures RSS.
"""

import asyncio
import errno
import hashlib
import json
import resource
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

PROJECT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT))

import handoff_store  # noqa: E402
from batch_read import ExportingCatalogReader, ImportingCatalogReader  # noqa: E402
from handoff_store import (  # noqa: E402
    HandoffDigestMismatch,
    HandoffUnavailable,
    open_handoff,
    repair_handoff,
    seal_handoff,
)

WORKER = PROJECT / 'handoff_worker.py'
RSS_BUDGET_KIB = 24 * 1024
PAIR_BODY = 64 * 1024


class ShortSource:
    """One-pass source whose only surface is read(n), honouring short reads."""

    def __init__(self, path, chunk):
        self._stream = open(path, 'rb')
        self._chunk = chunk
        self.calls = []

    def read(self, n):
        if not 1 <= n <= 128 * 1024:
            raise AssertionError('read size out of contract: %d' % n)
        data = self._stream.read(min(n, self._chunk))
        self.calls.append((n, len(data)))
        return data

    def close(self):
        self._stream.close()


def read_stream(reader, chunk=64 * 1024):
    hasher = hashlib.sha256()
    total = 0
    while True:
        data = reader.read(chunk)
        if not data:
            break
        hasher.update(data)
        total += len(data)
    return total, hasher.hexdigest()


def file_digest(path):
    hasher = hashlib.sha256()
    with open(path, 'rb') as stream:
        while True:
            data = stream.read(64 * 1024)
            if not data:
                break
            hasher.update(data)
    return hasher.hexdigest()


def stream_equals(reader, expected, chunk=97):
    """Compare a reader's stream to expected bytes in bounded pieces."""
    offset = 0
    while True:
        data = reader.read(chunk)
        if not data:
            break
        piece = expected[offset:offset + len(data)]
        if data != piece:
            return False, offset
        offset += len(data)
    return offset == len(expected), offset


def body_for(key):
    prefix = ('body:%s:' % key).encode('ascii')
    fill = bytes([len(key) * 7 % 256]) * (PAIR_BODY - len(prefix))
    return prefix + fill


async def make_export_catalog(path, dump, source_keys):
    """Publish deterministic bodies and return (export_id, revision, digest)."""
    reader = ExportingCatalogReader(
        path, max_keys=4, retained_limit=8 * 1024 * 1024,
        export_limit=64 * 1024 * 1024,
    )
    try:
        reader.publish({key: body_for(key) for key in source_keys})
        export_id, revision = reader.begin_export('edge/', 'edge0')
        digest = reader.write_export(export_id, dump)
    finally:
        reader.close()
    return export_id, revision, digest


class HandoffScenarioTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.workdir = Path(tempfile.mkdtemp(prefix='handoff-'))
        self.addCleanup(shutil.rmtree, self.workdir)
        self.source_keys = (
            ['edge/%04d' % index for index in range(20)]
            + ['edge/mid', 'edge/zzzz']
        )
        self.dump_dir = self.workdir / 'source'
        self.dump_dir.mkdir()
        self.dump = self.dump_dir / 'edge.dump'
        (
            self.export_id,
            self.source_revision,
            self.digest,
        ) = await make_export_catalog(
            self.dump_dir / 'source.sqlite', self.dump, self.source_keys
        )
        # A real export of 22 x 64 KiB bodies comfortably exceeds 1 MiB.
        self.assertGreater(self.dump.stat().st_size, 1024 * 1024)

        self.volumes = []
        for index in range(3):
            directory = self.workdir / ('volume-%d' % index)
            directory.mkdir()
            self.volumes.append(directory)
        self.volume_paths = [
            directory / handoff_store.VOLUME_NAME
            for directory in self.volumes
        ]

    # -- helpers ---------------------------------------------------------

    def seal(self, sha256):
        source = ShortSource(self.dump, self._source_chunk())
        try:
            return seal_handoff(
                self.volumes, source,
                export_id=self.export_id,
                source_revision=self.source_revision,
                sha256=sha256,
            )
        finally:
            source.close()

    def _source_chunk(self):
        size = self.dump.stat().st_size
        chunk = 4093
        while size % chunk == 0:
            chunk -= 2
        return chunk

    def assert_volumes_empty(self):
        for directory in self.volumes:
            self.assertEqual(
                sorted(entry.name for entry in directory.iterdir()), []
            )

    def target_reader(self, staging):
        return ImportingCatalogReader(
            self.workdir / 'target.sqlite',
            max_keys=4, retained_limit=8 * 1024 * 1024,
            export_limit=64 * 1024 * 1024,
            staging_dir=staging,
        )

    # -- scenarios -------------------------------------------------------

    async def test_scenarios_one_and_two(self):
        # --- scenario 1: wrong digest first, then the real seal ----------
        source = ShortSource(self.dump, self._source_chunk())
        try:
            with self.assertRaises(HandoffDigestMismatch):
                seal_handoff(
                    self.volumes, source,
                    export_id=self.export_id,
                    source_revision=self.source_revision,
                    sha256='0' * 64,
                )
        finally:
            source.close()
        self.assert_volumes_empty()

        manifest = self.seal(self.digest)
        manifest_doc = json.loads(manifest.decode('ascii'))
        total = self.dump.stat().st_size
        sizes = [path.stat().st_size for path in self.volume_paths]
        per_volume_bound = 3 * total // 4 + 128 * 1024
        for size in sizes:
            self.assertLessEqual(size, per_volume_bound)
        self.assertLessEqual(sum(sizes), 2 * total + 384 * 1024)
        self.assertLessEqual(len(manifest), 1024 * 1024)
        print(
            '场景1 卷大小: B=%d 三卷=%r 单卷上限=%d 总量上限=%d'
            % (total, sizes, per_volume_bound, 2 * total + 384 * 1024)
        )

        # Corrupt one byte in the middle of volume 0, preserving its length.
        raw = bytearray(self.volume_paths[0].read_bytes())
        middle = len(raw) // 2
        raw[middle] ^= 0x01
        self.volume_paths[0].write_bytes(raw)
        corrupted = bytes(raw)
        self.assertEqual(len(corrupted), sizes[0])

        # The recovered stream is byte-for-byte identical, including the final
        # partial read footprint.
        with open(self.dump, 'rb') as stream:
            original = stream.read()
        with open_handoff(self.volumes, manifest, sha256=self.digest) as reader:
            self.assertEqual(reader.bad_volumes, (0,))
            identical, offset = stream_equals(reader, original)
            self.assertTrue(identical, msg='stream diverges at offset %d' % offset)

        # Install the recovered stream into a real target.  One fenced key
        # receives a genuine local publish after fencing and must survive.
        staging = self.workdir / 'target-staging'
        staging.mkdir()
        target = self.target_reader(staging)
        try:
            target.publish({'edge/mid': b'original-mid'})
            ticket = target.open_import('edge/', 'edge0')
            target.publish({'edge/mid': b'local-update-after-fence'})

            with open_handoff(
                self.volumes, manifest, sha256=self.digest
            ) as reader:
                self.assertEqual(reader.bad_volumes, (0,))
                staged = target.stage_import(
                    ticket, reader, self.export_id,
                    self.source_revision, self.digest,
                )
            revision, decisions = target.install_import(ticket)
            status = dict(decisions)
            self.assertEqual(status['edge/mid'], 'kept_local')
            self.assertEqual(status['edge/zzzz'], 'installed')
            self.assertEqual(target.revision, revision)

            with sqlite3.connect(self.workdir / 'target.sqlite') as db:
                head = db.execute(
                    "SELECT body FROM objects WHERE key='edge/0000'"
                ).fetchone()[0]
                tail = db.execute(
                    "SELECT body FROM objects WHERE key='edge/zzzz'"
                ).fetchone()[0]
                kept = db.execute(
                    "SELECT body FROM objects WHERE key='edge/mid'"
                ).fetchone()[0]
            self.assertEqual(head, body_for('edge/0000'))
            self.assertEqual(tail, body_for('edge/zzzz'))
            self.assertEqual(kept, b'local-update-after-fence')
            print(
                '场景1 装入: staged=%r revision=%d 首键/尾键正文匹配、'
                '圈定后本地更新保住' % (staged, revision)
            )
        finally:
            target.close()

        # --- scenario 2: repair volume 0 under a real write limit --------
        before = file_digest(self.volume_paths[0])
        self.assertEqual(self.volume_paths[0].read_bytes(), corrupted)
        other_before = [file_digest(path) for path in self.volume_paths[1:]]
        directory_before = [
            sorted(entry.name for entry in directory.iterdir())
            for directory in self.volumes
        ]

        soft, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
        cap = 256 * 1024
        if hard != resource.RLIM_INFINITY:
            cap = min(cap, hard)
        resource.setrlimit(resource.RLIMIT_FSIZE, (cap, hard))
        try:
            with self.assertRaises(OSError) as caught:
                repair_handoff(
                    self.volumes, manifest, 0, sha256=self.digest
                )
        finally:
            resource.setrlimit(resource.RLIMIT_FSIZE, (soft, hard))
        self.assertIn(caught.exception.errno, (errno.EFBIG, errno.ENOSPC))
        self.assertTrue(caught.exception.strerror)
        print(
            '场景2 受限补卷: 实际 I/O 错误 %s (errno=%r)'
            % (caught.exception, caught.exception.errno)
        )
        self.assertEqual(self.volume_paths[0].read_bytes(), corrupted)
        self.assertEqual(
            [file_digest(path) for path in self.volume_paths[1:]], other_before
        )
        self.assertEqual(
            sorted(entry.name for entry in self.volumes[0].iterdir()),
            ['catalog.handoff'],
        )
        self.assertEqual(
            [
                sorted(entry.name for entry in directory.iterdir())
                for directory in self.volumes
            ],
            directory_before,
        )

        # Lift the limit and retry the identical repair.
        repaired = repair_handoff(self.volumes, manifest, 0, sha256=self.digest)
        expected = manifest_doc['volumes'][0]
        self.assertEqual(repaired, (0, expected['length'], expected['sha256']))
        self.assertEqual(self.volume_paths[0].stat().st_size, expected['length'])
        self.assertEqual(
            file_digest(self.volume_paths[0]), expected['sha256']
        )
        print('场景2 补卷结果: %r' % (repaired,))

        # --- missing volume 1: only it is reported ----------------------
        self.volume_paths[1].unlink()
        with open_handoff(self.volumes, manifest, sha256=self.digest) as reader:
            self.assertEqual(reader.bad_volumes, (1,))
            read_size, read_digest = read_stream(reader)
        self.assertEqual(read_size, total)
        self.assertEqual(read_digest, self.digest)
        print('场景2 缺卷1: bad=%r 流摘要匹配源摘要' % ((1,),))

        # --- volume 2 also missing: unavailable, target unchanged -------
        # Volume 1 is still gone, so this is the genuine two-volume loss.
        self.volume_paths[2].unlink()
        with self.assertRaises(HandoffUnavailable) as caught:
            open_handoff(self.volumes, manifest, sha256=self.digest)
        self.assertEqual(caught.exception.bad_volumes, (1, 2))
        print('场景2 缺卷1,2: bad_volumes=%r 无法打开' % (
            caught.exception.bad_volumes,
        ))

        staging2 = self.workdir / 'target-staging-2'
        staging2.mkdir()
        target2 = self.target_reader(staging2)
        try:
            revision_before = target2.revision
            with sqlite3.connect(self.workdir / 'target.sqlite') as db:
                keys_before = db.execute(
                    'SELECT key, body FROM objects ORDER BY key'
                ).fetchall()
            ticket = target2.open_import('edge/', 'edge0')
            with self.assertRaises(HandoffUnavailable):
                open_handoff(self.volumes, manifest, sha256=self.digest)
            target2.drop_import(ticket)
            self.assertEqual(target2.revision, revision_before)
            with sqlite3.connect(self.workdir / 'target.sqlite') as db:
                keys_after = db.execute(
                    'SELECT key, body FROM objects ORDER BY key'
                ).fetchall()
            self.assertEqual(keys_after, keys_before)
            self.assertEqual(sorted(staging2.iterdir()), [])
            print('场景2 目标保持原样: revision=%d keys=%d'
                  % (revision_before, len(keys_after)))
        finally:
            target2.close()

        # --- repair one volume, then a different volume drops -----------
        # Restore all three from the same source stream and original digest,
        # then lose volume 0, repair it, and lose volume 1 on the next leg.
        # The same manifest keeps working across the rotation.
        for destination in self.volume_paths:
            destination.unlink(missing_ok=True)
        adjusted = self.seal(self.digest)
        self.assertEqual(adjusted, manifest)
        self.volume_paths[0].unlink()
        with open_handoff(self.volumes, manifest, sha256=self.digest) as reader:
            self.assertEqual(reader.bad_volumes, (0,))
            self.assertEqual(read_stream(reader), (total, self.digest))
        self.assertEqual(
            repair_handoff(self.volumes, manifest, 0, sha256=self.digest)[0], 0
        )
        self.volume_paths[1].unlink()
        with open_handoff(self.volumes, manifest, sha256=self.digest) as reader:
            self.assertEqual(reader.bad_volumes, (1,))
            self.assertEqual(read_stream(reader), (total, self.digest))
        self.assertEqual(
            repair_handoff(self.volumes, manifest, 1, sha256=self.digest)[0], 1
        )
        with open_handoff(self.volumes, manifest, sha256=self.digest) as reader:
            self.assertEqual(reader.bad_volumes, ())
            self.assertEqual(read_stream(reader), (total, self.digest))
        print('场景2 换卷交接: 补卷0后卷1掉线，同清单继续读取并补卷，三卷恢复全好')

    # -- argument and manifest validation --------------------------------

    def test_seal_argument_validation(self):
        self.assert_volumes_empty()
        source = ShortSource(self.dump, 4096)
        try:
            with self.assertRaises(ValueError):
                seal_handoff(
                    self.volumes, source,
                    export_id=self.export_id,
                    source_revision=self.source_revision,
                    sha256='z' * 64,
                )
        finally:
            source.close()
        self.assert_volumes_empty()

        # A legal but wrong digest is a digest mismatch, not a ValueError.
        source = ShortSource(self.dump, 4096)
        try:
            with self.assertRaises(HandoffDigestMismatch):
                seal_handoff(
                    self.volumes, source,
                    export_id=self.export_id,
                    source_revision=self.source_revision,
                    sha256='0' * 64,
                )
        finally:
            source.close()
        self.assert_volumes_empty()

        with self.assertRaises(ValueError):
            source = ShortSource(self.dump, 4096)
            try:
                seal_handoff(
                    self.volumes[:2], source,
                    export_id=self.export_id,
                    source_revision=self.source_revision,
                    sha256=self.digest,
                )
            finally:
                source.close()
        with self.assertRaises(ValueError):
            seal_handoff(
                self.volumes, object(),
                export_id=self.export_id,
                source_revision=self.source_revision, sha256=self.digest,
            )
        bad_header = self.workdir / 'bad-header.dump'
        bad_header.write_bytes(b'["catalog-v1","other",1]\n')
        source = ShortSource(bad_header, 4096)
        try:
            with self.assertRaises(ValueError):
                seal_handoff(
                    self.volumes, source,
                    export_id=self.export_id,
                    source_revision=self.source_revision, sha256=self.digest,
                )
        finally:
            source.close()
        self.assert_volumes_empty()

    def test_manifest_and_repair_validation(self):
        manifest = self.seal(self.digest)
        doc = json.loads(manifest.decode('ascii'))
        good = [dict(volume) for volume in doc['volumes']]

        with self.assertRaises(ValueError):
            open_handoff(self.volumes, b'not json', sha256=self.digest)
        with self.assertRaises(ValueError):
            open_handoff(self.volumes, manifest, sha256='f' * 64)
        forged = dict(doc, length=doc['length'] - 2)
        with self.assertRaises(ValueError):
            open_handoff(self.volumes, json.dumps(forged).encode(), sha256=self.digest)
        forged = dict(doc, volumes=[dict(good[0], length=0)] + good[1:])
        with self.assertRaises(ValueError):
            open_handoff(
                self.volumes, json.dumps(forged).encode(), sha256=self.digest
            )

        for value in (True, False, -1, 3, '0', 0.0):
            with self.assertRaises(ValueError):
                repair_handoff(self.volumes, manifest, value, sha256=self.digest)
        # A valid volume is idempotent.
        self.assertEqual(
            repair_handoff(self.volumes, manifest, 1, sha256=self.digest),
            (1, doc['volumes'][1]['length'], doc['volumes'][1]['sha256']),
        )


class LargeHandoffSubprocessTests(unittest.TestCase):
    def setUp(self):
        self.workdir = Path(tempfile.mkdtemp(prefix='handoff-large-'))
        self.addCleanup(shutil.rmtree, self.workdir)

    def test_seal_degraded_read_repair_under_rss_budget(self):
        volumes = [self.workdir / ('volume-%d' % index) for index in range(3)]
        result = subprocess.run(
            [
                sys.executable, '-I', str(WORKER),
                '--module-path', str(PROJECT),
                '--stream-file', str(self.workdir / 'stream.dump'),
                '--volumes', str(volumes[0]), str(volumes[1]), str(volumes[2]),
                '--staging-dir', str(self.workdir / 'staging'),
                '--database', str(self.workdir / 'target.sqlite'),
                '--records', '512',
                '--read-chunk', '65536',
                '--missing-volume', '1',
            ],
            capture_output=True, text=True, timeout=600, check=False,
        )
        self.assertEqual(result.returncode, 0, msg=result.stderr[-4000:])
        evidence = json.loads(result.stdout.strip().splitlines()[-1])

        total = evidence['source_size']
        self.assertGreaterEqual(total, 30 * 1024 * 1024)
        sizes = evidence['volume_sizes']
        bound = 3 * total // 4 + 128 * 1024
        for size in sizes:
            self.assertLessEqual(size, bound)
        self.assertLessEqual(sum(sizes), 2 * total + 384 * 1024)

        self.assertEqual(evidence['bad_volumes_on_read'], [1])
        self.assertEqual(evidence['read_size'], total)
        self.assertEqual(evidence['read_digest'], evidence['source_digest'])
        self.assertTrue(evidence['read_matches_source'])
        self.assertEqual(
            evidence['repair_result'],
            [1, sizes[1], evidence['volume_digests_before'][1]],
        )
        self.assertTrue(evidence['replaced_volume_matches'])
        self.assertTrue(evidence['removed_volume_matches'])
        self.assertEqual(
            evidence['volume_digests_after'],
            evidence['manifest_volume_digests'],
        )
        self.assertEqual(
            evidence['volume_digests_after'],
            evidence['volume_digests_before'],
        )
        self.assertEqual(evidence['install']['staged'][2], 512)
        self.assertEqual(
            evidence['install']['status_counts']['installed'], 512
        )
        self.assertLessEqual(
            evidence['peak_delta_kb'], RSS_BUDGET_KIB,
            msg='RSS delta %d KiB exceeds %d KiB budget'
            % (evidence['peak_delta_kb'], RSS_BUDGET_KIB),
        )
        self.assertLessEqual(
            evidence['peak_over_start_kb'], RSS_BUDGET_KIB,
            msg='RSS growth %d KiB exceeds %d KiB budget'
            % (evidence['peak_over_start_kb'], RSS_BUDGET_KIB),
        )
        print(
            '场景3 实测: 源 %d 字节, 卷大小 %r, 缺卷 %r, 读出摘要匹配=%s, '
            '补卷返回 %r, 补后三卷摘要与清单一致=%s, 装入 revision=%d 键=%d, '
            'RSS 峰值增量 %d KiB、相对封存起点增长 %d KiB (上限 %d KiB)'
            % (
                total, sizes, evidence['bad_volumes_on_read'],
                evidence['read_matches_source'], evidence['repair_result'],
                evidence['volume_digests_after']
                == evidence['manifest_volume_digests'],
                evidence['install']['revision'],
                evidence['install']['staged'][2],
                evidence['peak_delta_kb'],
                evidence['peak_over_start_kb'], RSS_BUDGET_KIB,
            )
        )


if __name__ == '__main__':
    unittest.main(verbosity=2)
