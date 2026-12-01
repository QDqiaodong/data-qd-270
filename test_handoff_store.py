"""Fast, subprocess-free checks for the three-volume handoff primitives."""

import hashlib
import io
import json
import os
import shutil
import tempfile
import unittest
from pathlib import Path

from handoff_store import (
    HandoffDigestMismatch,
    HandoffUnavailable,
    open_handoff,
    repair_handoff,
    seal_handoff,
)


class ShortSource:
    """One-pass source whose only surface is read(n), honouring short reads."""

    def __init__(self, data, chunk):
        self._data = data
        self._chunk = chunk
        self._pos = 0

    def read(self, n):
        if not 1 <= n <= 128 * 1024:
            raise AssertionError('read size out of contract')
        if self._pos >= len(self._data):
            return b''
        size = min(n, self._chunk, len(self._data) - self._pos)
        out = self._data[self._pos:self._pos + size]
        self._pos += size
        return out


def valid_stream(payload_len):
    header = b'["catalog-v1","export-1",0]\n'
    return header + bytes((index * 37) % 256 for index in range(payload_len))


def read_all(reader, chunk):
    out = b''
    while True:
        data = reader.read(chunk)
        if not data:
            return out
        out += data


class HandoffPrimitiveTests(unittest.TestCase):
    def setUp(self):
        self.workdir = Path(tempfile.mkdtemp(prefix='handoff-unit-'))
        self.addCleanup(shutil.rmtree, self.workdir)

    def volumes(self):
        self._group = getattr(self, '_group', 0) + 1
        dirs = []
        for index in range(3):
            directory = self.workdir / ('g%d-v%d' % (self._group, index))
            directory.mkdir()
            dirs.append(directory)
        return dirs

    def do_seal(self, data, dirs, chunk):
        digest = hashlib.sha256(data).hexdigest()
        manifest = seal_handoff(
            dirs, ShortSource(data, chunk),
            export_id='export-1', source_revision=0, sha256=digest,
        )
        return digest, manifest

    def test_size_bounds_odd_and_even_tails(self):
        for payload in (1, 2, 3, 4, 5, 63, 64, 65, 1023, 4096, 65537):
            data = valid_stream(payload)
            dirs = self.volumes()
            digest, manifest = self.do_seal(data, dirs, 7)
            total = len(data)
            sizes = [
                (directory / 'catalog.handoff').stat().st_size
                for directory in dirs
            ]
            per_volume = 3 * total // 4 + 128 * 1024
            for size in sizes:
                self.assertLessEqual(size, per_volume)
            self.assertLessEqual(sum(sizes), 2 * total + 384 * 1024)
            self.assertLessEqual(len(manifest), 1024 * 1024)
            with open_handoff(dirs, manifest, sha256=digest) as reader:
                self.assertEqual(reader.bad_volumes, ())
                self.assertEqual(read_all(reader, 97), data)
                # The final read is the whole remaining tail, not an error.
                tail = reader.read(128 * 1024)
                self.assertEqual(tail, b'')

    def test_each_single_volume_fault(self):
        data = valid_stream(4093)
        digest = hashlib.sha256(data).hexdigest()
        for faulty in range(3):
            dirs = self.volumes()
            manifest = seal_handoff(
                dirs, ShortSource(data, 4093),
                export_id='export-1', source_revision=0, sha256=digest,
            )
            path = dirs[faulty] / 'catalog.handoff'
            if faulty % 2:
                path.unlink()
            else:
                raw = bytearray(path.read_bytes())
                raw[len(raw) // 2] ^= 0xFF
                path.write_bytes(raw)
            with open_handoff(dirs, manifest, sha256=digest) as reader:
                self.assertEqual(reader.bad_volumes, (faulty,))
                self.assertEqual(read_all(reader, 64 * 1024), data)
            self.assertEqual(
                repair_handoff(dirs, manifest, faulty, sha256=digest)[0], faulty
            )
            with open_handoff(dirs, manifest, sha256=digest) as reader:
                self.assertEqual(reader.bad_volumes, ())
                self.assertEqual(read_all(reader, 64 * 1024), data)

    def test_two_faults_unavailable_and_reports_all(self):
        data = valid_stream(1000)
        digest = hashlib.sha256(data).hexdigest()
        dirs = self.volumes()
        manifest = seal_handoff(
            dirs, ShortSource(data, 500),
            export_id='export-1', source_revision=0, sha256=digest,
        )
        (dirs[1] / 'catalog.handoff').unlink()
        (dirs[2] / 'catalog.handoff').unlink()
        with self.assertRaises(HandoffUnavailable) as caught:
            open_handoff(dirs, manifest, sha256=digest)
        self.assertEqual(caught.exception.bad_volumes, (1, 2))
        # Repairing one of two faulty volumes is also refused.
        with self.assertRaises(HandoffUnavailable) as caught:
            repair_handoff(dirs, manifest, 1, sha256=digest)
        self.assertEqual(caught.exception.bad_volumes, (1, 2))

    def test_repair_is_idempotent_and_reusable(self):
        data = valid_stream(300)
        digest = hashlib.sha256(data).hexdigest()
        dirs = self.volumes()
        manifest = seal_handoff(
            dirs, ShortSource(data, 300),
            export_id='export-1', source_revision=0, sha256=digest,
        )
        doc = json.loads(manifest)
        (dirs[0] / 'catalog.handoff').unlink()
        first = repair_handoff(dirs, manifest, 0, sha256=digest)
        self.assertEqual(
            first,
            (0, doc['volumes'][0]['length'], doc['volumes'][0]['sha256']),
        )
        self.assertEqual(repair_handoff(dirs, manifest, 0, sha256=digest), first)

    def test_digest_and_manifest_rejection(self):
        data = valid_stream(10)
        dirs = self.volumes()
        with self.assertRaises(HandoffDigestMismatch):
            seal_handoff(
                dirs, ShortSource(data, 10),
                export_id='export-1', source_revision=0, sha256='0' * 64,
            )
        for directory in dirs:
            self.assertEqual(list(directory.iterdir()), [])

        digest = hashlib.sha256(data).hexdigest()
        manifest = seal_handoff(
            dirs, ShortSource(data, 10),
            export_id='export-1', source_revision=0, sha256=digest,
        )
        for bad in (b'{}', b'not-json', manifest[:-1]):
            with self.assertRaises(ValueError):
                open_handoff(dirs, bad, sha256=digest)
        with self.assertRaises(ValueError):
            open_handoff(dirs, manifest, sha256='1' * 64)

    def test_volume_directory_validation(self):
        data = valid_stream(10)
        with self.assertRaises(ValueError):
            seal_handoff(
                ['a', 'b'], ShortSource(data, 10),
                export_id='export-1', source_revision=0,
                sha256=hashlib.sha256(data).hexdigest(),
            )
        missing = self.workdir / 'absent'
        with self.assertRaises(ValueError):
            seal_handoff(
                [missing, self.workdir, self.workdir / 'x'],
                ShortSource(data, 10),
                export_id='export-1', source_revision=0,
                sha256=hashlib.sha256(data).hexdigest(),
            )


if __name__ == '__main__':
    unittest.main(verbosity=2)
