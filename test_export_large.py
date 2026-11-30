"""Acceptance scenario 3: clean-subprocess large export and write-failure retry.

The heavy work runs in an isolated subprocess via ``export_worker.py`` so the
measured RSS reflects a process that starts from process launch, not a test
runner already holding memory.  The subprocess runs under ``python -I`` with
an explicit module path, and its database lives in its own directory.
"""

import json
import os
import resource
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

PROJECT = Path(__file__).resolve().parent
WORKER = PROJECT / 'export_worker.py'
N_KEYS = 2048
BODY = bytes([7]) * 65536
RSS_BUDGET_KIB = 48 * 1024
WRITE_LIMIT_BYTES = 2 * 1024 * 1024


def build_catalog(path, legacy):
    """Create the 2048 x 64 KiB catalog using the public reader API."""
    sys.path.insert(0, str(PROJECT))
    from batch_read import CatalogBatchReader, ExportingCatalogReader
    import asyncio

    async def build():
        if legacy:
            reader = CatalogBatchReader(
                path, max_keys=32, retained_limit=8 * 1024 * 1024
            )
        else:
            reader = ExportingCatalogReader(
                path, max_keys=32, retained_limit=8 * 1024 * 1024,
                export_limit=256 * 1024 * 1024,
            )
        try:
            for base in range(0, N_KEYS, 128):
                changes = {
                    'k%04d' % index: BODY
                    for index in range(base, min(base + 128, N_KEYS))
                }
                reader.publish(changes)
        finally:
            reader.close()

    asyncio.run(build())


def run_worker(database, destination, fsize_limit=0):
    cmd = [
        sys.executable, '-I', str(WORKER),
        '--module-path', str(PROJECT),
        '--database', str(database),
        '--destination', str(destination),
        '--start', 'k0000',
        '--stop', 'k9999',
    ]
    if fsize_limit:
        cmd += ['--fsize-limit', str(fsize_limit)]
    return subprocess.run(
        cmd, capture_output=True, text=True, timeout=300, check=False
    )


class LargeExportSubprocessTests(unittest.TestCase):
    def setUp(self):
        self.workdir = Path(tempfile.mkdtemp(prefix='export-large-'))
        self.addCleanup(shutil.rmtree, self.workdir)

    def _measure(self, legacy):
        tag = 'old' if legacy else 'new'
        db_dir = self.workdir / ('db-' + tag)
        db_dir.mkdir()
        database = db_dir / 'catalog.sqlite'
        build_catalog(database, legacy)
        destination = self.workdir / ('out-%s.dump' % tag)

        result = run_worker(database, destination)
        self.assertEqual(
            result.returncode, 0,
            msg='worker stderr:\n%s' % result.stderr,
        )
        evidence = json.loads(result.stdout.strip().splitlines()[-1])
        self.assertEqual(evidence['key_count'], N_KEYS)
        self.assertEqual(evidence['digest'], evidence['file_digest'])
        self.assertLessEqual(
            evidence['peak_delta_kb'], RSS_BUDGET_KIB,
            msg='RSS delta %d KiB exceeds %d KiB budget'
            % (evidence['peak_delta_kb'], RSS_BUDGET_KIB),
        )
        return evidence, destination, database

    def test_new_format_peak_rss_size_and_digest(self):
        evidence, destination, database = self._measure(legacy=False)
        self.assertEqual(evidence['file_size'], destination.stat().st_size)
        # Every body line carries 64 KiB base64-encoded; sanity-check the
        # observed output against the lower bound of raw body bytes.
        self.assertGreaterEqual(
            evidence['file_size'], N_KEYS * 65536
        )

    def test_legacy_format_peak_rss(self):
        evidence, _destination, database = self._measure(legacy=True)
        # Opening a legacy database transparently enabled export support.
        with sqlite3.connect(database) as db:
            self.assertEqual(
                db.execute(
                    "SELECT value FROM _catalog_meta WHERE name='export_limit'"
                ).fetchone()[0],
                256 * 1024 * 1024,
            )

    def test_write_limit_preserves_old_file_and_cleans_temporaries(self):
        database = self.workdir / 'db-fail' / 'catalog.sqlite'
        database.parent.mkdir()
        build_catalog(database, legacy=False)
        destination = self.workdir / 'out-fail.dump'
        sentinel = b'pre-existing delivery file that must survive\n'
        destination.write_bytes(sentinel)

        # Cap file size at 2 MiB: streaming the 171 MiB export must fail with
        # the native OS error, leaving the original destination untouched.
        result = run_worker(database, destination,
                            fsize_limit=WRITE_LIMIT_BYTES)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('File too large', result.stderr)
        self.assertEqual(destination.read_bytes(), sentinel)
        leftovers = [
            entry.name for entry in self.workdir.iterdir()
            if entry.name.startswith('.export-')
        ]
        self.assertEqual(leftovers, [])

        # Remove the cap and retry the same registration and path: the
        # delivery now succeeds and can be confirmed by the observed digest.
        result = run_worker(database, destination)
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        evidence = json.loads(result.stdout.strip().splitlines()[-1])
        self.assertEqual(evidence['key_count'], N_KEYS)
        self.assertEqual(evidence['digest'], evidence['file_digest'])
        self.assertLessEqual(evidence['peak_delta_kb'], RSS_BUDGET_KIB)
        self.assertEqual(destination.stat().st_size, evidence['file_size'])


if __name__ == '__main__':
    unittest.main(verbosity=2)
