"""Acceptance scenario 3: clean-subprocess, full-capacity import.

A legacy (pre-export) target starts at the 4,096-key ceiling, with 1,023 keys
inside the handover range that the source file omits.  The worker streams
1,024 new 64 KiB range bodies through short reads.  The first install must
report 4,097 required keys and change nothing; after one normal out-of-range
publish deletion, the same ticket installs to exactly 4,096 keys with a
single revision bump.  RSS growth and staging usage are measured in the
isolated worker process.
"""

import asyncio
import json
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

PROJECT = Path(__file__).resolve().parent
WORKER = PROJECT / 'import_worker.py'
RSS_BUDGET_KIB = 48 * 1024
STAGING_HEADROOM = 16 * 1024 * 1024
BODY = bytes([7]) * 65536
CEILING = 4096
OMITTED_IN_RANGE = 1023
NEW_RANGE_KEYS = 1024


def build_legacy_full_catalog(path):
    """Fill a legacy CatalogBatchReader database to the 4,096-key ceiling."""
    sys.path.insert(0, str(PROJECT))
    from batch_read import CatalogBatchReader

    async def build():
        reader = CatalogBatchReader(
            path, max_keys=32, retained_limit=8 * 1024 * 1024
        )
        try:
            # 1,023 range keys the source will omit (they must be removed),
            # plus 3,073 out-of-range keys, totalling the 4,096 ceiling.  The
            # omitted keys use an "old/" prefix that still falls inside the
            # fenced [imp/, imp0) range but never appears in the source file,
            # so they classify as removed rather than colliding with new keys.
            all_changes = {}
            for index in range(OMITTED_IN_RANGE):
                all_changes['imp/old/%04d' % index] = BODY
            for index in range(CEILING - OMITTED_IN_RANGE):
                all_changes['out/%04d' % index] = BODY
            items = list(all_changes.items())
            assert len(items) == CEILING
            for base in range(0, len(items), 128):
                reader.publish(dict(items[base:base + 128]))
        finally:
            reader.close()

    asyncio.run(build())


def run_worker(database, staging_dir, stream_file, delete_key=None):
    cmd = [
        sys.executable, '-I', str(WORKER),
        '--module-path', str(PROJECT),
        '--database', str(database),
        '--staging-dir', str(staging_dir),
        '--stream-file', str(stream_file),
        '--start', 'imp/',
        '--stop', 'imp0',
        '--new-keys', str(NEW_RANGE_KEYS),
        '--read-chunk', '4096',
    ]
    if delete_key:
        cmd += ['--delete-key', delete_key]
    return subprocess.run(
        cmd, capture_output=True, text=True, timeout=600, check=False
    )


class LargeImportSubprocessTests(unittest.TestCase):
    def setUp(self):
        self.workdir = Path(tempfile.mkdtemp(prefix='import-large-'))
        self.addCleanup(shutil.rmtree, self.workdir)
        self.db_dir = self.workdir / 'db'
        self.db_dir.mkdir()
        self.database = self.db_dir / 'catalog.sqlite'
        self.staging = self.workdir / 'staging'
        self.staging.mkdir()
        build_legacy_full_catalog(self.database)
        with sqlite3.connect(self.database) as db:
            self.initial_count = db.execute(
                'SELECT COUNT(*) FROM objects'
            ).fetchone()[0]
            self.initial_revision = db.execute(
                "SELECT value FROM _catalog_meta WHERE name='revision'"
            ).fetchone()[0]
        self.assertEqual(self.initial_count, CEILING)

    def test_capacity_refusal_then_retry_to_ceiling(self):
        # First run: no out-of-range deletion, so the net install would hold
        # 4,097 keys and must be refused, leaving catalog and revision intact.
        first_stream = self.workdir / 'stream-first.dump'
        first = run_worker(self.database, self.staging, first_stream)
        self.assertEqual(first.returncode, 0, msg=first.stderr)
        evidence = json.loads(first.stdout.strip().splitlines()[-1])
        self.assertEqual(evidence['staged'][2], NEW_RANGE_KEYS)
        self.assertEqual(
            evidence['capacity_refusal'],
            {'required_keys': CEILING + 1, 'limit': CEILING},
        )
        self.assertTrue(evidence['skipped_retry'])

        # Catalog and revision unchanged after the refused install.
        with sqlite3.connect(self.database) as db:
            count = db.execute('SELECT COUNT(*) FROM objects').fetchone()[0]
            revision = db.execute(
                "SELECT value FROM _catalog_meta WHERE name='revision'"
            ).fetchone()[0]
        self.assertEqual(count, CEILING)
        self.assertEqual(revision, self.initial_revision)
        self.assertTrue(evidence['ticket_still_present'])

        # Staging must stay within received bytes plus the 16 MiB headroom.
        self.assertLessEqual(
            evidence['staging_bytes_after_stage'],
            evidence['received_bytes'] + STAGING_HEADROOM,
        )
        self.assertLessEqual(
            evidence['staging_bytes_after_refusal'],
            evidence['received_bytes'] + STAGING_HEADROOM,
        )
        # That process released its ticket and swept staging on close.
        self.assertEqual(sorted(self.staging.iterdir()), [])

        # Second run re-fences and re-stages, refuses once, then performs one
        # normal out-of-range publish deletion and retries the SAME verified
        # ticket (no second stream) to land exactly on the 4,096 ceiling.
        second_stream = self.workdir / 'stream-second.dump'
        second = run_worker(self.database, self.staging, second_stream,
                            delete_key='out/0000')
        self.assertEqual(second.returncode, 0, msg=second.stderr)
        result = json.loads(second.stdout.strip().splitlines()[-1])
        self.assertEqual(
            result['capacity_refusal'],
            {'required_keys': CEILING + 1, 'limit': CEILING},
        )
        self.assertFalse(result['skipped_retry'])
        self.assertEqual(result['final_key_count'], CEILING)
        self.assertEqual(result['final_new_key_present'], NEW_RANGE_KEYS)

        # One revision for the ordinary deletion plus exactly one revision
        # increment for the whole multi-change install.
        self.assertEqual(
            result['revision_after_install'],
            result['revision_at_open'] + 2,
        )
        # 1,024 installs + 1,023 removals = 2,047 effective changes.
        self.assertEqual(
            result['decision_counts']['installed'], NEW_RANGE_KEYS
        )
        self.assertEqual(
            result['decision_counts']['removed'], OMITTED_IN_RANGE
        )
        self.assertEqual(result['decision_total'],
                         NEW_RANGE_KEYS + OMITTED_IN_RANGE)

        # Staging fully released and RSS within the 48 MiB budget.
        self.assertEqual(result['staging_bytes_after_install'], 0)
        self.assertEqual(result['staging_entries'], [])
        self.assertLessEqual(
            result['peak_delta_kb'], RSS_BUDGET_KIB,
            msg='RSS delta %d KiB exceeds %d KiB'
            % (result['peak_delta_kb'], RSS_BUDGET_KIB),
        )
        with sqlite3.connect(self.database) as db:
            final_revision = db.execute(
                "SELECT value FROM _catalog_meta WHERE name='revision'"
            ).fetchone()[0]
            final_count = db.execute(
                'SELECT COUNT(*) FROM objects'
            ).fetchone()[0]
        self.assertEqual(final_count, CEILING)
        self.assertEqual(final_revision, self.initial_revision + 2)
        print(
            '场景3 实际结果: 首次拒绝 required=%d/limit=%d；删一个范围外键后 '
            '同票据装入 %d 键、有效变更 %d 项、代次 +1，RSS 增量 %d KiB，暂存已释放'
            % (
                evidence['capacity_refusal']['required_keys'],
                evidence['capacity_refusal']['limit'],
                result['final_key_count'],
                result['decision_total'],
                result['peak_delta_kb'],
            )
        )


if __name__ == '__main__':
    unittest.main(verbosity=2)
