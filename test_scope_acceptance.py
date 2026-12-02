"""Acceptance scenarios for ScopedCatalogReader.

Scenario 1: a relay deletes one sandwiched line (keeping the original proof)
and later substitutes a genuine but narrower slice + proof; both must raise
ScopeProofError while the target catalog, revision and ticket eligibility stay
untouched.  The original ticket then receives the real two segments.

Scenario 2: the precisely verified empty ``db/`` segment removes target
``db/old``; the gap key ``cache/keep`` survives; ``app/local`` is rewritten
and restored after fencing and stays local; an old read group keeps its old
body; a real SQLite trigger fails the delete once, then the same verified
ticket installs both regions in one revision bump.

Scenario 3: a registration holds 2,048 out-of-segment keys and one tiny
requested segment; after rewriting the in-segment key and reopening the source
instance the old checkpoint still verifies, the slice carries only
registration-time bodies and a proof under 48 KiB, and the receiver never sees
the full export or any out-of-segment body.
"""

import base64
import hashlib
import json
import os
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from batch_read import (
    ScopeProofError,
    ScopedCatalogReader,
)

PROOF_LIMIT = 48 * 1024
BULK_KEYS = 2048


class ShortReader:
    """One-pass short-read source; the caller closes it."""

    def __init__(self, data, chunk=4096):
        self._data = data
        self._chunk = chunk
        self._pos = 0
        self.delivered = 0
        self.closed = False

    def read(self, n):
        if not 1 <= n <= 128 * 1024:
            raise AssertionError('read size out of contract: %d' % n)
        if self._pos >= len(self._data):
            return b''
        size = min(n, self._chunk, len(self._data) - self._pos)
        out = self._data[self._pos:self._pos + size]
        self._pos += size
        self.delivered += len(out)
        return out

    def close(self):
        self.closed = True


class FileSource:
    def __init__(self, path, chunk=4096):
        self._stream = open(path, 'rb')
        self._chunk = chunk
        self.delivered = 0

    def read(self, n):
        out = self._stream.read(min(n, self._chunk))
        self.delivered += len(out)
        return out

    def close(self):
        self._stream.close()


def snapshot_database(path):
    with sqlite3.connect(path) as db:
        catalog = dict(db.execute('SELECT key, body FROM objects').fetchall())
        revision = db.execute(
            "SELECT value FROM _catalog_meta WHERE name='revision'"
        ).fetchone()[0]
    return catalog, revision


def read_slice_file(path):
    rows = [json.loads(line) for line in Path(path).read_text().splitlines()]
    header = rows[0]
    entries = [
        (key, base64.b64decode(blob)) for key, blob in rows[1:]
    ]
    return header, entries


class ScopeAcceptanceBase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.dir = Path(self._tmp.name)

    def make_reader(self, path, staging_name, **kwargs):
        staging = self.dir / staging_name
        staging.mkdir(exist_ok=False)
        kwargs.setdefault('max_keys', 4)
        kwargs.setdefault('retained_limit', 8 * 1024 * 1024)
        kwargs.setdefault('export_limit', 256 * 1024 * 1024)
        reader = ScopedCatalogReader(
            Path(path), staging_dir=staging, **kwargs
        )
        self.addCleanup(reader.close)
        return reader


class ScenarioOneTamperAndMixTests(ScopeAcceptanceBase):
    async def test_line_deletion_and_narrow_slice_are_rejected_then_receive(self):
        source_path = self.dir / 'source.sqlite'
        target_path = self.dir / 'target.sqlite'
        source = self.make_reader(source_path, 'source-staging')
        target = self.make_reader(target_path, 'target-staging')

        source.publish({
            'app/aaa': b'src-app-aaa',
            'app/need': b'src-app-need',
            'app/zzz': b'src-app-zzz',
            'cache/keep': b'src-cache-keep',
            'cache/mid': b'src-cache-mid',
            'db/old': b'src-db-old',
            'db/new': b'src-db-new',
            'etc/outside': b'outside',
        })
        export_id, source_revision = source.begin_export('app/', 'db0')
        checkpoint = source.export_checkpoint(export_id)
        self.assertEqual(
            checkpoint,
            (export_id, source_revision, 'app/', 'db0', checkpoint[4]),
        )
        root = checkpoint[4]
        self.assertEqual(len(root), 64)
        self.assertTrue(all(c in '0123456789abcdef' for c in root))

        app_file = self.dir / 'app.slice'
        db_file = self.dir / 'db.slice'
        narrow_file = self.dir / 'app-o.slice'
        app_proof = source.write_scope_slice(
            export_id, 'app/', 'app0', app_file
        )
        db_proof = source.write_scope_slice(
            export_id, 'db/', 'db0', db_file
        )
        narrow_proof = source.write_scope_slice(
            export_id, 'app/o', 'app0', narrow_file
        )
        self.assertLessEqual(len(app_proof), PROOF_LIMIT)
        self.assertLessEqual(len(db_proof), PROOF_LIMIT)
        self.assertLessEqual(len(narrow_proof), PROOF_LIMIT)

        app_header, app_entries = read_slice_file(app_file)
        db_header, db_entries = read_slice_file(db_file)
        narrow_header, narrow_entries = read_slice_file(narrow_file)
        self.assertEqual(app_header, ['catalog-v1', export_id, source_revision])
        self.assertEqual(
            app_entries,
            [
                ('app/aaa', b'src-app-aaa'),
                ('app/need', b'src-app-need'),
                ('app/zzz', b'src-app-zzz'),
            ],
        )
        self.assertEqual(
            db_entries,
            [('db/new', b'src-db-new'), ('db/old', b'src-db-old')],
        )
        # The narrower genuine slice puts app/need strictly outside.
        self.assertEqual(narrow_entries, [('app/zzz', b'src-app-zzz')])

        # The target already owns app/need and a db key; cache/keep is a gap
        # key that must never be touched by this ticket.
        target.publish({
            'app/need': b'TARGET-APP-NEED',
            'app/aaa': b'TARGET-APP-AAA',
            'cache/keep': b'TARGET-CACHE-KEEP',
            'db/old': b'TARGET-DB-OLD',
        })
        before_catalog, before_rev = snapshot_database(target_path)
        self.assertEqual(target.revision, before_rev)

        ranges = [('app/', 'app0'), ('db/', 'db0')]
        ticket = target.open_scope_import(ranges, checkpoint)
        self.assertIsInstance(ticket, str)

        # Attack 1: delete exactly the app/need line, keep every other received
        # record and the original proof.
        kept_lines = []
        for line in app_file.read_bytes().splitlines(keepends=True):
            parsed = json.loads(line[:-1])
            if isinstance(parsed, list) and len(parsed) == 2 \
                    and parsed[0] == 'app/need':
                continue
            kept_lines.append(line)
        tampered_app = b''.join(kept_lines)
        self.assertNotIn(b'app/need', tampered_app)

        rejection_one = None
        reader1 = ShortReader(tampered_app)
        reader_db1 = FileSource(db_file)
        try:
            target.stage_scope_import(ticket, [
                ('app/', 'app0', reader1, app_proof),
                ('db/', 'db0', reader_db1, db_proof),
            ])
            self.fail('line-deleted slice must be rejected')
        except ScopeProofError as error:
            rejection_one = str(error)
        finally:
            reader1.close()
            reader_db1.close()
        self.assertTrue(reader1.closed)

        catalog, rev = snapshot_database(target_path)
        self.assertEqual(catalog, before_catalog)
        self.assertEqual(rev, before_rev)
        self.assertFalse(target._ticket['verified'])
        with self.assertRaises(ValueError):
            target.install_import(ticket)
        self.assertEqual(sorted(os.listdir(self.dir / 'target-staging')), [])

        # Attack 2: the genuine narrower [app/o, app0) file+proof is passed
        # off as the [app/, app0) segment.
        rejection_two = None
        reader2 = FileSource(narrow_file)
        reader_db2 = FileSource(db_file)
        try:
            target.stage_scope_import(ticket, [
                ('app/', 'app0', reader2, narrow_proof),
                ('db/', 'db0', reader_db2, db_proof),
            ])
            self.fail('narrower slice impersonating the wide range must be rejected')
        except ScopeProofError as error:
            rejection_two = str(error)
        finally:
            reader2.close()
            reader_db2.close()

        catalog, rev = snapshot_database(target_path)
        self.assertEqual(catalog, before_catalog)
        self.assertEqual(rev, before_rev)
        self.assertFalse(target._ticket['verified'])
        with self.assertRaises(ValueError):
            target.install_import(ticket)
        self.assertEqual(sorted(os.listdir(self.dir / 'target-staging')), [])

        # Recovery: the same original ticket receives the real two segments.
        app_source = FileSource(app_file)
        db_source = FileSource(db_file)
        try:
            info = target.stage_scope_import(ticket, [
                ('db/', 'db0', db_source, db_proof),      # out of order
                ('app/', 'app0', app_source, app_proof),
            ])
        finally:
            app_source.close()
            db_source.close()
        self.assertEqual(
            info,
            (export_id, source_revision, len(app_entries) + len(db_entries)),
        )
        self.assertEqual(info[2], 5)

        revision, decisions = target.install_import(ticket)
        decision_map = dict(decisions)
        self.assertEqual(decision_map['app/need'], 'installed')
        self.assertEqual(decision_map['app/aaa'], 'installed')
        self.assertEqual(decision_map['app/zzz'], 'installed')
        self.assertEqual(decision_map['db/old'], 'installed')
        self.assertEqual(decision_map['db/new'], 'installed')
        self.assertNotIn('cache/keep', decision_map)
        self.assertEqual(revision, before_rev + 1)

        final, final_rev = snapshot_database(target_path)
        self.assertEqual(final_rev, revision)
        self.assertEqual(final['app/need'], b'src-app-need')
        self.assertEqual(final['app/aaa'], b'src-app-aaa')
        self.assertEqual(final['app/zzz'], b'src-app-zzz')
        self.assertEqual(final['db/old'], b'src-db-old')
        self.assertEqual(final['db/new'], b'src-db-new')
        # Gap key between the two authorized regions is untouched.
        self.assertEqual(final['cache/keep'], b'TARGET-CACHE-KEEP')
        self.assertEqual(sorted(os.listdir(self.dir / 'target-staging')), [])

        print('场景1 实际证明拒绝: 删行 -> %s' % rejection_one)
        print('场景1 实际证明拒绝: 窄段冒充 -> %s' % rejection_two)
        print('场景1 失败前后代次: 攻击前=%d 两次拒绝后=%d 成功装入后=%d；'
              'app/need=%r，cache/keep 原样=%r，decisions=%s'
              % (before_rev, before_rev, revision,
                 final['app/need'], final['cache/keep'],
                 [d[1] for d in decisions]))


class ScenarioTwoEmptyDbTriggerTests(ScopeAcceptanceBase):
    async def test_empty_db_removal_trigger_retry_old_group_and_gap_key(self):
        source_path = self.dir / 'source2.sqlite'
        target_path = self.dir / 'target2.sqlite'
        source = self.make_reader(source_path, 'source2-staging')
        target = self.make_reader(target_path, 'target2-staging', max_keys=4,
                                  retained_limit=8 * 1024 * 1024)

        source.publish({
            'app/a': b'app-a-NEW',
            'app/local': b'local-source-body',
            'app/source-only': b'app-only-body',
            'cache/keep': b'cache-source-body',
            'cache/other': b'cache-other-body',
        })
        export_id, source_revision = source.begin_export('app/', 'db0')
        checkpoint = source.export_checkpoint(export_id)
        app_file = self.dir / 'app2.slice'
        db_file = self.dir / 'db2.slice'
        app_proof = source.write_scope_slice(
            export_id, 'app/', 'app0', app_file
        )
        db_proof = source.write_scope_slice(
            export_id, 'db/', 'db0', db_file
        )
        _header, db_entries = read_slice_file(db_file)
        self.assertEqual(db_entries, [])  # precisely verified empty db segment
        self.assertLessEqual(len(db_proof), PROOF_LIMIT)

        target.publish({
            'app/a': b'app-a-OLD',
            'app/local': b'local-original-body',
            'cache/keep': b'cache-keep-LOCAL',
            'db/old': b'db-old-OLD-BODY',
        })
        rev_at_fence = target.revision
        self.assertEqual(rev_at_fence, 1)

        ticket = target.open_scope_import(
            [('app/', 'app0'), ('db/', 'db0')], checkpoint
        )
        # Old group waiting on the db/old body pinned at the fence revision.
        old_group = target.submit(['db/old'])
        group_bound_revision = target._groups[-1].revision

        # Real local churn after fencing: rewrite app/local and restore the
        # exact original bytes; the new incarnation stays locally owned.
        target.publish({'app/local': b'TEMP-REWRITE'})
        target.publish({'app/local': b'local-original-body'})
        rev_after_churn = target.revision
        self.assertEqual(rev_after_churn, 3)

        before_catalog, rev_before_install = snapshot_database(target_path)
        self.assertEqual(rev_before_install, 3)

        app_source = FileSource(app_file)
        db_source = FileSource(db_file)
        try:
            info = target.stage_scope_import(ticket, [
                ('app/', 'app0', app_source, app_proof),
                ('db/', 'db0', db_source, db_proof),
            ])
        finally:
            app_source.close()
            db_source.close()
        self.assertEqual(info, (export_id, source_revision, 3))
        self.assertTrue(target._ticket['verified'])

        # Inject a real SQLite trigger that fails the db/old deletion.
        trigger_conn = sqlite3.connect(target_path)
        try:
            trigger_conn.execute(
                "CREATE TRIGGER fail_scope_db_old BEFORE DELETE ON objects "
                "WHEN OLD.key = 'db/old' "
                "BEGIN SELECT RAISE(ABORT, 'injected scope install failure'); "
                "END"
            )
            trigger_conn.commit()
            trigger_failure = None
            try:
                target.install_import(ticket)
                self.fail('trigger failure must abort the install')
            except sqlite3.DatabaseError as error:
                trigger_failure = '%s: %s' % (type(error).__name__, error)
        finally:
            trigger_conn.execute('DROP TRIGGER IF EXISTS fail_scope_db_old')
            trigger_conn.commit()
            trigger_conn.close()

        catalog, rev_after_trigger = snapshot_database(target_path)
        self.assertEqual(catalog, before_catalog)
        self.assertEqual(rev_after_trigger, rev_before_install)
        self.assertEqual(target.revision, rev_before_install)
        # The verified ticket and its staging survive the write failure.
        self.assertTrue(target._ticket['verified'])
        self.assertTrue(Path(target._ticket['staging_path']).exists())

        # Remove the fault and retry the SAME ticket with no re-reception.
        revision, decisions = target.install_import(ticket)
        decision_map = dict(decisions)
        self.assertEqual(decisions, (
            ('app/a', 'installed'),
            ('app/local', 'kept_local'),
            ('app/source-only', 'installed'),
            ('db/old', 'removed'),
        ))
        self.assertEqual(revision, rev_before_install + 1)  # one bump for two ranges

        final, final_rev = snapshot_database(target_path)
        self.assertEqual(final_rev, revision)
        self.assertEqual(final['app/a'], b'app-a-NEW')
        self.assertEqual(final['app/local'], b'local-original-body')
        self.assertEqual(final['app/source-only'], b'app-only-body')
        self.assertNotIn('db/old', final)
        # Gap key between [app/,app0) and [db/,db0) is untouched.
        self.assertEqual(final['cache/keep'], b'cache-keep-LOCAL')

        # The old group still receives its pinned original db/old body.
        self.assertEqual(
            target.dispatch(),
            (group_bound_revision, ('db/old',)),
        )
        self.assertEqual(await old_group, (b'db-old-OLD-BODY',))

        # New groups see both regions' changes and the unchanged gap key.
        fresh = target.submit(['db/old', 'app/a', 'cache/keep'])
        self.assertEqual(target.dispatch(), (revision,
                                             ('db/old', 'app/a', 'cache/keep')))
        self.assertEqual(
            await fresh,
            (None, b'app-a-NEW', b'cache-keep-LOCAL'),
        )
        self.assertEqual(sorted(os.listdir(self.dir / 'target2-staging')), [])

        print('场景2 触发写失败实际异常: %s' % trigger_failure)
        print('场景2 代次: 圈定后本地改写完成=%d；触发器失败后=%d（应保持）；'
              '同票据重试成功后=%d（仅 +1）'
              % (rev_after_churn, rev_after_trigger, revision))
        print('场景2 成功装入键决定:', decisions)
        print('场景2 终态: db/old 存在=%s；app/local=%r；cache/keep=%r；'
              '旧组正文=%r；新组=%r'
              % ('db/old' in final, final['app/local'], final['cache/keep'],
                 b'db-old-OLD-BODY',
                 (None, b'app-a-NEW', b'cache-keep-LOCAL')))


class ScenarioThreeLargeOutOfScopeTests(ScopeAcceptanceBase):
    async def test_2048_out_of_scope_keys_stable_checkpoint_small_proof(self):
        source_path = self.dir / 'source3.sqlite'
        target_path = self.dir / 'target3.sqlite'
        source_staging = self.dir / 'source3-staging'
        source = self.make_reader(source_path, source_staging.name)

        # 2,048 distinct out-of-segment keys inside the same registration.
        for base in range(0, BULK_KEYS, 128):
            batch = {
                'bulk/k%04d' % index: b'bulk-body-%d' % index
                for index in range(base, min(base + 128, BULK_KEYS))
            }
            source.publish(batch)
        source.publish({
            'keep/a': b'keep-a-v1',
            'keep/doc': b'keep-doc-v1',
        })

        export_id, source_revision = source.begin_export('bulk/', 'keep0')
        checkpoint_old = source.export_checkpoint(export_id)
        root_old = checkpoint_old[4]
        self.assertLessEqual(
            len(source.export_checkpoint(export_id)[4]), 64
        )

        # Rewrite an in-segment key AFTER registration: the captured slice must
        # still carry the registration-time body.
        source.publish({'keep/doc': b'keep-doc-REWRITTEN-AFTER-REGISTER'})
        source.close()

        # Reopen the coordinating instance from the same durable database.
        reopened_staging = self.dir / 'source3-reopened-staging'
        reopened_staging.mkdir()
        source2 = ScopedCatalogReader(
            source_path, max_keys=4, retained_limit=8 * 1024 * 1024,
            export_limit=256 * 1024 * 1024, staging_dir=reopened_staging,
        )
        self.addCleanup(source2.close)

        checkpoint_new = source2.export_checkpoint(export_id)
        self.assertEqual(checkpoint_new, checkpoint_old)
        self.assertEqual(checkpoint_new[4], root_old)

        slice_file = self.dir / 'keep.slice'
        proof = source2.write_scope_slice(
            export_id, 'keep/', 'keep0', slice_file
        )
        proof_bytes = len(proof)
        file_bytes = slice_file.stat().st_size
        self.assertLessEqual(proof_bytes, PROOF_LIMIT)

        header, entries = read_slice_file(slice_file)
        self.assertEqual(header, ['catalog-v1', export_id, source_revision])
        self.assertEqual(
            entries,
            [('keep/a', b'keep-a-v1'), ('keep/doc', b'keep-doc-v1')],
        )
        slice_text = slice_file.read_text()
        self.assertNotIn('bulk/', slice_text)
        self.assertNotIn('keep-doc-REWRITTEN', slice_text)
        # The proof carries digests/metadata only: no out-of-segment body and
        # no rewritten in-segment body.
        self.assertNotIn(b'keep-doc-REWRITTEN', proof)
        self.assertNotIn(b'bulk-body-', proof)

        # The ordinary whole export still works and is deliberately much
        # larger; it is never handed to the receiving process.
        full_file = self.dir / 'full.dump'
        full_digest = source2.write_export(export_id, full_file)
        full_bytes = full_file.stat().st_size
        self.assertLess(file_bytes, 4 * 1024)
        self.assertGreater(full_bytes, 50 * 1024)
        self.assertGreater(full_bytes, file_bytes * 50)
        full_header, full_entries = read_slice_file(full_file)
        self.assertEqual(full_header, ['catalog-v1', export_id, source_revision])
        self.assertEqual(len(full_entries), BULK_KEYS + 2)
        self.assertTrue(
            any(key.startswith('bulk/') for key, _body in full_entries)
        )
        self.assertEqual(
            {key for key, _body in full_entries if key.startswith('keep/')},
            {'keep/a', 'keep/doc'},
        )
        # The full export's captured keep body is the registration-time one.
        full_keep = dict(full_entries)
        self.assertEqual(full_keep['keep/doc'], b'keep-doc-v1')
        self.assertEqual(
            full_digest, hashlib.sha256(full_file.read_bytes()).hexdigest()
        )

        # An independent connection can truncate the WAL while the idle
        # registration/checkpoint/slice operations have left no open tx.
        observer = sqlite3.connect(source_path)
        try:
            self.assertEqual(
                observer.execute('PRAGMA journal_mode').fetchone()[0].lower(),
                'wal',
            )
            checkpoint_result = observer.execute(
                'PRAGMA wal_checkpoint(TRUNCATE)'
            ).fetchone()
            self.assertEqual(checkpoint_result[0], 0)
            wal_path = Path(str(source_path) + '-wal')
            self.assertTrue(not wal_path.exists() or wal_path.stat().st_size == 0)
        finally:
            observer.close()

        # Receive only the tiny real slice with the old trusted checkpoint.
        target = self.make_reader(target_path, 'target3-staging')
        target.publish({'keep/doc': b'keep-doc-TARGET-OLD'})
        ticket = target.open_scope_import(
            [('keep/', 'keep0')], checkpoint_old
        )
        slice_source = ShortReader(slice_file.read_bytes(), chunk=1234)
        try:
            info = target.stage_scope_import(ticket, [
                ('keep/', 'keep0', slice_source, proof),
            ])
        finally:
            slice_source.close()
        self.assertEqual(info, (export_id, source_revision, 2))
        self.assertEqual(slice_source.delivered, file_bytes)

        # The receiver's staging database holds only the two segment records.
        staging_db = sqlite3.connect(target._ticket['staging_path'])
        try:
            staged_keys = [
                key for (key,) in staging_db.execute(
                    'SELECT key FROM items ORDER BY seq'
                )
            ]
        finally:
            staging_db.close()
        self.assertEqual(staged_keys, ['keep/a', 'keep/doc'])

        revision, decisions = target.install_import(ticket)
        final, _rev = snapshot_database(target_path)
        self.assertEqual(final['keep/a'], b'keep-a-v1')
        self.assertEqual(final['keep/doc'], b'keep-doc-v1')
        self.assertNotIn('bulk/k0000', final)
        self.assertEqual(
            dict(decisions)['keep/doc'], 'installed'
        )

        print('场景3 实际字节数: 证明 proof=%d B (上限 %d B)；切片文件=%d B；'
              '整份导出=%d B（未交付接收站）'
              % (proof_bytes, PROOF_LIMIT, file_bytes, full_bytes))
        print('场景3 承诺稳定性: 改写段内键并重开源实例后 checkpoint 仍为 %s；'
              '切片键集=%s；接收装入 revision=%d decisions=%s'
              % (root_old, [key for key, _ in entries], revision,
                 [d[1] for d in decisions]))


if __name__ == '__main__':
    unittest.main(verbosity=2)
