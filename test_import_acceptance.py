"""Acceptance scenarios 1 and 2 for ImportingCatalogReader.

The source ``edge/`` file is produced by a real ``ExportingCatalogReader``.
Everything runs through the public API; the only fault injection is a real
SQLite trigger created from an independent connection.
"""

import base64
import hashlib
import io
import json
import os
import sqlite3
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from batch_read import (
    ExportingCatalogReader,
    ImportCapacity,
    ImportDigestMismatch,
    ImportFormatError,
    ImportingCatalogReader,
    ReadFull,
    RetentionFull,
)


def catalog_v1_bytes(export_id, revision, entries):
    buffer = io.BytesIO()
    header = json.dumps(
        ['catalog-v1', export_id, revision],
        ensure_ascii=True, separators=(',', ':'),
    ).encode('ascii') + b'\n'
    buffer.write(header)
    for key, body in entries:
        line = json.dumps(
            [key, base64.standard_b64encode(body).decode('ascii')],
            ensure_ascii=True, separators=(',', ':'),
        ).encode('ascii') + b'\n'
        buffer.write(line)
    data = buffer.getvalue()
    return data, hashlib.sha256(data).hexdigest()


class ShortReader:
    """One-pass, short-read source closed by the caller."""

    def __init__(self, data, chunk=4096):
        self._data = data
        self._chunk = chunk
        self._pos = 0
        self.closed = False

    def read(self, n):
        if not 1 <= n <= 128 * 1024:
            raise AssertionError('read size out of contract: %d' % n)
        if self._pos >= len(self._data):
            return b''
        size = min(n, self._chunk, len(self._data) - self._pos)
        out = self._data[self._pos:self._pos + size]
        self._pos += size
        return out

    def close(self):
        self.closed = True


class GatedReader(ShortReader):
    """Block the first read until an independent observer releases the gate."""

    def __init__(self, data, started, gate):
        super().__init__(data, chunk=4096)
        self._started = started
        self._gate = gate
        self._first = True

    def read(self, n):
        if self._first:
            self._first = False
            self._started.set()
            if not self._gate.wait(10):
                raise RuntimeError('observer never released the stream gate')
        return super().read(n)


class ScenarioOneTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.dir = Path(self._tmp.name)
        self.source_path = self.dir / 'source.sqlite'
        self.target_path = self.dir / 'target.sqlite'
        self.staging = self.dir / 'staging'
        self.staging.mkdir()

    def target_reader(self, **kwargs):
        kwargs.setdefault('max_keys', 4)
        kwargs.setdefault('retained_limit', 64)
        kwargs.setdefault('export_limit', 256 * 1024 * 1024)
        reader = ImportingCatalogReader(
            self.target_path, staging_dir=self.staging, **kwargs
        )
        self.addCleanup(reader.close)
        return reader

    def _build_source_file(self):
        """Use a real ExportingCatalogReader to produce the edge/ handover."""
        source = ExportingCatalogReader(
            self.source_path, max_keys=4, retained_limit=64,
            export_limit=256 * 1024 * 1024,
        )
        try:
            source.publish({
                'edge/flip': b'flip-new',
                'edge/missing': b'missing-new',
                'edge/patch': b'patch-NEW',
                'edge/same': b'same-body',
                'outside/x': b'not-in-range',
            })
            export_id, revision = source.begin_export('edge/', 'edge0')
            digest = source.write_export(export_id, self.dir / 'edge.dump')
        finally:
            source.close()
        data = (self.dir / 'edge.dump').read_bytes()
        return export_id, revision, digest, data

    def _snapshot_target(self, reader):
        with sqlite3.connect(self.target_path) as db:
            catalog = dict(
                db.execute('SELECT key, body FROM objects').fetchall()
            )
            revision = db.execute(
                "SELECT value FROM _catalog_meta WHERE name='revision'"
            ).fetchone()[0]
        return catalog, revision, reader.revision

    async def test_digest_failure_format_failure_and_real_install(self):
        reader = self.target_reader()
        reader.publish({
            'edge/flip': b'flip-old',
            'edge/patch': b'patch-old-xxx',
            'edge/remove': b'rem',
            'edge/same': b'same-body',
        })
        # edge/missing is absent at fence time; edge/local does not exist yet.
        export_id, source_revision, digest, data = self._build_source_file()

        ticket = reader.open_import('edge/', 'edge0')
        self.assertIsInstance(ticket, str)
        self.assertTrue(ticket)
        with self.assertRaises(ReadFull):
            reader.open_import('edge/', 'edge0')

        # Local churn after fencing.
        reader.publish({'edge/flip': b'TEMP'})
        reader.publish({'edge/flip': b'flip-old'})
        reader.publish({'edge/missing': b'tmp'})
        reader.publish({'edge/missing': None})
        reader.publish({'edge/patch': b'patch-old-xxx'})  # same bytes: no-op
        reader.publish({'edge/local': b'local-only'})     # source never lists it

        # Baseline after the legitimate local publishes; the failed intakes
        # below must leave exactly this state behind.
        before_catalog, before_sql_rev, before_rev = self._snapshot_target(reader)

        # 1) Fully readable stream whose last record body is tampered with,
        #    still offered with the real digest.
        last_newline = data.rfind(b'\n', 0, len(data) - 1)
        line = bytearray(data[last_newline + 1:])
        pos = len(line) - 4
        line[pos] = ord('A') if line[pos] != ord('A') else ord('B')
        tampered = data[:last_newline + 1] + bytes(line)
        bad_source = ShortReader(tampered)
        with self.assertRaises(ImportDigestMismatch):
            reader.stage_import(
                ticket, bad_source, export_id, source_revision, digest
            )
        bad_source.close()
        self.assertTrue(bad_source.closed)
        # Target untouched, staging swept.
        catalog, sql_rev, rev = self._snapshot_target(reader)
        self.assertEqual(catalog, before_catalog)
        self.assertEqual((sql_rev, rev), (before_sql_rev, before_rev))
        self.assertEqual(os.listdir(self.staging), [])

        # 2) A small, self-consistent stream carrying one out-of-range key.
        oor_entries = [('edge/a', b'a'), ('edgezzz', b'z')]
        oor_data, oor_digest = catalog_v1_bytes(export_id, source_revision,
                                                oor_entries)
        with self.assertRaises(ImportFormatError):
            reader.stage_import(
                ticket, ShortReader(oor_data),
                export_id, source_revision, oor_digest,
            )
        self.assertEqual(os.listdir(self.staging), [])

        # 3) While the real stream is mid-read, an independent connection takes
        #    the target write lock and still sees the old catalog/revision.
        started = threading.Event()
        gate = threading.Event()
        gated = GatedReader(data, started, gate)
        observer_ready = threading.Event()
        observed = {}

        def observer():
            observer_ready.set()
            # Wait until the stream has entered its first read and is parked.
            started.wait(10)
            conn = sqlite3.connect(
                self.target_path, isolation_level=None, timeout=5
            )
            try:
                conn.execute('BEGIN IMMEDIATE')
                observed['catalog'] = dict(
                    conn.execute('SELECT key, body FROM objects').fetchall()
                )
                observed['revision'] = conn.execute(
                    "SELECT value FROM _catalog_meta WHERE name='revision'"
                ).fetchone()[0]
                conn.execute('ROLLBACK')
            finally:
                conn.close()
                gate.set()

        observer_thread = threading.Thread(target=observer)
        observer_thread.start()
        self.assertTrue(observer_ready.wait(10))
        # stage_import is synchronous on the loop thread; the observer takes
        # the write lock while the stream blocks inside its first read().
        info = reader.stage_import(
            ticket, gated, export_id, source_revision, digest
        )
        observer_thread.join(10)
        self.assertTrue(started.is_set())
        self.assertEqual(info, (export_id, source_revision, 4))
        self.assertEqual(observed['catalog'], before_catalog)
        self.assertEqual(observed['revision'], before_sql_rev)
        gated.close()

        # A verified ticket refuses a second intake and an early install of a
        # bogus ticket; drop/unknown tickets are ValueErrors.
        with self.assertRaises(ValueError):
            reader.stage_import(
                ticket, ShortReader(data),
                export_id, source_revision, digest,
            )
        with self.assertRaises(ValueError):
            reader.install_import('no-such-ticket')
        with self.assertRaises(ValueError):
            reader.drop_import('no-such-ticket')

        revision, decisions = reader.install_import(ticket)
        self.assertEqual(decisions, (
            ('edge/flip', 'kept_local'),
            ('edge/missing', 'kept_local'),
            ('edge/patch', 'installed'),
            ('edge/remove', 'removed'),
            ('edge/same', 'unchanged'),
        ))
        with sqlite3.connect(self.target_path) as db:
            final = dict(db.execute('SELECT key, body FROM objects').fetchall())
        self.assertEqual(final, {
            'edge/flip': b'flip-old',       # restored bytes kept locally
            'edge/patch': b'patch-NEW',
            'edge/same': b'same-body',
            'edge/local': b'local-only',    # not in the decision list
        })
        # edge/missing: touched (inserted then deleted), so local ownership
        # preserves its current, still-absent state despite the source body.
        self.assertNotIn('edge/remove', final)
        self.assertNotIn('edge/missing', final)
        self.assertEqual(revision, reader.revision)
        # Ticket spent and staging released.
        with self.assertRaises(ValueError):
            reader.install_import(ticket)
        self.assertEqual(os.listdir(self.staging), [])
        print('场景1 实际结果: revision=%d decisions=%s 目录键=%s'
              % (revision, [d[1] for d in decisions], sorted(final)))

    async def test_validation_and_ticket_lifecycle(self):
        reader = self.target_reader()
        reader.publish({'edge/a': b'a'})
        for start, stop in (('', 'z'), ('z', 'a'), (1, 'z'), ('a', 1)):
            with self.assertRaises(ValueError):
                reader.open_import(start, stop)
        ticket = reader.open_import('edge/', 'edge0')
        with self.assertRaises(ReadFull):
            reader.open_import('edge/', 'edge0')
        # Dropping releases the slot and the (empty) staging.
        self.assertIsNone(reader.drop_import(ticket))
        with self.assertRaises(ValueError):
            reader.drop_import(ticket)
        ticket = reader.open_import('edge/', 'edge0')
        with self.assertRaises(ValueError):
            reader.install_import(ticket)  # nothing verified yet

        data, digest = catalog_v1_bytes('e', 0, [('edge/a', b'b')])
        for bad in (
            ('', 0, digest), ('e', -1, digest), ('e', 2 ** 63, digest),
            ('e', True, digest), ('e', 0, 'F' * 64),
            ('e', 0, 'g' * 64), ('e', 0, 'x' * 63),
        ):
            with self.assertRaises(ValueError):
                reader.stage_import(ticket, ShortReader(data), *bad)
        reader.stage_import(ticket, ShortReader(data), 'e', 0, digest)
        reader.close()
        # close() released the ticket and emptied staging.
        self.assertEqual(os.listdir(self.staging), [])
        print('场景1 校验实际结果: 票据生命周期与参数校验均按 ValueError/ReadFull 拒绝')

    async def test_overlong_range_key_fails_fence_but_spares_outside_keys(self):
        reader = self.target_reader()
        overlong = 'edge/' + ('é' * 200)  # 405 UTF-8 bytes
        self.assertGreater(len(overlong.encode('utf-8')), 256)
        reader.publish({'z/ok': b'z'})
        with sqlite3.connect(self.target_path) as raw:
            raw.execute(
                'INSERT INTO objects(key, body) VALUES(?, ?)',
                (overlong, b'L'),
            )
        with self.assertRaises(ValueError):
            reader.open_import('edge/', 'edge0')
        # No ticket lingers after the failed fence, and outside keys work.
        reader.publish({'z/ok': b'z2'})
        with sqlite3.connect(self.target_path) as db:
            self.assertEqual(
                db.execute("SELECT body FROM objects WHERE key='z/ok'").fetchone()[0],
                b'z2',
            )
        # A fence that does not cover the overlong key still succeeds.
        ticket = reader.open_import('z/', 'z0')
        self.assertTrue(ticket)
        reader.drop_import(ticket)
        print('场景1 超长键实际结果: 圈定拒绝且不留票据，范围外键照常发布')

    async def test_opens_legacy_database_and_enables_exports(self):
        from batch_read import CatalogBatchReader
        legacy_path = self.dir / 'legacy.sqlite'
        legacy_staging = self.dir / 'legacy-staging'
        legacy_staging.mkdir()
        base = CatalogBatchReader(
            legacy_path, max_keys=4, retained_limit=64
        )
        base.publish({'a/x': b'1', 'b/y': b'2'})
        base.close()
        reader = ImportingCatalogReader(
            legacy_path, max_keys=4, retained_limit=64,
            export_limit=256 * 1024 * 1024, staging_dir=legacy_staging,
        )
        with sqlite3.connect(legacy_path) as db:
            tables = {
                row[0]
                for row in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
        self.assertTrue(
            {'_exports', '_export_items', '_export_blobs',
             '_incarnations'} <= tables
        )
        # The retained export path keeps working on the upgraded legacy DB.
        export_id, _ = reader.begin_export('a/', 'b/')
        dump = self.dir / 'legacy.dump'
        digest = reader.write_export(export_id, dump)
        reader.confirm_export(export_id, digest)
        rows = [json.loads(line) for line in dump.read_text().splitlines()]
        self.assertEqual(rows[0][0], 'catalog-v1')
        reader.close()
        print('场景1 旧格式库实际结果: 透明启用导出登记，begin/write/confirm 正常')

    async def test_wire_format_limits_and_io_propagation(self):
        reader = self.target_reader()
        reader.publish({'edge/a': b'a'})
        ticket = reader.open_import('edge/', 'edge0')

        class FailingSource:
            def read(self, n):
                raise OSError('source exploded')

        # Native I/O errors propagate unchanged and sweep the attempt.
        with self.assertRaises(OSError):
            reader.stage_import(ticket, FailingSource(), 'e', 1, '0' * 64)
        self.assertEqual(os.listdir(self.staging), [])

        def stream(entries, export_id='e', revision=1):
            data, digest = catalog_v1_bytes(export_id, revision, entries)
            return ShortReader(data), digest

        # More than 4,096 records is a format error.
        overflow = [('edge/k%04d' % i, b'x') for i in range(4097)]
        source, digest = stream(overflow)
        with self.assertRaises(ImportFormatError):
            reader.stage_import(ticket, source, 'e', 1, digest)
        self.assertEqual(os.listdir(self.staging), [])

        # A body over 64 KiB is rejected.
        source, digest = stream([('edge/big', b'x' * 65537)])
        with self.assertRaises(ImportFormatError):
            reader.stage_import(ticket, source, 'e', 1, digest)

        # Keys must be strictly ascending.
        source, digest = stream([('edge/z', b'1'), ('edge/a', b'2')])
        with self.assertRaises(ImportFormatError):
            reader.stage_import(ticket, source, 'e', 1, digest)

        # The header revision must be a JSON integer, not a float.
        class RawSource:
            def __init__(self, payload):
                self._payload = payload
                self._pos = 0

            def read(self, n):
                out = self._payload[self._pos:self._pos + n]
                self._pos += len(out)
                return out

        with self.assertRaises(ImportFormatError):
            reader.stage_import(
                ticket,
                RawSource(json.dumps(['catalog-v1', 'e', 1.0]).encode()
                          + b'\n'),
                'e', 1, '0' * 64,
            )

        # Exactly 4,096 records is accepted.
        reader.drop_import(ticket)
        ticket = reader.open_import('edge/', 'edge0')
        full = [('edge/k%04d' % i, b'x') for i in range(4096)]
        source, digest = stream(full)
        self.assertEqual(
            reader.stage_import(ticket, source, 'e', 1, digest),
            ('e', 1, 4096),
        )
        print('场景1 线格式实际结果: 4097 条/超长正文/乱序/浮点头部均拒绝，4096 条可装入')


class ScenarioTwoTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.dir = Path(self._tmp.name)
        self.target_path = self.dir / 'target.sqlite'
        self.staging = self.dir / 'staging'
        self.staging.mkdir()

    def reader(self, **kwargs):
        kwargs.setdefault('max_keys', 1)
        kwargs.setdefault('retained_limit', 5)
        kwargs.setdefault('export_limit', 256 * 1024 * 1024)
        r = ImportingCatalogReader(
            self.target_path, staging_dir=self.staging, **kwargs
        )
        self.addCleanup(r.close)
        return r

    async def test_retention_trigger_and_retry_with_old_export(self):
        reader = self.reader()
        reader.publish({
            'edge/flip': b'flip-old',     # rewritten/restored after fencing
            'edge/patch': b'OLD4',        # 4 bytes
            'edge/remove': b'REM',        # 3 bytes
            'edge/same': b'same-body',
            'grp/a': b'g1',               # two more keys demanded by the
            'grp/b': b'g2',               # old read group (outside range)
        })

        # A normal, unconfirmed export registered BEFORE fencing must keep
        # delivering its originally registered bodies after the install.
        old_export, _ = reader.begin_export('edge/', 'edge0')
        pre_dump = self.dir / 'pre.dump'
        reader.write_export(old_export, pre_dump)

        ticket = reader.open_import('edge/', 'edge0')
        # Old group pins remove (3) and patch (4); grp keys stay current.
        old_group = reader.submit(['edge/remove', 'edge/patch', 'grp/a', 'grp/b'])
        bound_revision = reader.revision

        # Local ownership evidence.
        reader.publish({'edge/flip': b'TEMP'})
        reader.publish({'edge/flip': b'flip-old'})
        reader.publish({'edge/missing': b'tmp'})
        reader.publish({'edge/missing': None})
        reader.publish({'edge/local': b'local-only'})

        entries = [
            ('edge/flip', b'flip-new'),
            ('edge/missing', b'missing-new'),
            ('edge/patch', b'NEW4'),
            ('edge/same', b'same-body'),
        ]
        data, digest = catalog_v1_bytes('source-1', 9, entries)
        self.assertEqual(
            reader.stage_import(
                ticket, ShortReader(data), 'source-1', 9, digest
            ),
            ('source-1', 9, 4),
        )

        # First install: ending remove (3) + patch (4) needs 7 bytes > 5.
        with self.assertRaises(RetentionFull) as caught:
            reader.install_import(ticket)
        self.assertEqual((caught.exception.required_bytes,
                          caught.exception.limit), (7, 5))
        with sqlite3.connect(self.target_path) as db:
            intact = dict(db.execute('SELECT key, body FROM objects').fetchall())
            rev_after_refuse = db.execute(
                "SELECT value FROM _catalog_meta WHERE name='revision'"
            ).fetchone()[0]
        self.assertEqual(intact['edge/remove'], b'REM')
        self.assertEqual(intact['edge/patch'], b'OLD4')

        # Dispatch so the old group obtains edge/remove; only patch (4 bytes)
        # remains pinned, which fits the 5-byte budget.
        self.assertEqual(reader.dispatch(), (bound_revision, ('edge/remove',)))

        # Real trigger failing on the second actually changed key (the
        # edge/remove deletion, after the edge/patch install).
        trigger_conn = sqlite3.connect(self.target_path)
        try:
            trigger_conn.execute(
                "CREATE TRIGGER fail_second_change BEFORE DELETE ON objects "
                "WHEN OLD.key = 'edge/remove' "
                "BEGIN SELECT RAISE(ABORT, 'injected install failure'); END"
            )
            trigger_conn.commit()
            with self.assertRaises(sqlite3.DatabaseError):
                reader.install_import(ticket)
        finally:
            trigger_conn.execute('DROP TRIGGER IF EXISTS fail_second_change')
            trigger_conn.commit()
            trigger_conn.close()

        # Whole old catalog and revision remain visible; group progress kept.
        with sqlite3.connect(self.target_path) as db:
            still = dict(db.execute('SELECT key, body FROM objects').fetchall())
            rev_after_trigger = db.execute(
                "SELECT value FROM _catalog_meta WHERE name='revision'"
            ).fetchone()[0]
        self.assertEqual(still, intact)
        self.assertEqual(rev_after_trigger, rev_after_refuse)
        group_state = next(
            g for g in reader._groups if g.future is old_group
        )
        self.assertEqual(group_state.claimed, {'edge/remove'})
        # The verified ticket survived both failures.
        self.assertEqual(os.listdir(self.staging) != [], True)

        revision, decisions = reader.install_import(ticket)
        self.assertEqual(decisions, (
            ('edge/flip', 'kept_local'),
            ('edge/missing', 'kept_local'),
            ('edge/patch', 'installed'),
            ('edge/remove', 'removed'),
            ('edge/same', 'unchanged'),
        ))
        with sqlite3.connect(self.target_path) as db:
            final = dict(db.execute('SELECT key, body FROM objects').fetchall())
        self.assertEqual(final['edge/flip'], b'flip-old')
        self.assertEqual(final['edge/patch'], b'NEW4')
        self.assertEqual(final['edge/same'], b'same-body')
        self.assertNotIn('edge/remove', final)
        # edge/missing was inserted then deleted after fencing: local
        # ownership keeps it absent.
        self.assertNotIn('edge/missing', final)
        self.assertEqual(final['edge/local'], b'local-only')
        self.assertEqual(revision, rev_after_refuse + 1)

        # The old group still receives its pinned original patch body.
        self.assertEqual(reader.dispatch(), (bound_revision, ('edge/patch',)))
        self.assertEqual(reader.dispatch(), (bound_revision, ('grp/a',)))
        self.assertEqual(reader.dispatch(), (bound_revision, ('grp/b',)))
        self.assertIsNone(reader.dispatch())
        self.assertEqual(
            await old_group,
            (b'REM', b'OLD4', b'g1', b'g2'),
        )

        # New groups and independent connections only see the new catalog.
        fresh = reader.submit(['edge/remove', 'edge/patch'])
        self.assertEqual(reader.dispatch(), (revision, ('edge/remove',)))
        self.assertEqual(reader.dispatch(), (revision, ('edge/patch',)))
        self.assertEqual(await fresh, (None, b'NEW4'))

        # The pre-fence export still streams its original registered bodies.
        post_dump = self.dir / 'post.dump'
        reader.write_export(old_export, post_dump)
        rows = [
            json.loads(line)
            for line in post_dump.read_text().splitlines()
        ]
        old_bodies = {
            key: base64.b64decode(blob) for key, blob in rows[1:]
        }
        self.assertEqual(old_bodies['edge/remove'], b'REM')
        self.assertEqual(old_bodies['edge/patch'], b'OLD4')
        self.assertEqual(os.listdir(self.staging), [])
        print('场景2 实际结果: 首次拒绝 7>5，触发器回滚后同票据重试成功，'
              'decisions=%s' % ([d[1] for d in decisions],))


if __name__ == '__main__':
    unittest.main(verbosity=2)
