"""Acceptance scenarios 1 and 2 for ExportingCatalogReader."""

import asyncio
import base64
import hashlib
import json
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from batch_read import (
    ExportDigestMismatch,
    ExportFull,
    ExportingCatalogReader,
    ReadFull,
    RetentionFull,
)


def read_export_file(path):
    rows = []
    with open(path, 'rb') as stream:
        for line in stream:
            rows.append(json.loads(line.decode('ascii')))
    header, entries = rows[0], rows[1:]
    return header, [(key, base64.b64decode(blob)) for key, blob in entries]


class ScenarioOneTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.path = self.dir / 'catalog.sqlite'

    def reader(self, **kwargs):
        kwargs.setdefault('max_keys', 4)
        kwargs.setdefault('retained_limit', 64)
        kwargs.setdefault('export_limit', 256 * 1024 * 1024)
        r = ExportingCatalogReader(self.path, **kwargs)
        self.addCleanup(r.close)
        return r

    async def test_full_scenario(self):
        reader = self.reader(export_limit=9)
        reader.publish({
            'west/a': b'aaa',
            'west/b': b'bbbb',
            'west/z': b'zz',
            'east/a': b'ee',
        })
        self.assertEqual(reader.revision, 1)

        # Whole west/ range: 3 + 4 + 2 = 9 bytes charged.
        west_id, west_rev = reader.begin_export('west/', 'wet')
        self.assertEqual((west_id, west_rev), ('export-1', 1))
        self.assertEqual(reader.export_bytes, 9)

        # Narrow range covering only west/b reuses the same incarnation blob,
        # so no additional bytes are charged.
        narrow_id, narrow_rev = reader.begin_export('west/b', 'west/c')
        self.assertEqual(narrow_rev, 1)
        self.assertEqual(reader.export_bytes, 9)

        # east/a (2 bytes) cannot fit: 9 already used, needs 11.
        with self.assertRaises(ExportFull) as caught:
            reader.begin_export('east/a', 'east/b')
        self.assertEqual((caught.exception.required_bytes, caught.exception.limit), (11, 9))

        # Rewrite west/b, restore identical bytes, add west/c.  The restored
        # body is a NEW incarnation and must not join the open export.
        reader.publish({'west/b': b'TEMP'})
        reader.publish({'west/b': b'bbbb', 'west/c': b'cccc'})
        self.assertEqual(reader.revision, 3)
        reader.close()

        # Reopen: registrations and evidence survive, groups start empty.
        reader = self.reader(export_limit=9)
        self.assertEqual(reader.revision, 3)
        self.assertEqual(reader.export_bytes, 9)

        # An independent connection can truncate the WAL to zero frames while
        # registrations sit idle (no dangling read transaction).
        observer = sqlite3.connect(self.path)
        try:
            mode = observer.execute('PRAGMA journal_mode').fetchone()[0]
            self.assertEqual(mode.lower(), 'wal')
            result = observer.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
            self.assertEqual(result[0], 0)
            wal = Path(str(self.path) + '-wal')
            self.assertTrue(not wal.exists() or wal.stat().st_size == 0)
        finally:
            observer.close()

        # Retirement before confirmation: every key is unconfirmed, no write.
        rev, decisions = reader.retire_exported(
            west_id, ['west/a', 'west/b', 'west/z']
        )
        self.assertEqual(rev, 3)
        self.assertEqual(decisions, [
            ('west/a', 'unconfirmed'),
            ('west/b', 'unconfirmed'),
            ('west/z', 'unconfirmed'),
        ])
        with sqlite3.connect(self.path) as db:
            self.assertEqual(
                dict(db.execute('SELECT key, body FROM objects ORDER BY key')),
                {
                    'east/a': b'ee',
                    'west/a': b'aaa',
                    'west/b': b'bbbb',
                    'west/c': b'cccc',
                    'west/z': b'zz',
                },
            )

        # Deliver the whole-west export; the takeover side sees the original
        # three keys and bodies only, even though west/b was rewritten meanwhile.
        dest = self.dir / 'west.dump'
        digest = reader.write_export(west_id, dest)
        header, entries = read_export_file(dest)
        self.assertEqual(header, ['catalog-v1', west_id, 1])
        self.assertEqual(entries, [
            ('west/a', b'aaa'),
            ('west/b', b'bbbb'),
            ('west/z', b'zz'),
        ])
        actual = hashlib.sha256(dest.read_bytes()).hexdigest()
        self.assertEqual(digest, actual)

        # A wrong digest cannot unlock retirement.
        with self.assertRaises(ExportDigestMismatch):
            reader.confirm_export(west_id, '0' * 64)
        rev, decisions = reader.retire_exported(west_id, ['west/a'])
        self.assertEqual(decisions, [('west/a', 'unconfirmed')])

        # Confirm with the real digest; only the narrow registration's
        # west/b body (4 bytes) stays charged.
        self.assertIsNone(reader.confirm_export(west_id, digest))
        self.assertIsNone(reader.confirm_export(west_id, digest))  # idempotent
        self.assertEqual(reader.export_bytes, 4)

        # A confirmed registration refuses further writes.
        with self.assertRaises(ValueError):
            reader.write_export(west_id, self.dir / 'again.dump')

        # east/a now fits: 4 charged + 2 = 6 <= 9.
        east_id, _ = reader.begin_export('east/a', 'east/b')
        self.assertEqual(reader.export_bytes, 6)

        # The narrow registration still delivers the OLD west/b body even
        # though that incarnation is no longer the current one.
        narrow_dest = self.dir / 'narrow.dump'
        narrow_digest = reader.write_export(narrow_id, narrow_dest)
        _header, narrow_entries = read_export_file(narrow_dest)
        self.assertEqual(narrow_entries, [('west/b', b'bbbb')])
        self.assertEqual(
            narrow_digest,
            hashlib.sha256(narrow_dest.read_bytes()).hexdigest(),
        )

        # Retirement decisions on the confirmed export.
        rev, decisions = reader.retire_exported(west_id, [
            'west/a', 'west/b', 'west/z', 'west/c', 'east/a',
        ])
        self.assertEqual(rev, 4)
        self.assertEqual(decisions, [
            ('west/a', 'retired'),
            ('west/b', 'changed'),
            ('west/z', 'retired'),
            ('west/c', 'not_covered'),
            ('east/a', 'not_covered'),
        ])
        with sqlite3.connect(self.path) as db:
            keys = {key for (key,) in db.execute('SELECT key FROM objects')}
        self.assertEqual(keys, {'west/b', 'west/c', 'east/a'})

        # drop removes a registration and its eligibility.
        reader.drop_export(east_id)
        with self.assertRaises(ValueError):
            reader.drop_export(east_id)
        with self.assertRaises(ValueError):
            reader.retire_exported(east_id, ['east/a'])

    async def test_validation_and_limits(self):
        reader = self.reader(export_limit=0)
        reader.publish({'k': b'x'})

        with self.assertRaises(ValueError):
            reader.begin_export('b', 'a')
        with self.assertRaises(ValueError):
            reader.begin_export('', 'z')
        with self.assertRaises(ValueError):
            reader.begin_export(1, 'z')
        with self.assertRaises(ValueError):
            ExportingCatalogReader(
                self.path, max_keys=True, retained_limit=0, export_limit=0
            )
        with self.assertRaises(ValueError):
            ExportingCatalogReader(
                self.path, max_keys=1, retained_limit=0, export_limit=True
            )

        # The export_limit recorded at first enablement is fixed.
        reader.close()
        with self.assertRaises(ValueError):
            self.reader(export_limit=1)

        reader = self.reader(export_limit=0)
        # Empty range is deliverable as a header-only file.
        empty_id, rev = reader.begin_export('mmm', 'nnn')
        dest = self.dir / 'empty.dump'
        digest = reader.write_export(empty_id, dest)
        header, entries = read_export_file(dest)
        self.assertEqual(entries, [])
        self.assertEqual(header, ['catalog-v1', empty_id, rev])
        with self.assertRaises(ExportDigestMismatch):
            reader.confirm_export(empty_id, 'f' * 64)
        reader.confirm_export(empty_id, digest)

        # 16 registration cap, including confirmed-but-not-released ones.
        cap_path = self.dir / 'cap.sqlite'
        reader2 = ExportingCatalogReader(
            cap_path, max_keys=1, retained_limit=0,
            export_limit=256 * 1024 * 1024,
        )
        self.addCleanup(reader2.close)
        reader2.publish({'cap': b'c'})
        ids = []
        for _index in range(16):
            export_id, _ = reader2.begin_export('cap', 'caq')
            ids.append(export_id)
        with self.assertRaises(ReadFull):
            reader2.begin_export('cap', 'caq')
        # A failed registration leaves nothing behind: the reader and the
        # earlier registration still behave normally.
        self.assertEqual(
            reader2.retire_exported(ids[0], ['k'])[1],
            [('k', 'unconfirmed')],
        )


class ScenarioTwoTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.path = self.dir / 'catalog.sqlite'

    def reader(self, **kwargs):
        kwargs.setdefault('max_keys', 1)
        kwargs.setdefault('retained_limit', 4)
        kwargs.setdefault('export_limit', 256 * 1024 * 1024)
        r = ExportingCatalogReader(self.path, **kwargs)
        self.addCleanup(r.close)
        return r

    async def test_retention_failure_injection_and_retry(self):
        reader = self.reader()
        # The west/ export is registered while only a, b, z exist.
        reader.publish({
            'west/a': b'aaa',       # 3 bytes
            'west/b': b'bbbb',
            'west/z': b'zz',        # 2 bytes
            'east/a': b'ee',
        })
        export_id, rev0 = reader.begin_export('west/', 'wet')
        # After registration: west/b changes and is restored (new
        # incarnation, identical bytes), and west/c appears (not covered).
        reader.publish({'west/b': b'TEMP'})
        reader.publish({'west/b': b'bbbb', 'west/c': b'cccc'})
        digest = reader.write_export(export_id, self.dir / 'w.dump')
        reader.confirm_export(export_id, digest)

        # Reopen the database as the acceptance flow describes.
        reader.close()
        reader = self.reader(max_keys=1, retained_limit=4)

        # An old read group pins the original west/a and west/z bodies.
        old_group = reader.submit(['west/a', 'west/z'])
        group_state = next(
            group for group in reader._groups if group.future is old_group
        )

        requested = ['west/a', 'west/b', 'west/c', 'west/z', 'east/a']
        # Retiring both eligible keys would retain 3 + 2 = 5 bytes for the
        # waiting old group, over retained_limit=4: whole catalog preserved.
        with self.assertRaises(RetentionFull) as caught:
            reader.retire_exported(export_id, requested)
        self.assertEqual((caught.exception.required_bytes, caught.exception.limit), (5, 4))
        with sqlite3.connect(self.path) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM objects WHERE key IN ('west/a','west/z')").fetchone()[0],
                2,
            )
        self.assertEqual(reader.revision, rev0 + 2)

        # One dispatch lets the old group claim west/a.
        self.assertEqual(reader.dispatch(), (reader.revision, ('west/a',)))

        # Now the retention check passes (only west/z's 2 bytes remain
        # retained), but the second staged deletion fails inside the same
        # transaction: nothing commits.  A real SQLite trigger injects the
        # failure, so no test-only hook lives in the production code.  The
        # trigger is a persistent (cross-connection) object that we drop in
        # finally so it cannot affect the retry.
        trigger_conn = sqlite3.connect(self.path)
        try:
            trigger_conn.execute(
                'CREATE TRIGGER fail_second_retire '
                'BEFORE DELETE ON objects WHEN OLD.key = \'west/z\' '
                'BEGIN SELECT RAISE(ABORT, "injected retirement failure"); END'
            )
            trigger_conn.commit()
            with self.assertRaises(sqlite3.DatabaseError):
                reader.retire_exported(export_id, requested)
        finally:
            trigger_conn.execute('DROP TRIGGER IF EXISTS fail_second_retire')
            trigger_conn.commit()
            trigger_conn.close()
        with sqlite3.connect(self.path) as db:
            surviving = dict(db.execute('SELECT key, body FROM objects').fetchall())
        self.assertEqual(surviving['west/a'], b'aaa')
        self.assertEqual(surviving['west/z'], b'zz')
        # The old group keeps its progress and its original view.
        self.assertEqual(group_state.claimed, {'west/a'})

        # Remove the fault and retry the identical request.
        rev, decisions = reader.retire_exported(export_id, requested)
        self.assertEqual(decisions, [
            ('west/a', 'retired'),
            ('west/b', 'changed'),
            ('west/c', 'not_covered'),
            ('west/z', 'retired'),
            ('east/a', 'not_covered'),
        ])
        with sqlite3.connect(self.path) as db:
            keys = {key for (key,) in db.execute('SELECT key FROM objects')}
        self.assertEqual(keys, {'west/b', 'west/c', 'east/a'})

        # The old group still receives the original west/z from its view.
        self.assertEqual(reader.dispatch(), (group_state.revision, ('west/z',)))
        self.assertEqual(await old_group, (b'aaa', b'zz'))

        # New groups and independent connections only see the pruned catalog.
        fresh = reader.submit(['west/a', 'west/z', 'west/b'])
        # With max_keys=1 each missing key still costs one dispatch and
        # resolves to None; only west/b survives and yields its current body.
        self.assertEqual(reader.dispatch(), (rev, ('west/a',)))
        self.assertEqual(reader.dispatch(), (rev, ('west/z',)))
        self.assertEqual(reader.dispatch(), (rev, ('west/b',)))
        self.assertIsNone(reader.dispatch())
        result = await fresh
        self.assertEqual(result, (None, None, b'bbbb'))
        with sqlite3.connect(self.path) as db:
            self.assertIsNone(
                db.execute("SELECT body FROM objects WHERE key='west/z'").fetchone()
            )
            self.assertEqual(
                db.execute("SELECT body FROM objects WHERE key='west/a'").fetchone(),
                None,
            )


if __name__ == '__main__':
    unittest.main(verbosity=2)
