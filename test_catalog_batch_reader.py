import asyncio
import sqlite3
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from batch_read import (
    BatchReader,
    CatalogBatchReader,
    ReadFull,
    RetentionFull,
    SQLiteCatalog,
)


class ReaderTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / 'objects.sqlite'
        self.catalog = SQLiteCatalog(self.path)
        self.catalog.put('a', b'alpha')
        self.catalog.put('z', b'zeta')
        self.reader = BatchReader(self.catalog.fetch, max_keys=2)

    async def test_duplicate_fanout_and_limit_with_real_lookup(self):
        skipped = self.reader.submit('cancelled')
        skipped.cancel()
        first = self.reader.submit('a')
        duplicate = self.reader.submit('a')
        absent = self.reader.submit('absent')
        deferred = self.reader.submit('z')
        cancelled_duplicate = self.reader.submit('a')
        cancelled_duplicate.cancel()
        self.assertEqual(self.reader.dispatch(), ('a', 'absent'))
        self.assertEqual((await first, await duplicate, await absent), (b'alpha', b'alpha', None))
        self.assertFalse(deferred.done())
        self.assertEqual(self.reader.dispatch(), ('z',))
        self.assertEqual(await deferred, b'zeta')
        self.catalog.put('a', b'revised')
        again = self.reader.submit('a')
        self.reader.dispatch()
        self.assertEqual(await again, b'revised')

    async def test_backend_failure_never_becomes_a_key_miss(self):
        moved = self.path.with_suffix('.old')
        self.path.rename(moved)
        self.reader = BatchReader(self.catalog.fetch, max_keys=1)
        first, duplicate, deferred = (self.reader.submit(key) for key in ('a', 'a', 'z'))
        self.assertEqual(self.reader.dispatch(), ('a',))
        for ticket in (first, duplicate):
            with self.assertRaises(sqlite3.OperationalError):
                await ticket
        self.assertFalse(deferred.done())
        moved.replace(self.path)
        self.reader.dispatch()
        self.assertEqual(await deferred, b'zeta')


class CatalogBatchReaderTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / 'catalog.sqlite'
        self.catalog = SQLiteCatalog(self.path)
        self.catalog.put('root', b'R0000')
        self.catalog.put('fixed', b'FFFFF')
        self.catalog.put('shared', b'SOLD00')
        self.catalog.put('tail', b'TTTTT')
        self.catalog.put('spare', b'SPAR')
        self.catalog.put('independent', b'INDEP')

    def make_reader(self, **kwargs):
        reader = CatalogBatchReader(
            self.path, max_keys=kwargs.pop('max_keys', 2), retained_limit=kwargs.pop('retained_limit', 6)
        )
        self.addCleanup(reader.close)
        return reader

    async def test_acceptance_scenario(self):
        reader = self.make_reader()
        old_a = reader.submit(['root', 'fixed', 'shared', 'tail'])
        old_b = reader.submit(['shared', 'missing', 'spare'])
        old_c = reader.submit(['shared', 'missing'])
        self.assertEqual(reader.dispatch(), (0, ('root', 'fixed')))

        reader.publish({'shared': b'SNEW00', 'missing': b'M00000', 'independent': b'INDEV'})
        new_group = reader.submit(['shared', 'missing', 'spare'])
        old_c.cancel()

        with self.assertRaises(RetentionFull) as caught:
            reader.publish({'spare': b'SPAR2', 'independent': b'INDEV2'})
        self.assertEqual((caught.exception.required_bytes, caught.exception.limit), (10, 6))
        self.assertEqual(reader.revision, 1)
        with sqlite3.connect(self.path) as db:
            rows = dict(db.execute("SELECT key, body FROM objects WHERE key IN ('spare','independent')"))
        self.assertEqual(rows, {'spare': b'SPAR', 'independent': b'INDEV'})

        self.assertEqual(reader.publish({'independent': b'INDEV2'}), 2)
        with sqlite3.connect(self.path) as observer:
            self.assertEqual(observer.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()[0], 0)

        self.assertEqual(reader.dispatch(), (0, ('shared', 'tail')))
        self.assertEqual(reader.retained_bytes, 0)
        self.assertEqual(reader.publish({'spare': b'SPAR2', 'independent': b'INDEV3'}), 3)
        self.assertEqual(reader.retained_bytes, 4)

        self.assertEqual(reader.dispatch(), (0, ('missing', 'spare')))
        self.assertEqual(reader.retained_bytes, 4)
        self.assertEqual(reader.dispatch(), (1, ('shared', 'missing')))
        self.assertEqual(reader.dispatch(), (1, ('spare',)))
        self.assertIsNone(reader.dispatch())
        self.assertEqual(reader.retained_bytes, 0)

        self.assertEqual(
            await old_a, (b'R0000', b'FFFFF', b'SOLD00', b'TTTTT')
        )
        self.assertEqual(await old_b, (b'SOLD00', None, b'SPAR'))
        self.assertEqual(await new_group, (b'SNEW00', b'M00000', b'SPAR'))

    async def test_write_lock_budget_and_retry(self):
        reader = self.make_reader(retained_limit=64)
        group = reader.submit(['root', 'independent'])
        self.assertEqual(reader.dispatch(), (0, ('root', 'independent')))

        blocker = sqlite3.connect(self.path, isolation_level=None)
        try:
            blocker.execute('BEGIN IMMEDIATE')
            blocker.execute("UPDATE objects SET body = 'gone' WHERE key = 'root'")
            started = time.monotonic()
            with self.assertRaises(sqlite3.OperationalError):
                reader.publish({'root': b'NEW11'})
            elapsed = time.monotonic() - started
            self.assertLess(elapsed, 1.0)
            self.assertEqual(reader.revision, 0)
            self.assertEqual(reader.retained_bytes, 0)
            self.assertEqual(await group, (b'R0000', b'INDEP'))
        finally:
            blocker.execute('ROLLBACK')
            blocker.close()

        self.assertEqual(reader.publish({'root': b'NEW11'}), 1)
        self.assertEqual(reader.retained_bytes, 0)
        with sqlite3.connect(self.path) as observer:
            self.assertEqual(observer.execute("SELECT body FROM objects WHERE key='root'").fetchone()[0], b'NEW11')
        reopened = CatalogBatchReader(self.path, max_keys=1, retained_limit=64)
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.revision, 1)
        self.assertEqual(reopened.retained_bytes, 0)
        fresh = reopened.submit(['root'])
        self.assertEqual(reopened.dispatch(), (1, ('root',)))
        self.assertEqual(await fresh, (b'NEW11',))

    async def test_two_incarnations_and_cancel_release(self):
        catalog = SQLiteCatalog(self.path)
        catalog.put('k', b'AAAA')
        reader = self.make_reader(max_keys=1, retained_limit=64)
        reader.publish({'k': b'BBBB'})
        second = reader.submit(['k'])
        reader.publish({'k': b'CCCC'})
        self.assertEqual(reader.retained_bytes, 4)
        self.assertEqual(reader.publish({'k': b'DDDD'}), 3)
        self.assertEqual(reader.retained_bytes, 4)
        second.cancel()
        self.assertEqual(reader.retained_bytes, 0)

    async def test_two_history_copies_of_one_key_each_charged(self):
        catalog = SQLiteCatalog(self.path)
        catalog.put('k', b'AAAA')
        reader = self.make_reader(max_keys=1, retained_limit=16)
        first = reader.submit(['k'])
        reader.publish({'k': b'BBBB'})
        reader.publish({'k': b'AAAA'})
        restored = reader.submit(['k'])
        self.assertEqual(reader.retained_bytes, 4)
        reader.publish({'k': b'CCCC'})
        self.assertEqual(reader.retained_bytes, 8)
        first.cancel()
        self.assertEqual(reader.retained_bytes, 4)
        self.assertEqual(reader.dispatch(), (2, ('k',)))
        self.assertEqual(await restored, (b'AAAA',))
        self.assertEqual(reader.retained_bytes, 0)

    async def test_cancelled_group_frees_group_and_retention_slot(self):
        reader = self.make_reader(max_keys=1, retained_limit=4)
        self.catalog.put('a', b'AAAA')
        self.catalog.put('b', b'BBBB')
        reader = self.make_reader(max_keys=2, retained_limit=4)
        first = reader.submit(['a'])
        second = reader.submit(['b'])
        both = reader.submit(['a', 'b'])
        with self.assertRaises(RetentionFull) as caught:
            reader.publish({'a': b'A2', 'b': b'B2'})
        self.assertEqual(caught.exception.required_bytes, 8)
        both.cancel()
        with self.assertRaises(RetentionFull):
            reader.publish({'a': b'A2', 'b': b'B2'})
        first.cancel()
        self.assertEqual(reader.publish({'a': b'2A', 'b': b'2B'}), 1)
        self.assertEqual(reader.retained_bytes, 4)
        second.cancel()
        self.assertEqual(reader.retained_bytes, 0)

    async def test_group_limit_and_validation(self):
        reader = self.make_reader(max_keys=2, retained_limit=0)
        groups = [reader.submit(['root']) for _ in range(64)]
        with self.assertRaises(ReadFull):
            reader.submit(['root'])
        groups[10].cancel()
        self.assertEqual(len(groups), 64)
        groups[10] = reader.submit(['root'])

        for overrides in ({'max_keys': 0}, {'max_keys': 33}, {'max_keys': True},
                          {'retained_limit': -1}, {'retained_limit': True},
                          {'retained_limit': 8 * 1024 * 1024 + 1}):
            with self.assertRaises(ValueError):
                CatalogBatchReader(
                    self.path,
                    max_keys=overrides.get('max_keys', 2),
                    retained_limit=overrides.get('retained_limit', 0),
                )
        for keys in ([], [''], [1], ['a', 'a'], ['a'] * 33, 'a', ['a', '']):
            with self.assertRaises(ValueError):
                reader.submit(keys)
        overflow = {'k%d' % index: b'x' for index in range(129)}
        for changes in ({}, {'': b'x'}, {'k': 'text'}, {'k': b'x' * 65537}, overflow):
            with self.assertRaises(ValueError):
                reader.publish(changes)

    async def test_identical_publish_is_a_noop(self):
        reader = self.make_reader(max_keys=1, retained_limit=0)
        self.assertEqual(reader.publish({'root': b'R0000', 'missing': None}), 1)
        self.assertEqual(reader.retained_bytes, 0)
        group = reader.submit(['root'])
        self.assertEqual(reader.dispatch(), (1, ('root',)))
        self.assertEqual(await group, (b'R0000',))

    async def test_backend_failure_isolated_to_batch(self):
        reader = self.make_reader(max_keys=1, retained_limit=0)
        old = reader.submit(['root', 'fixed'])
        other = reader.submit(['spare'])
        self.assertEqual(reader.dispatch(), (0, ('root',)))
        moved = self.path.with_suffix('.old')
        self.path.rename(moved)
        self.assertEqual(reader.dispatch(), (0, ('fixed',)))
        with self.assertRaises(sqlite3.OperationalError):
            await old
        self.assertFalse(other.done())
        moved.replace(self.path)
        self.assertEqual(reader.dispatch(), (0, ('spare',)))
        self.assertEqual(await other, (b'SPAR',))

    async def test_close_cancels_and_reopen_starts_clean(self):
        reader = self.make_reader(max_keys=1, retained_limit=0)
        group = reader.submit(['root'])
        reader.close()
        with self.assertRaises(asyncio.CancelledError):
            await group
        with self.assertRaises(RuntimeError):
            reader.submit(['root'])
        self.addCleanup(reader.close)

        reopened = self.make_reader(max_keys=1, retained_limit=0)
        new_group = reopened.submit(['root'])
        self.assertEqual(reopened.dispatch(), (0, ('root',)))
        self.assertEqual(await new_group, (b'R0000',))
        reopened.close()
        with self.assertRaises(RuntimeError):
            reopened.dispatch()


if __name__ == '__main__':
    unittest.main()
