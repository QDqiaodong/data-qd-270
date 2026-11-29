import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from batch_read import BatchReader, SQLiteCatalog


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
