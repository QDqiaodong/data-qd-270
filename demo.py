"""Runnable walkthrough: coordinated reads survive publishes and lock contention."""

import asyncio
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

from batch_read import CatalogBatchReader, RetentionFull


async def main():
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / 'catalog.sqlite'
        # 5-byte retention budget; an old 6-byte body does not fit.
        reader = CatalogBatchReader(path, max_keys=2, retained_limit=5)
        reader.publish({'root': b'root-v1', 'shared': b'old-6b'})

        old_group = reader.submit(['root', 'shared'])
        print('Batch:', reader.dispatch())
        print('Old group:', await old_group)

        stuck = reader.submit(['shared'])
        try:
            reader.publish({'shared': b'new-6b'})
        except RetentionFull as error:
            print('Retention refused:', error.required_bytes, 'of', error.limit)

        blocker = sqlite3.connect(path, isolation_level=None)
        blocker.execute('BEGIN IMMEDIATE')
        try:
            reader.publish({'root': b'root-v2'})
        except sqlite3.OperationalError:
            print('Write lock held; retrying after release')
        finally:
            blocker.execute('ROLLBACK')
            blocker.close()
        print('Published revision:', reader.publish({'root': b'root-v2'}))

        # Finish the old revision, then the once-refused publish fits.
        print('Batch:', reader.dispatch())
        print('Old-view result:', await stuck)
        print('Retried revision:', reader.publish({'shared': b'new-6b'}))

        fresh_group = reader.submit(['shared'])
        print('Batch:', reader.dispatch())
        print('New-view result:', await fresh_group)
        print('Retained bytes:', reader.retained_bytes)
        reader.close()


if __name__ == '__main__':
    asyncio.run(main())
