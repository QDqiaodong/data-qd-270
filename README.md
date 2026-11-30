# Batched catalog reads

In one asyncio loop, callers `submit(key)` and receive distinct futures. The loop owner calls `dispatch()` to look up at most the configured number of distinct live keys through a synchronous backend and resolve each participating future independently. Cancellation drops that caller without cancelling a duplicate's lookup. Backend omissions return `None`, and backend errors fail only futures selected for that batch. Pending keys keep first-submission order. No result is retained across dispatches.

`SQLiteCatalog` provides a real local keyed backend via one SELECT per dispatch. Set the configured key ceiling within the backend's bind limit. Dispatch executes the synchronous fetch on the loop thread, intended for bounded local reads. The demo uses synthetic catalog entries and a temporary database.

Python 3.9+ using the standard library. Run locally with:

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -m unittest -v
.venv/bin/python demo.py
```

```text
Batch: (1, ('root', 'shared'))
Old group: (b'root-v1', b'old-6b')
Write lock held; retrying after release
Published revision: 3
Batch: (1, ('shared',))
Old-view result: (b'old-6b',)
Retained bytes: 0
```

## Coordinated groups and publishing

`CatalogBatchReader(path, max_keys=..., retained_limit=...)` runs on the same
local database. `submit([...])` returns one future per group, pinned to the
current publish revision, and `dispatch()` hands one batch of keys to that
group (or several same-revision groups sharing a key). `publish({...})` commits
a new revision while older groups keep reading their original bodies.

Two failure modes are recoverable rather than fatal:

- **Retention limit reached.** `publish` raises `RetentionFull` when the old
  bodies still needed by live groups would exceed `retained_limit`. The commit
  is rolled back, so the revision, catalog, and every group stay exactly where
  they were. Finish dispatching those groups (or cancel ones you no longer
  need), then retry the same publish. Updates unrelated to the unpulled keys
  are always allowed.
- **Another connection holds the write lock.** `publish` waits at most 100 ms,
  then raises `sqlite3.OperationalError` with no partial commit. Release the
  lock and call `publish` again with the same mapping.

```python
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

        old = reader.submit(['root', 'shared'])
        print(reader.dispatch())              # (1, ('root', 'shared'))
        print(await old)                      # (b'root-v1', b'old-6b')

        stuck = reader.submit(['shared'])
        try:
            reader.publish({'shared': b'new-6b'})
        except RetentionFull as error:
            print('retry later:', error.required_bytes, 'of', error.limit)

        blocker = sqlite3.connect(path, isolation_level=None)
        blocker.execute('BEGIN IMMEDIATE')
        try:
            reader.publish({'root': b'root-v2'})
        except sqlite3.OperationalError:
            print('write-locked; releasing and retrying')
        finally:
            blocker.execute('ROLLBACK')
            blocker.close()
        print(reader.publish({'root': b'root-v2'}))   # 2

        print(reader.dispatch())              # (1, ('shared',))
        print(await stuck)                    # (b'old-6b')
        print(reader.publish({'shared': b'new-6b'}))  # 3

        fresh = reader.submit(['shared'])
        print(reader.dispatch())              # (3, ('shared',))
        print(await fresh)                    # (b'new-6b')
        print(reader.retained_bytes)          # 0


asyncio.run(main())
```

```text
(1, ('root', 'shared'))
(b'root-v1', b'old-6b')
retry later: 6 of 5
write-locked; releasing and retrying
2
(1, ('shared',))
(b'old-6b',)
3
(3, ('shared',))
(b'new-6b',)
0
```

If `publish` raises, nothing is committed; adjust the pending groups or the
lock, then retry with the exact same change dictionary.
