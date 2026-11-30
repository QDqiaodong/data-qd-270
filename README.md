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

## Export registrations and key retirement

`ExportingCatalogReader(path, max_keys=..., retained_limit=..., export_limit=...)`
keeps everything `CatalogBatchReader` does and adds durable exports for a
takeover process. `begin_export(start, stop)` snapshots every key in the
half-open range `[start, stop)` together with the exact body incarnation
published at that moment, and returns `(export_id, revision)`. The captured
bodies are charged separately from `retained_bytes` and are shared between
registrations that capture the same incarnation.

`write_export(export_id, destination)` streams one ASCII-JSON object per line
to a temporary file and atomically replaces `destination` only after the whole
file is written, returning its lowercase hex SHA-256. The takeover process
reads the complete file, then calls `confirm_export(export_id, sha256)`. After
confirmation, `retire_exported(export_id, keys)` removes only keys that are
still the exact captured incarnation, as one real publish.

### Retrying after a file-write failure

A full disk, a file-size limit, or a permission problem can interrupt
`write_export`. Because the file is built in a sibling temporary file and
moved with `os.replace` only on success, such a failure preserves whatever the
destination held before (including "did not exist") and removes the partial
temporary file. The registration is untouched, so the same export id and path
can simply be retried:

```python
import os
from pathlib import Path
from batch_read import ExportingCatalogReader

async def deliver_with_retry(reader, export_id, destination, attempts=3):
    for attempt in range(1, attempts + 1):
        try:
            return reader.write_export(export_id, destination)
        except OSError as error:
            # Destination and every .export-*.tmp file are already settled.
            if attempt == attempts:
                raise
            print('delivery failed (%s); retrying %s' % (error, attempt))
    raise RuntimeError('unreachable')


async def main():
    path = Path('catalog.sqlite')
    reader = ExportingCatalogReader(
        path, max_keys=4, retained_limit=64, export_limit=1 << 20
    )
    reader.publish({'west/a': b'aaa', 'west/b': b'bbbb'})
    export_id, revision = reader.begin_export('west/', 'wet')

    destination = Path('handover', 'west.dump')
    digest = await deliver_with_retry(reader, export_id, destination)
    # The takeover process reads the whole file and hands back this digest.
    reader.confirm_export(export_id, digest)

    revision, decisions = reader.retire_exported(
        export_id, ['west/a', 'west/b']
    )
    print(revision, decisions)
```

The same retry applies to `retire_exported`: a SQLite error or a
`RetentionFull` rollback commits nothing, so the identical request is safe to
replay once the condition clears.

### Why a confirmed body may not retire the current key

Confirmation only proves the takeover process received the body captured at
registration time; it does not freeze the live catalog. The source catalog
keeps publishing, and retirement compares **incarnation identity**, not just
bytes:

- A key deleted and recreated, or changed and then changed back to the same
  bytes, is a new incarnation. `retire_exported` reports it as `changed` and
  leaves the current body in place, because the now-published body was never
  part of the confirmed handover even though its bytes look identical.
- A key that has since been deleted reports `absent`; a key the registration
  never covered reports `not_covered`. Neither touches the catalog.
- Only keys still holding the exact captured incarnation return `retired`, and
  those deletions form a single publish that increments the revision once.

Incarnation identities live in an append-only table whose ids are never
reused, so these decisions stay correct after the coordinating process
restarts. Registrations, delivery digests, and confirmed identities are all
durable; only in-memory read groups start empty after a reopen.

