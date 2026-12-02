# Batched catalog reads

In one asyncio loop, callers `submit(key)` and receive distinct futures. The loop owner calls `dispatch()` to look up at most the configured number of distinct live keys through a synchronous backend and resolve each participating future independently. Cancellation drops that caller without cancelling a duplicate's lookup. Backend omissions return `None`, and backend errors fail only futures selected for that batch. Pending keys keep first-submission order. No result is retained across dispatches.

`SQLiteCatalog` provides a real local keyed backend via one SELECT per dispatch. Set the configured key ceiling within the backend's bind limit. Dispatch executes the synchronous fetch on the loop thread, intended for bounded local reads. The demo uses synthetic catalog entries and a temporary database.

Python 3.9+ using the standard library. Run locally with:

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -m unittest -v
.venv/bin/python demo.py
.venv/bin/python demo_rollout.py
.venv/bin/python demo_handoff.py
.venv/bin/python demo_scope.py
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

## Receiving a handover: `ImportingCatalogReader`

`ImportingCatalogReader(path, max_keys=..., retained_limit=..., export_limit=..., staging_dir=...)`
keeps every read-group, publish and export behaviour of
`ExportingCatalogReader` and adds the receiving side of a catalog handover.
It opens both old (pre-export) databases and databases that already carry
export registrations, transparently enabling the export tables on first use.

A handover has three steps:

1. `open_import(start, stop)` fences a half-open key range on the **target**
   catalog and returns an in-memory, non-repeating ticket. Only one ticket may
   be outstanding at a time (a second call raises `ReadFull`). The fence
   snapshots the keys and incarnation ids currently in the range.
2. `stage_import(ticket, source, export_id, source_revision, sha256)` reads the
   complete `catalog-v1` file once through `source.read(n)`, verifies its
   header identity and SHA-256, and lands it in the private `staging_dir`. The
   target database is never written while a stream is being received, so an
   independent SQLite connection can still take the write lock and read the
   old catalog and revision. Format problems raise `ImportFormatError`; a
   digest mismatch raises `ImportDigestMismatch`; either clears only this
   attempt's staging and leaves the ticket ready for another stream.
3. `install_import(ticket)` merges the verified file into the live catalog in
   one transaction and returns `(revision, ((key, status), ...))`.

Local ownership wins over the source: any key with a real publish after the
fence (including a change made and then changed back, or a key inserted and
deleted again) is reported `kept_local` and keeps its current state. A source
key whose body differs is `installed`, an identical one is `unchanged`, and a
key the source dropped is `removed`. A key created after fencing that the
source never mentions stays untouched and does not appear in the decisions.

### Two different retries

The two failure surfaces retry differently:

- **The source stream fails** (`ImportFormatError`, `ImportDigestMismatch`, or
  an I/O error from `source.read`). Nothing was verified, so the same ticket
  simply receives a fresh stream — the file must be re-sent.
- **The target install fails** (`RetentionFull`, `ImportCapacity`, or a SQLite
  error such as a trigger or lock timeout). The verified stream is already
  staged, the transaction rolled back, and the catalog, revision, read-group
  progress and ticket are all preserved. Once the condition clears, call
  `install_import` again with the **same ticket and no re-streaming**.

```python
import asyncio
import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory

from batch_read import (
    ImportDigestMismatch,
    ImportFormatError,
    ImportingCatalogReader,
    RetentionFull,
)


class FileSource:
    """The only required surface is read(n); short reads are allowed."""

    def __init__(self, path):
        self._stream = open(path, 'rb')

    def read(self, n):
        return self._stream.read(n)

    def close(self):
        self._stream.close()


async def receive(path, staging_dir, dump_path, export_id, revision, digest):
    reader = ImportingCatalogReader(
        path,
        max_keys=4,
        retained_limit=64,
        export_limit=1 << 20,
        staging_dir=staging_dir,
    )
    try:
        ticket = reader.open_import('edge/', 'edge0')

        # Retry mode 1: a stream failure means the file must be re-sent.
        while True:
            source = FileSource(dump_path)
            try:
                export_id, revision, key_count = reader.stage_import(
                    ticket, source, export_id, revision, digest
                )
                break
            except (ImportFormatError, ImportDigestMismatch):
                continue  # ask the sender to deliver the file again
            finally:
                source.close()

        # Retry mode 2: an install failure keeps the verified ticket, so the
        # same staged stream is re-judged without re-reading the file.
        while True:
            try:
                return reader.install_import(ticket)
            except RetentionFull:
                # Finish or cancel the read groups pinning old bodies first.
                await asyncio.sleep(0)
    finally:
        reader.close()


async def main():
    with TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        staging = tmp / 'staging'
        staging.mkdir()
        # In a real handover the sender produces dump_path and digest; here
        # they are assumed to have arrived out of band.
        if (tmp / 'edge.dump').exists():
            digest = hashlib.sha256(
                (tmp / 'edge.dump').read_bytes()
            ).hexdigest()
            revision, decisions = await receive(
                tmp / 'catalog.sqlite', staging,
                tmp / 'edge.dump', 'source-1', 7, digest,
            )
            print(revision, decisions)


asyncio.run(main())
```

On success, or when the reader is closed, the ticket is released and every
staging artifact for it is removed; the target's own SQLite and WAL files
never count toward staging.


## 多段独立验证交接：`ScopedCatalogReader`

`ScopedCatalogReader(path, max_keys=..., retained_limit=..., export_limit=..., staging_dir=...)`
的构造参数与全部既有接口沿用 `RollingCatalogReader`（组读、发布、导出、单区间
接收装入、滚动发布保护都在），在此之上支持把**同一个源登记**中的若干个互不相交
键区，分别由中转站按需转交，并在接收站用一份很小的可信承诺逐段独立验真。

### 哪些数据走可信渠道，哪些可以交给中转站

| 数据 | 渠道 | 内容与边界 |
| --- | --- | --- |
| `checkpoint = (export_id, revision, start, stop, root)` | **可信渠道**，由调用方负责认定；程序不做签名、不做网络传输 | `root` 是 64 位小写十六进制 SHA-256，绑定导出身份、代次、登记时的确切半开区间，以及该区间内按键升序排列的键和原始正文字节；区间无键或整段为空也绑定声明的区间 |
| 每段的 `catalog-v1` 切片文件 | **中转站**（可能漏行、换正文、送来另一段的真文件） | 沿用原 `catalog-v1` 格式和原登记头部身份，只含该 `[start, stop)` 内登记时的完整记录 |
| 每段的 `proof`（`bytes`，≤ 48 KiB） | **中转站** | 实现为有序记录 Merkle 区间证明加绑定 `root` 的密钥标签；只含叶摘要与 O(log n) 个区间前沿摘要，**不含段外正文** |

源站侧：

```python
from batch_read import ScopedCatalogReader

source = ScopedCatalogReader(
    source_db, max_keys=4, retained_limit=8 * 1024 * 1024,
    export_limit=256 * 1024 * 1024, staging_dir=source_staging,
)
# 新接口的半开区间端点为 1..64 UTF-8 字节、按 Python 字符串序比较、start < stop。
export_id, revision = source.begin_export('app/', 'db0')  # 语义/计费/返回不变
checkpoint = source.export_checkpoint(export_id)          # 单独走可信渠道
app_proof = source.write_scope_slice(
    export_id, 'app/', 'app0', app_path)                # 返回 ≤48 KiB 的 proof
db_proof = source.write_scope_slice(
    export_id, 'db/', 'db0', db_path)
```

承诺只从登记时冻结的 `_export_items/_export_blobs` 与持久化区间推导，所以源站
改写目录、关闭并重开协调实例后，同一登记的 `checkpoint`（含 `root`）保持不变。
切片写出是“失败保全”的原子临时文件替换（同 `write_export`），但**不**记录整份
导出交付、**不**改变 `last_digest`、**不**确认登记；不能用切片摘要确认整份导出。
已确认、已释放或未知登记调用 `export_checkpoint`/`write_scope_slice` 抛
`ValueError`；旧库中未记录确切区间的登记仍可正常 `write_export`/`confirm_export`/
`drop_export`，只有新承诺/切片接口抛 `ValueError`；新能力遇到超过 256 UTF-8 字节
的键、超过 64 KiB 的正文或超过 4,096 个键的旧登记同样抛 `ValueError`，普通导出
规则照旧。切片区间必须包含在登记区间内。

接收站侧一次固定全部授权区间：

```python
target = ScopedCatalogReader(
    target_db, max_keys=4, retained_limit=8 * 1024 * 1024,
    export_limit=256 * 1024 * 1024, staging_dir=target_staging,
)
# 1..8 个按起点升序、两两不相交的区间（允许相邻），全部落在 checkpoint 区间内。
ticket = target.open_scope_import(
    [('app/', 'app0'), ('db/', 'db0')], checkpoint)   # 与 open_import 共用一个接收位
```

`stage_scope_import(ticket, parts)` 接受列表或元组，元素为
`(start, stop, source, proof)`，各段可乱序；每个已圈定区间恰需一个切片，所有段
合计至多 4,096 条记录。`source` 由调用方关闭，只需支持有界 `read(n)`、短读和
一次性输入。先完成结构与线格式校验，再逐段核对确切范围与可信承诺下的穷尽性，
全部通过才把票据标为已验真，返回 `(export_id, source_revision, total_keys)`。

异常分工：

- 线格式问题（坏 JSON、坏 base64、超长行/键/正文、乱序、超 4,096 条）抛
  `ImportFormatError`；`source.read` 的 I/O 错误原样传递。
- 有效登记下的错误区间组合、身份不符、缺段/缺记录、删行、替换正文、证明或
  `root` 不成立，抛模块公开的 `ScopeProofError`。
- 参数/调用阶段错误抛 `ValueError`；接收位被占满抛 `ReadFull`。
- 任一段失败，本次整组暂存全部清掉，原票据可重新接收整组流；未完成整组验真前
  `install_import` 拒绝该票据。

验真后**沿用原 `install_import(ticket)`**：多个区间的实际变动在一个 SQLite 事务
里提交、目标代次至多增加一次；无实际变动不增代次。只有经证明覆盖的区间内，源
遗漏的键才可按原接收规则移除（例如精确验证为空的 `db/` 段可以删除目标旧
`db/old`）；两个区间之间的键（如 `cache/keep`）即使出现在源登记中也不进入决定、
不被修改。圈定后发生过实际改写的键（包括改写又恢复原字节）继续由本地负责，报
`kept_local`。旧组视图、目标旧导出、容量/保留额度、滚动发布保护与事务失败规则
全部不变；安装写失败后已验真票据可原样重试。

### 两类失败分别怎样继续

1. **验真/接收失败**（`ScopeProofError`、`ImportFormatError` 或源 I/O 错误）：
   票据尚未验真、暂存已清理。让源站/中转站重新提供**整组**切片与证明，用同一
   张票据再次调用 `stage_scope_import`；不要只重发失败的一段，也不要凭中转站
   声称“这段已传完”删除本地键。
2. **装入写失败**（`RetentionFull`、`ImportCapacity`、`RolloutProtected` 或
   SQLite 触发器/锁错误）：验真结果与合并暂存仍在，事务已回滚、目录和代次
   原样。排除条件后用**同一张票据、不重新接收**再次调用 `install_import`。

`demo_scope.py` 是可直接运行的完整例子，包含删行与窄段冒充两次 `ScopeProofError`、
原票据重新收真段、触发器导致装入回滚、同票据重试成功以及旧组/间隙键核对：

```sh
python3 demo_scope.py
python3 -m unittest test_scope_acceptance test_scope_contract -v
```

一次实际运行的关键输出（节选）：

```text
[可信渠道] checkpoint = ('export-1', 1, 'app/', 'db0') root=80a4ff0917493eba...
[中转站] app 切片 126 B + 证明 275 B；db 切片 62 B + 证明 419 B；窄段证明 349 B（上限 48 KiB）
[验真失败1] 删行被拒: proof leaf span [0,3) does not match 2 received records
[验真失败2] 窄段冒充被拒: proof range ['app/o', 'app0'] does not match the requested segment ('app/', 'app0')
[接收站] 两次验真失败后目标代次仍为 1，票据仍可重新接收整组
[接收站] 整组验真通过: export=export-1 revision=1 keys=4
[装入写失败] 触发器回滚: IntegrityError: injected demo install failure
[接收站] 装入写失败后代次仍为 1，已验真票据原样保留，不重新接收即可重试
[接收站] 同票据重试成功: 新代次=2（两段一次提交，仅 +1）
[接收站] 键决定: (('app/aaa', 'installed'), ('app/need', 'installed'), ('app/stale', 'removed'), ('app/zzz', 'installed'), ('db/new', 'installed'), ('db/old', 'removed'))
[接收站] app/need=b'app-need-source'（源正文）；app/stale 存在=False；db/old 存在=False；cache/keep=b'cache-keep-LOCAL'（区间间隙原样保留）
```

下面是一个最小可运行例子（与 `demo_scope.py` 同源，仅保留主干）：

```python
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from batch_read import ScopeProofError, ScopedCatalogReader


class ByteSource:
    def __init__(self, data):
        self._data, self._pos = data, 0

    def read(self, n):  # 允许短读与一次性输入
        if self._pos >= len(self._data):
            return b''
        out = self._data[self._pos:self._pos + min(n, 4096, len(self._data) - self._pos)]
        self._pos += len(out)
        return out


async def main():
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        (d / 'src-staging').mkdir()
        (d / 'dst-staging').mkdir()

        source = ScopedCatalogReader(
            d / 'source.sqlite', max_keys=4, retained_limit=1 << 20,
            export_limit=1 << 20, staging_dir=d / 'src-staging')
        source.publish({
            'app/need': b'source-need', 'app/ok': b'source-ok',
            'cache/keep': b'gap', 'db/old': b'source-db',
        })
        export_id, revision = source.begin_export('app/', 'db0')

        # 可信渠道：调用方单独认定这份承诺。
        checkpoint = source.export_checkpoint(export_id)

        # 中转站：只有段文件与证明。
        app_path, db_path = d / 'app.slice', d / 'db.slice'
        app_proof = source.write_scope_slice(export_id, 'app/', 'app0', app_path)
        db_proof = source.write_scope_slice(export_id, 'db/', 'db0', db_path)

        target = ScopedCatalogReader(
            d / 'target.sqlite', max_keys=4, retained_limit=1 << 20,
            export_limit=1 << 20, staging_dir=d / 'dst-staging')
        target.publish({'app/need': b'target-old', 'cache/keep': b'local-gap'})

        ticket = target.open_scope_import(
            [('app/', 'app0'), ('db/', 'db0')], checkpoint)

        # 中转站删掉 app/need 一行却保留原证明 -> ScopeProofError。
        kept = []
        for line in app_path.read_bytes().splitlines(keepends=True):
            parsed = json.loads(line[:-1])
            if isinstance(parsed, list) and len(parsed) == 2 and parsed[0] == 'app/need':
                continue
            kept.append(line)
        try:
            target.stage_scope_import(ticket, [
                ('app/', 'app0', ByteSource(b''.join(kept)), app_proof),
                ('db/', 'db0', ByteSource(db_path.read_bytes()), db_proof),
            ])
        except ScopeProofError as error:
            print('proof rejected:', error)
            # 继续方式 1：同一票据重新接收整组真实切片。

        info = target.stage_scope_import(ticket, [
            ('app/', 'app0', ByteSource(app_path.read_bytes()), app_proof),
            ('db/', 'db0', ByteSource(db_path.read_bytes()), db_proof),
        ])
        print('verified group:', info)

        # 继续方式 2：若 install 因写失败回滚，票据已验真，直接重试本调用。
        new_rev, decisions = target.install_import(ticket)
        print('installed revision:', new_rev, decisions)
        source.close()
        target.close()


asyncio.run(main())
```

```text
proof rejected: proof leaf span [0,2) does not match 1 received records
verified group: ('export-1', 1, 3)
installed revision: 2
decisions: (('app/need', 'installed'), ('app/ok', 'installed'), ('db/old', 'installed'))
```


## Rolling a batch of configs through maintenance windows

`RollingCatalogReader(path, max_keys=..., retained_limit=..., export_limit=..., staging_dir=...)`
keeps every read-group, publish, export and import behaviour of
`ImportingCatalogReader`, and adds a checked multi-window rollout for one
batch of related configs. Each key has a committed `current` body, an
optional `bridge` body, and a `target` body; a directed `compat` fact lists
the phase pairs that may run at the same time.

`plan_rollout(specs, compat, windows)` searches for a complete arrangement
without writing anything, and returns one tuple per window, each a tuple of
`(key, phase)` pairs in key order (an empty tuple for a window that writes
nothing). `windows` is a list of `(limit, eligible_keys)` slots; a window may
switch only its eligible keys, at most `limit` of them. A plan is registered
on the instance, and a second plan is refused while it is active. If no
arrangement exists, `RolloutNoPlan` is raised and the catalog is untouched,
so the same instance can be replanned with different inputs.

`advance_rollout(window, running)` accepts only the next non-empty window's
integer index. `running` reports the phases still possibly running for every
participating key; `current` may be reported, other phases must already have
been published by this rollout. Before committing, the union of the reported
phases, the currently published phase, and the phase about to be published is
re-checked against every relation, with both ends considered at once. An
incompatible pair raises `RolloutUnsafe`, whose `window`, `consumer`,
`provider`, `consumer_phase` and `provider_phase` attributes identify one
real offending combination. A pass publishes all of the window's bodies in
one ordinary catalog publish (same retention budget, 100 ms write-lock wait,
and failure semantics), then returns the new `revision`.

`finish_rollout(running)` returns `True` and ends the arrangement once every
non-empty window is published and every report is only `target`; otherwise it
returns `False` and the plan stays active, still protecting its keys.

While a plan is active, an ordinary `publish`, a confirmed-export
`retire_exported`, or a verified `install_import` that would really change any
participating key raises `RolloutProtected` (with the sorted affected keys in
`.keys`) inside the same transaction and commits nothing; identical
re-publishes and unrelated keys keep their usual behaviour. A failed window
rolls back bodies, revision, group progress and that window's progress, so the
same window index and a fresh report can be retried.

### A runnable rollout example

```python
import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory

from batch_read import RollingCatalogReader, RolloutUnsafe


async def main():
    with TemporaryDirectory() as tmp:
        staging = Path(tmp) / 'staging'
        staging.mkdir()
        reader = RollingCatalogReader(
            Path(tmp) / 'catalog.sqlite',
            max_keys=4, retained_limit=1024, export_limit=1 << 20,
            staging_dir=staging,
        )
        reader.publish({
            'edge/client': b'client-v1',
            'edge/provider': b'provider-v1',
            'edge/audit': b'audit-v1',
        })
        specs = {
            'edge/client': {'target': b'client-v2', 'bridge': b'client-br'},
            'edge/provider': {'target': b'provider-v2'},
            'edge/audit': {'target': b'audit-v2'},
        }
        compat = {
            ('edge/client', 'edge/provider'): [
                ('current', 'current'), ('bridge', 'current'),
                ('bridge', 'target'), ('target', 'target'),
            ]
        }
        windows = [
            (1, ['edge/client', 'edge/audit']),
            (2, ['edge/client', 'edge/provider']),
            (3, ['edge/client']),
            (4, ['edge/audit']),
        ]

        plan = reader.plan_rollout(specs, compat, windows)
        print(plan)
        # ((('edge/client', 'bridge'),), (('edge/provider', 'target'),), ...)

        reader.advance_rollout(1, {
            'edge/client': ['current'],
            'edge/provider': ['current'],
            'edge/audit': ['current'],
        })

        # Still-running old client: this window cannot be published yet.
        try:
            reader.advance_rollout(2, {
                'edge/client': ['current', 'bridge'],
                'edge/provider': ['current'],
                'edge/audit': ['current'],
            })
        except RolloutUnsafe as error:
            print(error.consumer, error.consumer_phase,
                  error.provider, error.provider_phase)

        # Once the report shows only the bridge body, retry the same window.
        reader.advance_rollout(2, {
            'edge/client': ['bridge'],
            'edge/provider': ['current'],
            'edge/audit': ['current'],
        })
        reader.advance_rollout(3, {
            'edge/client': ['bridge'],
            'edge/provider': ['target'],
            'edge/audit': ['current'],
        })
        reader.advance_rollout(4, {
            'edge/client': ['target'],
            'edge/provider': ['target'],
            'edge/audit': ['current'],
        })
        print(reader.finish_rollout({
            'edge/client': ['target'],
            'edge/provider': ['target'],
            'edge/audit': ['target'],
        }))
        reader.close()


asyncio.run(main())
```

```text
((('edge/client', 'bridge'),), (('edge/provider', 'target'),), (('edge/client', 'target'),), (('edge/audit', 'target'),))
edge/client current edge/provider target
True
```

A plan lives only in the coordinating instance and never across `close()`. A
reopened reader works from the committed catalog, so before planning again
confirm that every process has converged to the currently published bodies.

## Carrying one export on three volumes

A full `catalog-v1` file must sometimes cross an air gap on three independent
offline volumes. Each volume is too small to hold the whole file, one volume
may be unreadable after transport, or may return a same-length but corrupted
file. `handoff_store` seals one export across three directories, opens a
degraded reader that tolerates exactly one faulty volume, and repairs the
faulty volume from the other two.

`seal_handoff(volume_dirs, source, *, export_id, source_revision, sha256)`
returns the `manifest` as `bytes`. Keep the manifest with the digest the source
already gave you, separately from the volumes. `source` is a one-pass object
closed by the caller whose only surface is `read(n)` (`1..128 KiB`, short reads
allowed, empty bytes at EOF). The header identity and the SHA-256 are checked
while streaming; illegal parameters, a bad header, or an over-long input raise
`ValueError`, and a legal but mismatched digest raises
`HandoffDigestMismatch`.

The seal writes a zero-padded, byte-interleaved split plus a parity volume, so
every volume holds `ceil(B / 2)` bytes and any two reconstruct the original
byte stream. When `seal_handoff` returns, all three volumes exist and
`manifest` describes the original length and digest together with each
volume's length and digest. A failed seal cleans up everything it created.

`open_handoff(volume_dirs, manifest, *, sha256)` returns a binary reader
usable as a context manager. It first identifies every whole volume that is
missing, unreadable, or whose content (even at unchanged length) does not
match the manifest, exposed as `reader.bad_volumes` in ascending order. With
zero or one faulty volume it yields a stream byte-for-byte identical to the
original — same ordering, same final partial read, same digest. Two or more
faults raise `HandoffUnavailable`, whose `.bad_volumes` still reports the
actual faults, without opening a stream. A real I/O error during reading
propagates to the caller, who can re-open to re-check; leaving the context
closes the handles and reading never modifies a volume.

`repair_handoff(volume_dirs, manifest, volume, *, sha256)` rebuilds one volume
while the other two are intact (`volume` is `0`, `1`, or `2`; booleans are
rejected). It returns `(volume, size, digest)` describing the repaired file,
and may be called repeatedly on an already-valid volume with the same result.
If the other volumes are faulty it raises `HandoffUnavailable` reporting the
faults actually seen. The result must match the original manifest, so later
readers can keep using that same manifest and the repaired volume without this
process. A repair writes through one temporary file in the target directory
(no more than one target-volume in size), verifies it, and only then replaces
the target. A write failure propagates while keeping the old bytes (or the
"missing" state), removing the temporary output, and leaving the other two
volumes untouched.

```python
import asyncio
from pathlib import Path

from batch_read import ExportingCatalogReader, ImportingCatalogReader
from handoff_store import open_handoff, repair_handoff, seal_handoff


class FileSource:
    def __init__(self, path):
        self._stream = open(path, 'rb')

    def read(self, n):
        return self._stream.read(min(n, 4096))

    def close(self):
        self._stream.close()


async def main():
    writer = ExportingCatalogReader(
        Path('source.sqlite'), max_keys=4, retained_limit=1024,
        export_limit=1 << 20,
    )
    writer.publish({'edge/a': b'aaa', 'edge/b': b'bbbb', 'edge/c': b'cc'})
    export_id, revision = writer.begin_export('edge/', 'edge0')
    digest = writer.write_export(export_id, Path('edge.dump'))
    writer.close()

    volumes = [Path('volume-%d' % index) for index in range(3)]
    for directory in volumes:
        directory.mkdir()
    source = FileSource('edge.dump')
    try:
        manifest = seal_handoff(
            volumes, source,
            export_id=export_id, source_revision=revision, sha256=digest,
        )
    finally:
        source.close()

    # Volume 1 is lost in transit.  The recovered bytes feed the existing
    # receiving flow directly: open_handoff's reader is the stage_import source.
    lost = volumes[1] / 'catalog.handoff'
    lost.unlink()
    staging = Path('staging')
    staging.mkdir(exist_ok=True)
    target = ImportingCatalogReader(
        Path('target.sqlite'), max_keys=4, retained_limit=1024,
        export_limit=1 << 20, staging_dir=staging,
    )
    ticket = target.open_import('edge/', 'edge0')
    with open_handoff(volumes, manifest, sha256=digest) as reader:
        print(reader.bad_volumes)               # (1,)
        target.stage_import(ticket, reader, export_id, revision, digest)
    print(target.install_import(ticket))        # (1, (...))
    target.close()

    # Ops prepares a fresh, empty directory for the lost volume first, then
    # repairs it from the two intact volumes.
    print(repair_handoff(volumes, manifest, 1, sha256=digest))


asyncio.run(main())
```

```text
(1,)
(1, (('edge/a', 'installed'), ('edge/b', 'installed'), ('edge/c', 'installed')))
(1, 43, '37889618c91f03813adc26a6543695a0a28b28180e1d02a063cbedb8fdd9df14')
```

Prepare a new empty volume directory before calling `repair_handoff`: the
repair only writes into the target directory and never creates it. The three
directories must already exist and are expected to be empty when you seal.
After a repair the same manifest keeps working, so a later leg that loses a
*different* volume reads and repairs just the same. `demo_handoff.py` runs the
whole sequence, and `test_handoff_acceptance.py` exercises the failure
scenarios and measures peak RSS on a 30+ MiB stream.

