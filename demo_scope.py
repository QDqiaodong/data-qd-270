"""Runnable example: independently verified multi-region catalog handover.

Story line:

* The source station registers one durable export over ``[app/, db0)`` and
  hands the tiny ``checkpoint`` tuple to the receiving caller through a
  trusted channel (the program does not sign or transport it).
* The relay only ever sees the two requested slice files and their proof
  bytes for ``[app/, app0)`` and ``[db/, db0)``.
* The receiver fences exactly those two regions against the checkpoint.
  A line-deleted slice and a narrower genuine slice impersonating the wide
  range are both rejected with ``ScopeProofError``; the original ticket then
  receives the real group.
* The first install is deliberately failed by a real SQLite trigger on the
  deletion of ``app/stale``; the verified ticket is retried without
  re-receiving and commits both regions in one revision bump.

Run:  python3 demo_scope.py
"""

import asyncio
import json
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

from batch_read import ScopeProofError, ScopedCatalogReader


class ByteSource:
    """One-pass source with only read(n); short reads are allowed."""

    def __init__(self, data, chunk=4096):
        self._data = data
        self._chunk = chunk
        self._pos = 0

    def read(self, n):
        if self._pos >= len(self._data):
            return b''
        size = min(n, self._chunk, len(self._data) - self._pos)
        out = self._data[self._pos:self._pos + size]
        self._pos += size
        return out


def remove_record_line(data, key):
    kept = []
    for line in data.splitlines(keepends=True):
        parsed = json.loads(line[:-1])
        if isinstance(parsed, list) and len(parsed) == 2 and parsed[0] == key:
            continue
        kept.append(line)
    return b''.join(kept)


async def main():
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        source_db = root / 'source.sqlite'
        target_db = root / 'target.sqlite'
        source_staging = root / 'source-staging'
        target_staging = root / 'target-staging'
        source_staging.mkdir()
        target_staging.mkdir()

        source = ScopedCatalogReader(
            source_db, max_keys=4, retained_limit=8 * 1024 * 1024,
            export_limit=256 * 1024 * 1024, staging_dir=source_staging,
        )
        target = ScopedCatalogReader(
            target_db, max_keys=4, retained_limit=8 * 1024 * 1024,
            export_limit=256 * 1024 * 1024, staging_dir=target_staging,
        )

        # --- Source station: registration + trusted commitment ----------
        source.publish({
            'app/aaa': b'app-aaa-body',
            'app/need': b'app-need-source',
            'app/zzz': b'app-zzz-body',
            'cache/keep': b'cache-gap-source',
            'db/new': b'db-new-source',
        })
        export_id, source_revision = source.begin_export('app/', 'db0')

        # TRUSTED CHANNEL (caller attests authenticity; the program does no
        # signature or network I/O): this 5-tuple is the small commitment.
        checkpoint = source.export_checkpoint(export_id)
        print('[可信渠道] checkpoint =', checkpoint[:4],
              'root=%s...' % checkpoint[4][:16])

        # RELAY CHANNEL: only the requested region files + proofs leave the
        # source station.  Out-of-region bodies (cache/*) never enter them.
        app_slice = root / 'app.slice'
        db_slice = root / 'db.slice'
        narrow_slice = root / 'app-o.slice'
        app_proof = source.write_scope_slice(
            export_id, 'app/', 'app0', app_slice
        )
        db_proof = source.write_scope_slice(
            export_id, 'db/', 'db0', db_slice
        )
        narrow_proof = source.write_scope_slice(
            export_id, 'app/o', 'app0', narrow_slice
        )
        print('[中转站] app 切片 %d B + 证明 %d B；db 切片 %d B + 证明 %d B；'
              '窄段证明 %d B（上限 48 KiB）'
              % (app_slice.stat().st_size, len(app_proof),
                 db_slice.stat().st_size, len(db_proof), len(narrow_proof)))

        # --- Target station: local state and fenced ticket ---------------
        target.publish({
            'app/need': b'app-need-TARGET-OLD',   # source body wins
            'app/stale': b'app-stale-old',       # omitted by source -> removed
            'cache/keep': b'cache-keep-LOCAL',  # gap key -> untouched
            'db/old': b'db-old-TARGET',          # db slice omits it -> removed
        })
        before_rev = target.revision
        ranges = [('app/', 'app0'), ('db/', 'db0')]
        ticket = target.open_scope_import(ranges, checkpoint)
        print('[接收站] 票据 %s 固定区间 %r，圈定时代次=%d'
              % (ticket, ranges, before_rev))

        # --- Relay fault 1: delete app/need line, keep the original proof -
        tampered_app = remove_record_line(app_slice.read_bytes(), 'app/need')
        try:
            target.stage_scope_import(ticket, [
                ('app/', 'app0', ByteSource(tampered_app), app_proof),
                ('db/', 'db0', ByteSource(db_slice.read_bytes()), db_proof),
            ])
            raise AssertionError('tampered slice was accepted')
        except ScopeProofError as error:
            print('[验真失败1] 删行被拒: %s' % error)

        # --- Relay fault 2: genuine narrower slice impersonates wide range -
        try:
            target.stage_scope_import(ticket, [
                ('app/', 'app0', ByteSource(narrow_slice.read_bytes()),
                 narrow_proof),
                ('db/', 'db0', ByteSource(db_slice.read_bytes()), db_proof),
            ])
            raise AssertionError('narrow slice was accepted as the wide range')
        except ScopeProofError as error:
            print('[验真失败2] 窄段冒充被拒: %s' % error)

        with sqlite3.connect(target_db) as db:
            rev_after_rejects = db.execute(
                "SELECT value FROM _catalog_meta WHERE name='revision'"
            ).fetchone()[0]
        assert rev_after_rejects == before_rev
        assert not target._ticket['verified']
        print('[接收站] 两次验真失败后目标代次仍为 %d，票据仍可重新接收整组'
              % rev_after_rejects)

        # --- Recovery: same ticket, real group (parts may be unordered) ----
        info = target.stage_scope_import(ticket, [
            ('db/', 'db0', ByteSource(db_slice.read_bytes()), db_proof),
            ('app/', 'app0', ByteSource(app_slice.read_bytes()), app_proof),
        ])
        print('[接收站] 整组验真通过: export=%s revision=%d keys=%d' % info)

        # --- Install-write failure: real trigger aborts the app/stale delete -
        trigger = sqlite3.connect(target_db)
        try:
            trigger.execute(
                'CREATE TRIGGER fail_app_stale BEFORE DELETE ON objects '
                "WHEN OLD.key = 'app/stale' "
                'BEGIN SELECT RAISE(ABORT, \'injected demo install failure\'); '
                'END'
            )
            trigger.commit()
            try:
                target.install_import(ticket)
                raise AssertionError('trigger failure should abort install')
            except sqlite3.DatabaseError as error:
                print('[装入写失败] 触发器回滚: %s: %s'
                      % (type(error).__name__, error))
        finally:
            trigger.execute('DROP TRIGGER IF EXISTS fail_app_stale')
            trigger.commit()
            trigger.close()

        with sqlite3.connect(target_db) as db:
            rev_after_trigger = db.execute(
                "SELECT value FROM _catalog_meta WHERE name='revision'"
            ).fetchone()[0]
        assert rev_after_trigger == before_rev
        print('[接收站] 装入写失败后代次仍为 %d，已验真票据原样保留，'
              '不重新接收即可重试' % rev_after_trigger)

        # --- Retry the SAME verified ticket --------------------------------
        revision, decisions = target.install_import(ticket)
        decision_map = dict(decisions)
        with sqlite3.connect(target_db) as db:
            final = dict(db.execute('SELECT key, body FROM objects'))
        print('[接收站] 同票据重试成功: 新代次=%d（两段一次提交，仅 +1）'
              % revision)
        print('[接收站] 键决定:', decisions)
        print('[接收站] app/need=%r（源正文）；app/stale 存在=%s；'
              'db/old 存在=%s；cache/keep=%r（区间间隙原样保留）'
              % (final['app/need'], 'app/stale' in final,
                 'db/old' in final, final['cache/keep']))

        source.close()
        target.close()


if __name__ == '__main__':
    asyncio.run(main())
