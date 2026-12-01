"""Acceptance scenarios for RollingCatalogReader.

Everything runs through the public API on a temporary SQLite catalog.  The
only fault injection is a real SQLite trigger created from an independent
connection.
"""

import asyncio
import base64
import hashlib
import io
import json
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from batch_read import (
    ExportingCatalogReader,
    ImportFormatError,
    RollingCatalogReader,
    RolloutNoPlan,
    RolloutProtected,
    RolloutUnsafe,
)

SPECS = {
    'edge/client': {'target': b'client-v2', 'bridge': b'client-br'},
    'edge/provider': {'target': b'provider-v2'},
    'edge/audit': {'target': b'audit-v2'},
}
COMPAT = {
    ('edge/client', 'edge/provider'): [
        ('current', 'current'), ('bridge', 'current'),
        ('bridge', 'target'), ('target', 'target'),
    ]
}
WINDOWS = [
    (1, ['edge/client', 'edge/audit']),
    (2, ['edge/client', 'edge/provider']),
    (3, ['edge/client']),
    (4, ['edge/audit']),
]
INITIAL = {
    'edge/client': b'client-v1',
    'edge/provider': b'provider-v1',
    'edge/audit': b'audit-v1',
}
PLAN = (
    (('edge/client', 'bridge'),),
    (('edge/provider', 'target'),),
    (('edge/client', 'target'),),
    (('edge/audit', 'target'),),
)


def catalog_v1_bytes(export_id, revision, entries):
    buffer = io.BytesIO()
    buffer.write(
        json.dumps(['catalog-v1', export_id, revision], separators=(',', ':')).encode('ascii')
        + b'\n'
    )
    for key, body in entries:
        buffer.write(
            json.dumps(
                [key, base64.standard_b64encode(body).decode('ascii')],
                separators=(',', ':'),
            ).encode('ascii') + b'\n'
        )
    data = buffer.getvalue()
    return data, hashlib.sha256(data).hexdigest()


class ShortReader:
    def __init__(self, data):
        self._data = data
        self._pos = 0

    def read(self, n):
        chunk = self._data[self._pos:self._pos + n]
        self._pos += len(chunk)
        return chunk

    def close(self):
        pass


class RollingReaderTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.dir = Path(self._tmp.name)
        self.path = self.dir / 'catalog.sqlite'
        self.staging = self.dir / 'staging'
        self.staging.mkdir()

    def reader(self, **kwargs):
        kwargs.setdefault('max_keys', 4)
        kwargs.setdefault('retained_limit', 1024)
        kwargs.setdefault('export_limit', 256 * 1024 * 1024)
        r = RollingCatalogReader(
            self.path, staging_dir=self.staging, **kwargs
        )
        self.addCleanup(r.close)
        return r

    def snapshot(self):
        with sqlite3.connect(self.path) as db:
            catalog = dict(
                db.execute('SELECT key, body FROM objects').fetchall()
            )
            revision = db.execute(
                "SELECT value FROM _catalog_meta WHERE name='revision'"
            ).fetchone()[0]
        return catalog, int(revision)

    # -- scenario 1 ------------------------------------------------------

    async def test_plan_finds_bridge_first_arrangement(self):
        reader = self.reader()
        reader.publish(INITIAL)
        before = self.snapshot()

        plan = reader.plan_rollout(SPECS, COMPAT, WINDOWS)
        self.assertEqual(plan, PLAN)
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(reader.revision, before[1])

        # A plan is already active; a second plan on this instance is refused.
        with self.assertRaises(ValueError):
            reader.plan_rollout(SPECS, COMPAT, WINDOWS)
        print('场景1 实际计划: %s' % (plan,))

    async def test_no_plan_cases_and_replan_after_refusal(self):
        reader = self.reader()
        reader.publish(INITIAL)
        before = self.snapshot()

        empty_fourth = [
            (1, ['edge/client', 'edge/audit']),
            (2, ['edge/client', 'edge/provider']),
            (3, ['edge/client']),
            (4, []),
        ]
        with self.assertRaises(RolloutNoPlan):
            reader.plan_rollout(SPECS, COMPAT, empty_fourth)
        self.assertEqual(self.snapshot(), before)

        without_bridge_target = {
            ('edge/client', 'edge/provider'): [
                ('current', 'current'), ('bridge', 'current'),
                ('target', 'target'),
            ]
        }
        with self.assertRaises(RolloutNoPlan):
            reader.plan_rollout(SPECS, without_bridge_target, WINDOWS)
        self.assertEqual(self.snapshot(), before)

        # The same instance is still usable with the original inputs.
        self.assertEqual(reader.plan_rollout(SPECS, COMPAT, WINDOWS), PLAN)
        print('场景1 两次无解后实际计划: %s' % (self.snapshot(),))

    async def test_naive_two_window_jump_has_no_plan(self):
        # Jumping straight to target in one window would pass a final-state
        # check but is unsafe; the search refuses to return it, and with only
        # two windows there is no valid bridge arrangement.
        reader = self.reader()
        reader.publish(INITIAL)
        before = self.snapshot()
        with self.assertRaises(RolloutNoPlan):
            reader.plan_rollout(SPECS, COMPAT, [
                (2, ['edge/client', 'edge/provider']),
                (1, ['edge/audit']),
            ])
        self.assertEqual(self.snapshot(), before)
        print('场景1 两窗直跳实际结果: 无解，未返回最终目录可行的错误安排')

    # -- scenario 2 ------------------------------------------------------

    async def test_running_old_client_blocks_provider_window(self):
        reader = self.reader()
        reader.publish(INITIAL)
        self.assertEqual(reader.plan_rollout(SPECS, COMPAT, WINDOWS), PLAN)

        base = {
            'edge/provider': ['current'],
            'edge/audit': ['current'],
        }
        rev1 = reader.advance_rollout(
            1, dict(base, **{'edge/client': ['current']})
        )
        self.assertEqual(rev1, 2)
        with sqlite3.connect(self.path) as db:
            self.assertEqual(
                db.execute(
                    "SELECT body FROM objects WHERE key='edge/client'"
                ).fetchone()[0],
                b'client-br',
            )

        # The old client process still runs the pre-window body.
        with self.assertRaises(RolloutUnsafe) as caught:
            reader.advance_rollout(
                2, dict(base, **{'edge/client': ['current', 'bridge']})
            )
        error = caught.exception
        self.assertEqual(
            (error.window, error.consumer, error.consumer_phase,
             error.provider, error.provider_phase),
            (2, 'edge/client', 'current', 'edge/provider', 'target'),
        )
        # The refusal wrote nothing.
        self.assertEqual(self.snapshot()[1], rev1)
        print('场景2 旧进程阻止发布的组合: window=%s %s=%s %s=%s'
              % (error.window, error.consumer, error.consumer_phase,
                 error.provider, error.provider_phase))

        # After the client converges to bridge, the same window publishes.
        rev2 = reader.advance_rollout(
            2, dict(base, **{'edge/client': ['bridge']})
        )
        self.assertEqual(rev2, 3)
        rev3 = reader.advance_rollout(
            3, {
                'edge/client': ['bridge'],
                'edge/provider': ['target'],
                'edge/audit': ['current'],
            }
        )
        self.assertEqual(rev3, 4)

        # Keep an old group across the final window and compare with a new one.
        old_group = reader.submit(['edge/audit', 'edge/client'])
        self.assertEqual(
            reader.dispatch(), (rev3, ('edge/audit', 'edge/client'))
        )
        rev4 = reader.advance_rollout(4, {
            'edge/client': ['target'],
            'edge/provider': ['target'],
            'edge/audit': ['current'],
        })
        self.assertEqual(rev4, 5)
        new_group = reader.submit(['edge/audit'])
        self.assertEqual(reader.dispatch(), (rev4, ('edge/audit',)))
        self.assertEqual(await old_group, (b'audit-v1', b'client-v2'))
        self.assertEqual(await new_group, (b'audit-v2',))

        # The rollout keeps protecting the audit key until every process has
        # converged, even though the final window is already written.
        with self.assertRaises(RolloutProtected):
            reader.publish({'edge/audit': b'audit-v3'})
        self.assertFalse(reader.finish_rollout({
            'edge/client': ['target'],
            'edge/provider': ['target'],
            'edge/audit': ['current'],
        }))
        self.assertTrue(reader.finish_rollout({
            'edge/client': ['target'],
            'edge/provider': ['target'],
            'edge/audit': ['target'],
        }))
        reader.publish({'edge/audit': b'audit-v3'})
        print('场景2 重试结果: 窗口2=%d 窗口3=%d 窗口4=%d 旧组=%s 新组=%s'
              % (rev2, rev3, rev4, (b'audit-v1', b'client-v2'),
                 (b'audit-v2',)))

    # -- scenario 3 ------------------------------------------------------

    async def test_ordinary_writes_are_protected(self):
        reader = self.reader()
        reader.publish(INITIAL)
        reader.publish({'edge/other': b'other-v1'})
        reader.plan_rollout(SPECS, COMPAT, WINDOWS)
        reader.advance_rollout(1, {
            'edge/client': ['current'],
            'edge/provider': ['current'],
            'edge/audit': ['current'],
        })

        # Ordinary publish of a participating key is refused and commits
        # nothing; an unrelated key still publishes.
        with self.assertRaises(RolloutProtected) as caught:
            reader.publish({'edge/client': b'client-other', 'edge/provider': b'p'})
        publish_keys = caught.exception.keys
        self.assertEqual(publish_keys, ('edge/client', 'edge/provider'))
        self.assertEqual(reader.publish({'edge/other': b'other-v2'}), 4)

        # Confirmed export retirement of a participating key is refused and
        # the registration remains usable.
        export_id, _ = reader.begin_export('edge/client', 'edge/client0')
        dump = self.dir / 'client.dump'
        digest = reader.write_export(export_id, dump)
        reader.confirm_export(export_id, digest)
        with self.assertRaises(RolloutProtected) as retire_caught:
            reader.retire_exported(export_id, ['edge/client'])
        self.assertEqual(retire_caught.exception.keys, ('edge/client',))

        # A verified import that would really change any participating key is
        # refused; here the source omits the client and provider keys, so the
        # install would remove them, and it would rewrite the audit key.
        ticket = reader.open_import('edge/', 'edge0')
        data, digest = catalog_v1_bytes('src-1', 7, [
            ('edge/audit', b'audit-imported'),
        ])
        reader.stage_import(ticket, ShortReader(data), 'src-1', 7, digest)
        with self.assertRaises(RolloutProtected) as caught:
            reader.install_import(ticket)
        install_keys = caught.exception.keys
        self.assertEqual(
            install_keys, ('edge/audit', 'edge/client', 'edge/provider')
        )
        expected = dict(INITIAL)
        expected['edge/client'] = b'client-br'
        expected['edge/other'] = b'other-v2'
        self.assertEqual(self.snapshot(), (expected, 4))
        print('场景3 受保护键: publish=%s retire=%s install=%s'
              % (publish_keys, retire_caught.exception.keys, install_keys))

        # Complete the rollout, then reuse the same verified ticket: the keys
        # the rollout changed keep their local bodies.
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
            'edge/client': ['bridge'],
            'edge/provider': ['target'],
            'edge/audit': ['current'],
        })
        self.assertTrue(reader.finish_rollout({
            'edge/client': ['target'],
            'edge/provider': ['target'],
            'edge/audit': ['target'],
        }))
        revision, decisions = reader.install_import(ticket)
        self.assertEqual(decisions, (
            ('edge/audit', 'kept_local'),
            ('edge/client', 'kept_local'),
            ('edge/other', 'removed'),
            ('edge/provider', 'kept_local'),
        ))
        final, final_revision = self.snapshot()
        self.assertEqual(final['edge/audit'], b'audit-v2')
        self.assertEqual(final['edge/client'], b'client-v2')
        self.assertEqual(final['edge/provider'], b'provider-v2')
        self.assertNotIn('edge/other', final)
        print('场景3 安排后原票据重试: revision=%d decisions=%s'
              % (revision, [d[1] for d in decisions]))

    async def test_two_key_window_rolls_back_on_trigger_and_retries(self):
        reader = self.reader()
        reader.publish({'k/a': b'a1', 'k/b': b'b1'})
        plan = reader.plan_rollout(
            {'k/a': {'target': b'a2'}, 'k/b': {'target': b'b2'}},
            {},
            [(2, ['k/a', 'k/b'])],
        )
        self.assertEqual(plan, ((('k/a', 'target'), ('k/b', 'target')),))
        trigger = sqlite3.connect(self.path)
        try:
            trigger.execute(
                "CREATE TRIGGER fail_second BEFORE INSERT ON objects "
                "WHEN NEW.key = 'k/b' "
                "BEGIN SELECT RAISE(ABORT, 'injected window failure'); END"
            )
            trigger.commit()
            with self.assertRaises(sqlite3.DatabaseError):
                reader.advance_rollout(
                    1, {'k/a': ['current'], 'k/b': ['current']}
                )
        finally:
            trigger.execute('DROP TRIGGER IF EXISTS fail_second')
            trigger.commit()
            trigger.close()
        self.assertEqual(self.snapshot(), ({'k/a': b'a1', 'k/b': b'b1'}, 1))
        revision = reader.advance_rollout(
            1, {'k/a': ['current'], 'k/b': ['current']}
        )
        self.assertEqual(revision, 2)
        self.assertEqual(self.snapshot(), ({'k/a': b'a2', 'k/b': b'b2'}, 2))
        self.assertTrue(
            reader.finish_rollout({'k/a': ['target'], 'k/b': ['target']})
        )
        print('场景3 双键窗口触发器回滚后重试: revision=%d' % revision)


if __name__ == '__main__':
    unittest.main(verbosity=2)
