"""Runnable walkthrough: plan a rollout, report live phases, retry a blocked window."""

import asyncio
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

from batch_read import RollingCatalogReader, RolloutUnsafe

SPECS = {
    'edge/client': {'target': b'client-v2', 'bridge': b'client-br'},
    'edge/provider': {'target': b'provider-v2'},
    'edge/audit': {'target': b'audit-v2'},
}
COMPAT = {
    ('edge/client', 'edge/provider'): [
        ('current', 'current'),
        ('bridge', 'current'),
        ('bridge', 'target'),
        ('target', 'target'),
    ]
}
WINDOWS = [
    (1, ['edge/client', 'edge/audit']),
    (2, ['edge/client', 'edge/provider']),
    (3, ['edge/client']),
    (4, ['edge/audit']),
]


async def main():
    with TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        staging = tmp / 'staging'
        staging.mkdir()
        reader = RollingCatalogReader(
            tmp / 'catalog.sqlite',
            max_keys=4,
            retained_limit=1024,
            export_limit=1 << 20,
            staging_dir=staging,
        )
        reader.publish({
            'edge/client': b'client-v1',
            'edge/provider': b'provider-v1',
            'edge/audit': b'audit-v1',
        })

        # 1. Ask for a complete arrangement before touching any window.
        plan = reader.plan_rollout(SPECS, COMPAT, WINDOWS)
        print('计划:')
        for index, window in enumerate(plan, 1):
            print('  窗口 %d: %s' % (index, window))

        # 2. Publish window 1, reporting which phases really still run.
        running = {
            'edge/client': ['current'],
            'edge/provider': ['current'],
            'edge/audit': ['current'],
        }
        print('窗口1 版本:', reader.advance_rollout(1, running))

        # 3. Window 2 is blocked: an old client process is still on `current`.
        running_with_old_client = {
            'edge/client': ['current', 'bridge'],
            'edge/provider': ['current'],
            'edge/audit': ['current'],
        }
        try:
            reader.advance_rollout(2, running_with_old_client)
        except RolloutUnsafe as error:
            print(
                '窗口2 暂不能发布: %s=%s 与 %s=%s 不兼容'
                % (error.consumer, error.consumer_phase,
                   error.provider, error.provider_phase)
            )

        # Once the report shows the old client has loaded the bridge body,
        # the same window id and the fresh report are accepted.
        running_after_client_restart = {
            'edge/client': ['bridge'],
            'edge/provider': ['current'],
            'edge/audit': ['current'],
        }
        print(
            '窗口2 重试版本:',
            reader.advance_rollout(2, running_after_client_restart),
        )

        # 4. Finish the remaining windows and confirm convergence.
        print('窗口3 版本:', reader.advance_rollout(3, {
            'edge/client': ['bridge'],
            'edge/provider': ['target'],
            'edge/audit': ['current'],
        }))
        print('窗口4 版本:', reader.advance_rollout(4, {
            'edge/client': ['target'],
            'edge/provider': ['target'],
            'edge/audit': ['current'],
        }))
        print('结束安排:', reader.finish_rollout({
            'edge/client': ['target'],
            'edge/provider': ['target'],
            'edge/audit': ['target'],
        }))

        with sqlite3.connect(tmp / 'catalog.sqlite') as db:
            print('最终目录:', dict(db.execute('SELECT key, body FROM objects')))
        reader.close()


if __name__ == '__main__':
    asyncio.run(main())
