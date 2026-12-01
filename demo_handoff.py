"""Runnable three-volume handoff example.

Seals a real export into three volumes, drops one, streams the recovered bytes
through the ordinary receiving API, then repairs the missing volume.
"""

import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory

from batch_read import ExportingCatalogReader, ImportingCatalogReader
from handoff_store import open_handoff, repair_handoff, seal_handoff


class FileSource:
    """One-pass source whose only surface is read(n)."""

    def __init__(self, path):
        self._stream = open(path, 'rb')

    def read(self, n):
        return self._stream.read(min(n, 4096))

    def close(self):
        self._stream.close()


async def main():
    with TemporaryDirectory() as tmp:
        tmp = Path(tmp)

        # Produce a real catalog-v1 export.
        source_db = tmp / 'source.sqlite'
        writer = ExportingCatalogReader(
            source_db, max_keys=4, retained_limit=1024,
            export_limit=1 << 20,
        )
        writer.publish({'edge/a': b'aaa', 'edge/b': b'bbbb', 'edge/c': b'cc'})
        export_id, revision = writer.begin_export('edge/', 'edge0')
        dump = tmp / 'edge.dump'
        digest = writer.write_export(export_id, dump)
        writer.close()

        # Seal the export into three volumes.
        volumes = []
        for index in range(3):
            directory = tmp / ('volume-%d' % index)
            directory.mkdir()
            volumes.append(directory)
        source = FileSource(dump)
        try:
            manifest = seal_handoff(
                volumes, source,
                export_id=export_id, source_revision=revision, sha256=digest,
            )
        finally:
            source.close()
        print('manifest bytes:', len(manifest))

        # Volume 1 is lost in transit.
        lost = volumes[1] / 'catalog.handoff'
        lost.unlink()

        # The receiver streams the recovered bytes straight into stage_import.
        staging = tmp / 'staging'
        staging.mkdir()
        target = ImportingCatalogReader(
            tmp / 'target.sqlite', max_keys=4, retained_limit=1024,
            export_limit=1 << 20, staging_dir=staging,
        )
        ticket = target.open_import('edge/', 'edge0')
        with open_handoff(volumes, manifest, sha256=digest) as reader:
            print('bad volumes:', reader.bad_volumes)
            target.stage_import(ticket, reader, export_id, revision, digest)
        revision, decisions = target.install_import(ticket)
        print('installed at revision', revision, decisions)
        target.close()

        # Ops prepares a fresh directory for the lost volume, then repairs it.
        print('repair:', repair_handoff(volumes, manifest, 1, sha256=digest))

        # A later handoff may lose a different volume; the same manifest works.
        (volumes[2] / 'catalog.handoff').unlink()
        with open_handoff(volumes, manifest, sha256=digest) as reader:
            print('bad volumes now:', reader.bad_volumes)
            total = 0
            while reader.read(64 * 1024):
                total += 1
        print('recovered stream read again, chunks:', total)


asyncio.run(main())
