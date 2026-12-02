"""Contract and edge tests for ScopedCatalogReader.

Covers parameter/phase error classification, the shared receiving slot,
legacy registrations without exact intervals or with out-of-bounds records,
proof tampering/body substitution, I/O propagation with ticket reuse, and
multi-range install semantics (adjacency, gap isolation, single revision).
"""

import base64
import json
import os
import sqlite3
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from batch_read import (
    ImportFormatError,
    ReadFull,
    ScopeProofError,
    ScopedCatalogReader,
)


class ShortReader:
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


class GatedReader:
    """Block the first read until the observer releases the gate."""

    def __init__(self, data, started, gate):
        self._data = data
        self._pos = 0
        self._started = started
        self._gate = gate
        self._first = True

    def read(self, n):
        if self._first:
            self._first = False
            self._started.set()
            if not self._gate.wait(10):
                raise RuntimeError('observer never released the gate')
        if self._pos >= len(self._data):
            return b''
        out = self._data[self._pos:self._pos + min(n, 4096, len(self._data) - self._pos)]
        self._pos += len(out)
        return out


class ContractBase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.dir = Path(self._tmp.name)
        self.source_path = self.dir / 'source.sqlite'
        self.target_path = self.dir / 'target.sqlite'
        self.source_staging = self.dir / 'source-staging'
        self.target_staging = self.dir / 'target-staging'
        self.source_staging.mkdir()
        self.target_staging.mkdir()
        self.source = ScopedCatalogReader(
            self.source_path, max_keys=4, retained_limit=8 * 1024 * 1024,
            export_limit=256 * 1024 * 1024, staging_dir=self.source_staging,
        )
        self.addCleanup(self.source.close)
        self.target = ScopedCatalogReader(
            self.target_path, max_keys=4, retained_limit=8 * 1024 * 1024,
            export_limit=256 * 1024 * 1024, staging_dir=self.target_staging,
        )
        self.addCleanup(self.target.close)
        self.source.publish({
            'app/a': b'app-a',
            'app/need': b'app-need',
            'app/z': b'app-z',
            'cache/keep': b'cache-keep',
            'db/old': b'db-old',
        })
        self.export_id, self.source_rev = self.source.begin_export(
            'app/', 'db0'
        )
        self.checkpoint = self.source.export_checkpoint(self.export_id)
        self.app_file = self.dir / 'app.slice'
        self.db_file = self.dir / 'db.slice'
        self.app_proof = self.source.write_scope_slice(
            self.export_id, 'app/', 'app0', self.app_file
        )
        self.db_proof = self.source.write_scope_slice(
            self.export_id, 'db/', 'db0', self.db_file
        )
        self.app_bytes = self.app_file.read_bytes()
        self.db_bytes = self.db_file.read_bytes()
        self.ranges = [('app/', 'app0'), ('db/', 'db0')]

    def open_ticket(self, ranges=None, checkpoint=None):
        return self.target.open_scope_import(
            ranges or self.ranges, checkpoint or self.checkpoint
        )

    def good_parts(self, *, app_data=None, app_proof=None,
                  db_data=None, db_proof=None, ranges=None):
        ranges = ranges or self.ranges
        data_by_range = {
            ('app/', 'app0'): (app_data if app_data is not None else self.app_bytes,
                               app_proof if app_proof is not None else self.app_proof),
            ('db/', 'db0'): (db_data if db_data is not None else self.db_bytes,
                             db_proof if db_proof is not None else self.db_proof),
        }
        return [
            (start, stop, ShortReader(data_by_range[(start, stop)][0]),
             data_by_range[(start, stop)][1])
            for start, stop in ranges
        ]


class OpenValidationTests(ContractBase):
    async def test_range_arguments(self):
        ticket = self.open_ticket()
        self.target.drop_import(ticket)

        bad_ranges = [
            'app/',                       # string
            {'app/', 'app0'},             # set
            [],                           # zero ranges
            [('a/', 'a0')] * 9,           # nine ranges
            [('app/',)],                  # not a pair
            [('', 'z0')],                 # empty endpoint
            [('a' * 65, 'z')],            # endpoint too long
            [(1, 'z')],                   # non-string endpoint
            [('z/', 'a0')],               # start >= stop
            [('app/', 'app0'), ('app0', 'app1')],  # adjacent is fine below
        ]
        # The last entry is actually valid adjacency; remove it from bad.
        bad_ranges.pop()
        for bad in bad_ranges:
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    self.target.open_scope_import(bad, self.checkpoint)
        # Unsorted / overlapping combinations.
        with self.assertRaises(ValueError):
            self.target.open_scope_import(
                [('db/', 'db0'), ('app/', 'app0')], self.checkpoint
            )
        with self.assertRaises(ValueError):
            self.target.open_scope_import(
                [('app/', 'b'), ('app0', 'app1')], self.checkpoint
            )
        # Adjacent intervals are accepted.
        adj_cp = self.source.export_checkpoint(self.export_id)
        ticket = self.target.open_scope_import(
            [('app/', 'app0'), ('app0', 'app1')], adj_cp
        )
        self.assertTrue(ticket)
        self.target.drop_import(ticket)

    async def test_checkpoint_arguments_and_containment(self):
        good = self.checkpoint
        eid, rev, cs, ce, root = good
        bad_checkpoints = [
            ('only', 'four'),
            (123, rev, cs, ce, root),                 # bad export id type
            (eid, -1, cs, ce, root),                  # negative revision
            (eid, True, cs, ce, root),               # bool revision
            (eid, 2 ** 63, cs, ce, root),            # revision too high
            (eid, rev, '', ce, root),                # empty interval endpoint
            (eid, rev, 'a' * 65, ce, root),          # endpoint too long
            (eid, rev, 'z/', 'a0', root),            # reversed interval
            (eid, rev, cs, ce, 'A' * 64),           # uppercase root
            (eid, rev, cs, ce, 'g' * 64),           # non-hex root
            (eid, rev, cs, ce, root[:-1]),           # short root
        ]
        for bad in bad_checkpoints:
            with self.subTest(bad=bad[:2]):
                with self.assertRaises(ValueError):
                    self.target.open_scope_import(self.ranges, bad)
        # A range outside the trusted registration interval is refused.
        outside_cp = (eid, rev, 'app/', 'app0', root)
        with self.assertRaises(ValueError):
            self.target.open_scope_import(
                [('db/', 'db0')], outside_cp
            )
        # A checkpoint with a structurally valid but unrelated root is accepted
        # at fencing time (the caller attests the trusted channel); verification
        # later fails against the real proofs.
        fake_cp = (eid, rev, 'app/', 'db0', '0' * 64)
        ticket = self.target.open_scope_import(self.ranges, fake_cp)
        with self.assertRaises(ScopeProofError):
            self.target.stage_scope_import(ticket, self.good_parts())
        self.target.drop_import(ticket)

    async def test_shared_receiving_slot_with_single_import(self):
        # Scope ticket occupies the same slot as open_import.
        scope_ticket = self.open_ticket()
        with self.assertRaises(ReadFull):
            self.target.open_import('app/', 'app0')
        # The old single ticket path likewise blocks a scope ticket.
        self.target.drop_import(scope_ticket)
        single_ticket = self.target.open_import('app/', 'app0')
        with self.assertRaises(ReadFull):
            self.target.open_scope_import(self.ranges, self.checkpoint)
        # drop_import releases either kind.
        self.target.drop_import(single_ticket)
        again = self.open_ticket()
        self.assertTrue(again)
        # close() releases a live scope ticket and sweeps staging.
        self.target.close()
        self.assertEqual(os.listdir(self.target_staging), [])


class StageValidationTests(ContractBase):
    async def test_ticket_kind_and_lifecycle(self):
        with self.assertRaises(ValueError):
            self.target.stage_scope_import('unknown-ticket', [])
        single = self.target.open_import('app/', 'app0')
        with self.assertRaises(ValueError):
            self.target.stage_scope_import(single, [])
        self.target.drop_import(single)

        ticket = self.open_ticket()
        # The old single-stream API refuses a scope ticket.
        with self.assertRaises(ValueError):
            self.target.stage_import(
                ticket, ShortReader(self.app_bytes),
                self.export_id, self.source_rev, '0' * 64,
            )
        # Already-verified ticket refuses another group.
        self.target.stage_scope_import(ticket, self.good_parts())
        with self.assertRaises(ValueError):
            self.target.stage_scope_import(ticket, self.good_parts())
        revision, _decisions = self.target.install_import(ticket)
        self.assertGreaterEqual(revision, 1)

    async def test_part_shape_and_range_combinations(self):
        ticket = self.open_ticket()
        with self.assertRaises(ValueError):
            self.target.stage_scope_import(ticket, 'not-a-list')
        with self.assertRaises(ValueError):
            self.target.stage_scope_import(ticket, [('app/', 'app0')])  # arity
        with self.assertRaises(ValueError):
            self.target.stage_scope_import(ticket, [
                ('app/', 'app0', ShortReader(self.app_bytes), 'not-bytes'),
            ])
        with self.assertRaises(ValueError):
            self.target.stage_scope_import(ticket, [
                ('app/', '', ShortReader(self.app_bytes), self.app_proof),
                ('db/', 'db0', ShortReader(self.db_bytes), self.db_proof),
            ])

        # Unknown range combination.
        with self.assertRaises(ScopeProofError):
            self.target.stage_scope_import(ticket, [
                ('app/', 'app0', ShortReader(self.app_bytes), self.app_proof),
                ('zz/', 'zz0', ShortReader(self.db_bytes), self.db_proof),
            ])
        # Missing the db segment.
        with self.assertRaises(ScopeProofError):
            self.target.stage_scope_import(ticket, [
                ('app/', 'app0', ShortReader(self.app_bytes), self.app_proof),
            ])
        # Duplicate app segment.
        with self.assertRaises(ScopeProofError):
            self.target.stage_scope_import(ticket, [
                ('app/', 'app0', ShortReader(self.app_bytes), self.app_proof),
                ('app/', 'app0', ShortReader(self.app_bytes), self.app_proof),
                ('db/', 'db0', ShortReader(self.db_bytes), self.db_proof),
            ])
        # Oversized proof is an invalid proof artifact.
        with self.assertRaises(ScopeProofError):
            self.target.stage_scope_import(ticket, [
                ('app/', 'app0', ShortReader(self.app_bytes), b'p' * (48 * 1024 + 1)),
                ('db/', 'db0', ShortReader(self.db_bytes), self.db_proof),
            ])
        # Every failed group swept its staging; the ticket still verifies the
        # real group afterwards.
        self.assertEqual(os.listdir(self.target_staging), [])
        info = self.target.stage_scope_import(ticket, self.good_parts())
        self.assertEqual(info, (self.export_id, self.source_rev, 4))
        self.target.install_import(ticket)

    async def test_garbage_and_tampered_proof_rejected(self):
        ticket = self.open_ticket()
        with self.assertRaises(ScopeProofError):
            self.target.stage_scope_import(ticket, [
                ('app/', 'app0', ShortReader(self.app_bytes), b'not-a-proof'),
                ('db/', 'db0', ShortReader(self.db_bytes), self.db_proof),
            ])
        # Flip one byte inside the genuine proof.
        tampered_proof = bytearray(self.app_proof)
        tampered_proof[10] ^= 0xFF
        with self.assertRaises(ScopeProofError):
            self.target.stage_scope_import(ticket, [
                ('app/', 'app0', ShortReader(self.app_bytes), bytes(tampered_proof)),
                ('db/', 'db0', ShortReader(self.db_bytes), self.db_proof),
            ])
        self.assertEqual(os.listdir(self.target_staging), [])
        # Original ticket still accepts the genuine group.
        info = self.target.stage_scope_import(ticket, self.good_parts())
        self.assertEqual(info[2], 4)
        self.target.drop_import(ticket)

    async def test_swapped_body_with_original_proof_rejected(self):
        # Rebuild the app slice with one body byte changed, keep the original
        # proof (the relay's "换正文" attack).
        lines = self.app_bytes.splitlines(keepends=True)
        new_lines = [lines[0]]
        for line in lines[1:]:
            parsed = json.loads(line[:-1])
            key, blob = parsed
            body = bytearray(base64.b64decode(blob))
            body[0] ^= 0x01
            parsed[1] = base64.standard_b64encode(bytes(body)).decode('ascii')
            new_lines.append(
                json.dumps(parsed, ensure_ascii=True,
                           separators=(',', ':')).encode('ascii') + b'\n'
            )
        swapped = b''.join(new_lines)
        ticket = self.open_ticket()
        with self.assertRaises(ScopeProofError):
            self.target.stage_scope_import(ticket, [
                ('app/', 'app0', ShortReader(swapped), self.app_proof),
                ('db/', 'db0', ShortReader(self.db_bytes), self.db_proof),
            ])
        self.assertEqual(os.listdir(self.target_staging), [])
        # A malformed record/header line remains ImportFormatError, not
        # ScopeProofError; the same ticket stays usable afterwards.
        with self.assertRaises(ImportFormatError):
            self.target.stage_scope_import(ticket, [
                ('app/', 'app0', ShortReader(b'this is not json\n'), self.app_proof),
                ('db/', 'db0', ShortReader(self.db_bytes), self.db_proof),
            ])
        self.assertEqual(os.listdir(self.target_staging), [])
        info = self.target.stage_scope_import(ticket, self.good_parts())
        self.assertEqual(info[2], 4)
        self.target.drop_import(ticket)

    async def test_source_io_error_propagates_and_ticket_recovers(self):
        class FailingSource:
            def read(self, n):
                raise OSError('relay stream vanished')

        ticket = self.open_ticket()
        with self.assertRaises(OSError):
            self.target.stage_scope_import(ticket, [
                ('app/', 'app0', FailingSource(), self.app_proof),
                ('db/', 'db0', ShortReader(self.db_bytes), self.db_proof),
            ])
        self.assertEqual(os.listdir(self.target_staging), [])
        info = self.target.stage_scope_import(ticket, self.good_parts())
        self.assertEqual(info[2], 4)
        self.target.install_import(ticket)

    async def test_independent_connection_takes_write_lock_during_intake(self):
        started = threading.Event()
        gate = threading.Event()
        observed = {}
        observer_ready = threading.Event()

        def observer():
            observer_ready.set()
            started.wait(10)
            conn = sqlite3.connect(self.target_path, isolation_level=None,
                                   timeout=5)
            try:
                conn.execute('BEGIN IMMEDIATE')
                observed['revision'] = conn.execute(
                    "SELECT value FROM _catalog_meta WHERE name='revision'"
                ).fetchone()[0]
                conn.execute('ROLLBACK')
            finally:
                conn.close()
                gate.set()

        thread = threading.Thread(target=observer)
        thread.start()
        self.assertTrue(observer_ready.wait(10))
        ticket = self.open_ticket()
        gated_app = GatedReader(self.app_bytes, started, gate)
        try:
            info = self.target.stage_scope_import(ticket, [
                ('app/', 'app0', gated_app, self.app_proof),
                ('db/', 'db0', ShortReader(self.db_bytes), self.db_proof),
            ])
        finally:
            gate.set()
        thread.join(10)
        self.assertTrue(started.is_set())
        self.assertEqual(info[2], 4)
        # The observer saw the target revision unchanged and could take the
        # write lock while the scope stream was parked.
        with sqlite3.connect(self.target_path) as db:
            sql_rev = db.execute(
                "SELECT value FROM _catalog_meta WHERE name='revision'"
            ).fetchone()[0]
        self.assertEqual(observed['revision'], sql_rev)
        self.target.drop_import(ticket)


class SourceSideLegacyTests(ContractBase):
    async def test_legacy_registration_without_interval_rejected_by_scope_apis(self):
        # Simulate a registration row written by the pre-feature release:
        # the migrated columns exist but the captured interval is NULL.
        raw = sqlite3.connect(self.source_path)
        try:
            raw.execute(
                'UPDATE _exports SET range_start = NULL, range_stop = NULL '
                'WHERE export_id = ?',
                (self.export_id,),
            )
            raw.commit()
        finally:
            raw.close()

        with self.assertRaises(ValueError):
            self.source.export_checkpoint(self.export_id)
        legacy_slice = self.dir / 'legacy-slice.slice'
        with self.assertRaises(ValueError):
            self.source.write_scope_slice(
                self.export_id, 'app/', 'app0', legacy_slice
            )
        self.assertFalse(legacy_slice.exists())
        # Ordinary export delivery, confirmation and release keep working.
        legacy_dump = self.dir / 'legacy.dump'
        digest = self.source.write_export(self.export_id, legacy_dump)
        self.assertTrue(digest)
        self.source.confirm_export(self.export_id, digest)
        self.source.drop_export(self.export_id)
        with self.assertRaises(ValueError):
            self.source.export_checkpoint(self.export_id)

    async def test_registration_with_out_of_bounds_key_rejected(self):
        overlong = 'edge/' + ('é' * 200)  # 405 UTF-8 bytes
        self.assertGreater(len(overlong.encode('utf-8')), 256)
        with sqlite3.connect(self.source_path) as raw:
            raw.execute(
                'INSERT INTO objects(key, body) VALUES(?, ?)',
                (overlong, b'L'),
            )
            raw.commit()
        bad_id, bad_rev = self.source.begin_export('edge/', 'edge0')
        with self.assertRaises(ValueError):
            self.source.export_checkpoint(bad_id)
        bad_slice = self.dir / 'bad-slice.slice'
        with self.assertRaises(ValueError):
            self.source.write_scope_slice(bad_id, 'edge/', 'edge0', bad_slice)
        self.assertFalse(bad_slice.exists())
        # Ordinary export rules still handle the non-conforming registration.
        dump = self.dir / 'bad.dump'
        digest = self.source.write_export(bad_id, dump)
        self.assertEqual(digest, hashlib_sha256_file(dump))

    async def test_confirmed_and_unknown_registrations_refuse_scope(self):
        dump = self.dir / 'confirm.dump'
        digest = self.source.write_export(self.export_id, dump)
        self.source.confirm_export(self.export_id, digest)
        with self.assertRaises(ValueError):
            self.source.export_checkpoint(self.export_id)
        with self.assertRaises(ValueError):
            self.source.write_scope_slice(
                self.export_id, 'app/', 'app0', self.dir / 'x.slice'
            )
        with self.assertRaises(ValueError):
            self.source.export_checkpoint('export-does-not-exist')
        with self.assertRaises(ValueError):
            self.source.write_scope_slice(
                'export-does-not-exist', 'app/', 'app0', self.dir / 'x.slice'
            )

    async def test_slice_interval_must_be_contained_and_endpoints_bounded(self):
        # Registration interval is [app/, db0); stop 'db1' escapes it.
        with self.assertRaises(ValueError):
            self.source.write_scope_slice(
                self.export_id, 'app/', 'db1', self.dir / 'oob.slice'
            )
        with self.assertRaises(ValueError):
            self.source.write_scope_slice(
                self.export_id, 'a' * 65, 'z', self.dir / 'long-ep.slice'
            )

    async def test_slice_delivery_is_not_full_delivery(self):
        # The slice call returns a proof and writes a file but never records a
        # full-export digest, so confirmation still demands write_export.
        self.assertIsInstance(self.app_proof, bytes)
        self.assertLessEqual(len(self.app_proof), 48 * 1024)
        with sqlite3.connect(self.source_path) as db:
            last_digest = db.execute(
                'SELECT last_digest FROM _exports WHERE export_id = ?',
                (self.export_id,),
            ).fetchone()[0]
        self.assertIsNone(last_digest)
        with self.assertRaises(ValueError):
            self.source.confirm_export(self.export_id, '0' * 64)


class InstallSemanticsTests(ContractBase):
    async def test_adjacent_ranges_gap_isolation_and_single_bump(self):
        # Target state: a key at the adjacency boundary, a gap key and the
        # keys the source segments carry.
        self.target.publish({
            'app/a': b'target-app-a',
            'app0': b'boundary-key',       # belongs to the second range [app0, app1)
            'gap/keep': b'gap-body',       # between regions? actually after app0 range start...
            'db/old': b'target-db-old',
        })
        # Source registration interval broad enough for adjacent ranges.
        cp = self.source.export_checkpoint(self.export_id)
        # Build a dedicated source registration covering [app/, app1).
        wide_id, wide_rev = self.source.begin_export('app/', 'app1')
        wide_cp = self.source.export_checkpoint(wide_id)
        first_file = self.dir / 'adj-first.slice'
        second_file = self.dir / 'adj-second.slice'
        first_proof = self.source.write_scope_slice(
            wide_id, 'app/', 'app0', first_file
        )
        second_proof = self.source.write_scope_slice(
            wide_id, 'app0', 'app1', second_file
        )
        ranges = [('app/', 'app0'), ('app0', 'app1')]
        ticket = self.target.open_scope_import(ranges, wide_cp)
        info = self.target.stage_scope_import(ticket, [
            ('app/', 'app0', ShortReader(first_file.read_bytes()), first_proof),
            ('app0', 'app1', ShortReader(second_file.read_bytes()), second_proof),
        ])
        # First range source keys: app/a, app/need, app/z.  Second range
        # [app0, app1): the source has no key exactly named app0, so empty.
        self.assertEqual(info[2], 3)
        rev_before = self.target.revision
        revision, decisions = self.target.install_import(ticket)
        self.assertEqual(revision, rev_before + 1)  # one commit, one bump
        decision_map = dict(decisions)
        self.assertIn('app/a', decision_map)
        # The boundary key 'app0' is fenced by the SECOND (empty) range and is
        # absent from that slice, so it is removed by exhaustive verification.
        self.assertEqual(decision_map['app0'], 'removed')
        # gap/keep is outside both ranges and never enters decisions.
        self.assertNotIn('gap/keep', decision_map)
        with sqlite3.connect(self.target_path) as db:
            final = dict(db.execute('SELECT key, body FROM objects'))
        self.assertNotIn('app0', final)
        self.assertEqual(final['gap/keep'], b'gap-body')
        self.assertEqual(final['app/a'], b'app-a')
        # db/old is outside the adjacent ticket and stays exactly as published.
        self.assertEqual(final['db/old'], b'target-db-old')

    async def test_noop_install_does_not_bump_revision(self):
        # Make the target already equal to the verified source segment bodies.
        self.target.publish({
            'app/a': b'app-a',
            'app/need': b'app-need',
            'app/z': b'app-z',
            'db/old': b'db-old',
        })
        ticket = self.open_ticket()
        self.target.stage_scope_import(ticket, self.good_parts())
        rev_before = self.target.revision
        revision, decisions = self.target.install_import(ticket)
        self.assertEqual(revision, rev_before)
        self.assertTrue(all(status == 'unchanged'
                            for _key, status in decisions))
        self.assertEqual(os.listdir(self.target_staging), [])


def hashlib_sha256_file(path):
    import hashlib
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


if __name__ == '__main__':
    unittest.main(verbosity=2)
