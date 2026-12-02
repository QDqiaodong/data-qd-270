"""Batch concurrent cache-free reads against a keyed backend.

``BatchReader`` batches independent single-key callers.  ``CatalogBatchReader``
adds multi-key read groups that keep a consistent view while the same local
catalog keeps accepting publishes.  ``ExportingCatalogReader`` additionally
registers durable key-range exports, streams them to takeover processes, and
retires confirmed keys from the live catalog.
"""

import asyncio
import base64
import binascii
import hashlib
import hmac
import json
import os
import sqlite3
import tempfile
from collections import OrderedDict
from contextlib import closing

MAX_GROUP_KEYS = 32
MAX_GROUPS = 64
MAX_PUBLISH_KEYS = 128
MAX_BODY_BYTES = 64 * 1024
MAX_CATALOG_KEYS = 4096
MAX_RETAINED_BYTES = 8 * 1024 * 1024
MAX_EXPORTS = 16
MAX_EXPORT_BYTES = 256 * 1024 * 1024
MAX_RETIRE_KEYS = 128
_EXPORT_PAGE = 64
_LOCK_TIMEOUT_SECONDS = 0.1
MAX_IMPORT_KEY_BYTES = 256
MAX_IMPORT_SOURCE_ID_BYTES = 128
MAX_IMPORT_RECORDS = 4096
MAX_IMPORT_LINE_BYTES = 90 * 1024
MAX_IMPORT_READ_BYTES = 128 * 1024
MAX_IMPORT_REVISION = 2 ** 63 - 1
_IMPORT_STAGING_HEADROOM = 16 * 1024 * 1024

# Scoped (multi-region) handover limits.  The new interval endpoints are
# shorter than catalog keys; every captured key still follows the receiving
# key/body limits above.
MAX_SCOPE_RANGES = 8
MAX_SCOPE_ENDPOINT_BYTES = 64
MAX_SCOPE_PROOF_BYTES = 48 * 1024
SCOPE_CHECKPOINT_FORMAT = 'scoped-catalog-checkpoint-v1'
SCOPE_PROOF_FORMAT = 'scoped-catalog-proof-v1'


class ReadFull(Exception):
    """Raised when too many read groups or export registrations are outstanding."""


class ExportFull(Exception):
    """Raised when an export registration would exceed the byte budget."""

    def __init__(self, required_bytes, limit):
        self.required_bytes = required_bytes
        self.limit = limit
        super().__init__(
            'export would retain %d bytes, limit is %d' % (required_bytes, limit)
        )


class ExportDigestMismatch(Exception):
    """Raised when a confirmation digest does not match the delivered file."""


class RetentionFull(Exception):
    """Raised when a publish would retain more old bodies than allowed."""

    def __init__(self, required_bytes, limit):
        self.required_bytes = required_bytes
        self.limit = limit
        super().__init__(
            'publish would retain %d bytes, limit is %d' % (required_bytes, limit)
        )


class ImportFormatError(Exception):
    """Raised when a handover stream violates the catalog-v1 wire format."""


class ImportDigestMismatch(Exception):
    """Raised when a fully read handover stream fails its SHA-256 check."""


class ScopeProofError(Exception):
    """Raised when a scoped slice fails verification against the trusted checkpoint.

    This covers wrong range combinations, identity mismatch, missing segments
    or records, substituted bodies, and proofs that do not reconstruct the
    checkpoint commitment.  Wire-format violations still raise
    :class:`ImportFormatError`.
    """


class ImportCapacity(Exception):
    """Raised when an install would grow the catalog past the key ceiling."""

    def __init__(self, required_keys, limit):
        self.required_keys = required_keys
        self.limit = limit
        super().__init__(
            'install would hold %d keys, limit is %d' % (required_keys, limit)
        )


class RolloutNoPlan(Exception):
    """Raised when no complete maintenance-window arrangement exists."""


class RolloutUnsafe(Exception):
    """Raised when still-running phases would make a planned window unsafe."""

    def __init__(self, window, consumer, provider, consumer_phase, provider_phase):
        self.window = window
        self.consumer = consumer
        self.provider = provider
        self.consumer_phase = consumer_phase
        self.provider_phase = provider_phase
        super().__init__(
            'window %s unsafe: %r=%r cannot run with %r=%r'
            % (window, consumer, consumer_phase, provider, provider_phase)
        )


class RolloutProtected(Exception):
    """Raised when an ordinary write would change an active rollout key."""

    def __init__(self, keys):
        self.keys = tuple(sorted(keys))
        super().__init__(
            'active rollout protects keys: %r' % (self.keys,)
        )


class BatchReader:
    def __init__(self, fetch, *, max_keys):
        if type(max_keys) is not int or max_keys < 1:
            raise ValueError('max_keys must be a positive integer')
        self._fetch = fetch
        self._limit = max_keys
        self._loop = asyncio.get_running_loop()
        self._waiting = OrderedDict()

    def _require_loop(self):
        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError('use the reader from its original event loop')

    def submit(self, key):
        self._require_loop()
        if not isinstance(key, str) or not key:
            raise ValueError('key must be a nonempty string')
        ticket = self._loop.create_future()
        self._waiting.setdefault(key, []).append(ticket)
        return ticket

    def dispatch(self):
        """Send at most max_keys distinct live keys and complete their callers."""
        self._require_loop()
        selected = {}
        while self._waiting and len(selected) < self._limit:
            key, pending = self._waiting.popitem(last=False)
            tickets = [ticket for ticket in pending if not ticket.done()]
            if tickets:
                selected[key] = tickets
        keys = tuple(selected)
        if not keys:
            return keys
        try:
            values = self._fetch(keys)
            if not isinstance(values, dict) or any(key not in selected for key in values):
                raise ValueError('backend returned an invalid key mapping')
            if any(not isinstance(value, bytes) for value in values.values()):
                raise ValueError('backend returned a non-bytes value')
        except Exception as error:
            for tickets in selected.values():
                for ticket in tickets:
                    if not ticket.done():
                        ticket.set_exception(error)
        else:
            for key, tickets in selected.items():
                for ticket in tickets:
                    if not ticket.done():
                        ticket.set_result(values.get(key))
        return keys


class SQLiteCatalog:
    def __init__(self, path):
        self._path = path
        with closing(sqlite3.connect(path)) as db, db:
            db.execute('CREATE TABLE IF NOT EXISTS objects (key TEXT PRIMARY KEY, body BLOB NOT NULL)')

    def put(self, key, body):
        if not isinstance(key, str) or not key or not isinstance(body, bytes):
            raise ValueError('expected a string key and bytes body')
        with closing(sqlite3.connect(self._path)) as db, db:
            db.execute('INSERT OR REPLACE INTO objects VALUES (?, ?)', (key, body))

    def fetch(self, keys):
        if not keys:
            return {}
        placeholders = ','.join('?' for _ in keys)
        with closing(sqlite3.connect(self._path)) as db:
            return dict(db.execute(f'SELECT key, body FROM objects WHERE key IN ({placeholders})', keys))


class _ReadGroup:
    """One submitted multi-key read bound to a catalog revision."""

    __slots__ = ('future', 'revision', 'keys', 'demands', 'claimed', 'values')

    def __init__(self, future, revision, keys, demands):
        self.future = future
        self.revision = revision
        self.keys = keys
        self.demands = demands
        self.claimed = set()
        self.values = {}

    def live(self):
        return not self.future.done()

    def unsettled(self):
        return [key for key in self.keys if key not in self.claimed]

    def complete_if_ready(self):
        if self.live() and len(self.values) == len(self.keys):
            self.future.set_result(tuple(self.values[key] for key in self.keys))


def _reject_bool(value, name, minimum, maximum):
    if type(value) is not int or value < minimum or value > maximum:
        raise ValueError('%s must be an integer in [%d, %d]' % (name, minimum, maximum))


class CatalogBatchReader:
    """Coordinate multi-key reads and publishes against one SQLite catalog.

    A read group binds to the publish revision current when it is submitted.
    Bodies superseded while a group still needs them stay readable for that
    group (and are charged to ``retained_bytes``) until every group that
    still needs them claims, drops, or fails.
    """

    def __init__(self, path, *, max_keys, retained_limit):
        _reject_bool(max_keys, 'max_keys', 1, MAX_GROUP_KEYS)
        _reject_bool(retained_limit, 'retained_limit', 0, MAX_RETAINED_BYTES)
        self._path = path
        self._max_keys = max_keys
        self._retained_limit = retained_limit
        self._loop = asyncio.get_running_loop()
        self._groups = []
        self._closed = False
        self._revision = self._open_catalog()

    # -- lifecycle -------------------------------------------------------

    def _connect(self, timeout=5.0):
        return sqlite3.connect(str(self._path), timeout=timeout, isolation_level=None)

    def _open_catalog(self):
        db = self._connect()
        try:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute(
                'CREATE TABLE IF NOT EXISTS objects '
                '(key TEXT PRIMARY KEY, body BLOB NOT NULL)'
            )
            db.execute(
                'CREATE TABLE IF NOT EXISTS _catalog_meta '
                '(name TEXT PRIMARY KEY, value INTEGER NOT NULL)'
            )
            db.execute(
                'CREATE TABLE IF NOT EXISTS _versions ('
                'uid INTEGER PRIMARY KEY, '
                'key TEXT NOT NULL, body BLOB NOT NULL, '
                'start_rev INTEGER NOT NULL, end_rev INTEGER, '
                'body_len INTEGER NOT NULL)'
            )
            db.execute(
                'CREATE INDEX IF NOT EXISTS _versions_key '
                'ON _versions(key, end_rev)'
            )
            # Append-only incarnation identities.  Rows are never deleted and
            # uids are never reused, so export registrations can tell a
            # delete/recreate or change/restore cycle apart from the body
            # captured at registration time, even across process restarts.
            db.execute(
                'CREATE TABLE IF NOT EXISTS _incarnations ('
                'uid INTEGER PRIMARY KEY AUTOINCREMENT, '
                'key TEXT NOT NULL, body BLOB NOT NULL, '
                'body_len INTEGER NOT NULL)'
            )
            db.execute('BEGIN IMMEDIATE')
            row = db.execute(
                "SELECT value FROM _catalog_meta WHERE name='revision'"
            ).fetchone()
            if row is None:
                revision = 0
                db.execute(
                    "INSERT INTO _catalog_meta(name, value) VALUES('revision', 0)"
                )
            else:
                revision = int(row[0])
            # A fresh process has no live groups; record or refresh a current
            # incarnation for every durable `objects` row.  Historical rows
            # are left alone so a reader still using this path is unaffected.
            # Only keys are fetched, in bounded pages, and every body
            # comparison or copy happens inside SQLite.
            key_rows = db.execute(
                'SELECT key FROM objects ORDER BY key'
            ).fetchall()
            all_keys = [key for (key,) in key_rows]
            for offset in range(0, len(all_keys), _EXPORT_PAGE):
                page = all_keys[offset:offset + _EXPORT_PAGE]
                placeholders = ','.join('?' for _ in page)
                mismatched = db.execute(
                    'SELECT o.key, v.uid FROM objects o '
                    'LEFT JOIN _versions v ON v.key = o.key AND v.end_rev IS NULL '
                    'WHERE o.key IN (%s) '
                    'AND (v.uid IS NULL OR v.body != o.body)' % placeholders,
                    tuple(page),
                ).fetchall()
                for key, uid in mismatched:
                    if uid is not None:
                        db.execute(
                            'UPDATE _versions SET end_rev = ? WHERE uid = ?',
                            (revision, uid),
                        )
                    self._mint_from_object(db, key, revision)
            db.execute('COMMIT')
            return revision
        except Exception:
            try:
                db.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            db.close()

    def _require_active(self):
        if self._closed:
            raise RuntimeError('reader is closed')
        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError('use the reader from its original event loop')

    def close(self):
        if self._closed:
            return
        self._closed = True
        for group in self._groups:
            if not group.future.done():
                group.future.cancel()
        self._groups.clear()

    # -- read groups -----------------------------------------------------

    def submit(self, keys):
        self._require_active()
        if not isinstance(keys, (list, tuple)):
            raise ValueError('keys must be a list or tuple')
        keys = tuple(keys)
        if not 1 <= len(keys) <= MAX_GROUP_KEYS:
            raise ValueError('keys must contain between 1 and %d keys' % MAX_GROUP_KEYS)
        if any(not isinstance(key, str) or not key for key in keys):
            raise ValueError('keys must be nonempty strings')
        if len(set(keys)) != len(keys):
            raise ValueError('keys must be distinct')

        self._groups = [group for group in self._groups if group.live()]
        if len(self._groups) >= MAX_GROUPS:
            raise ReadFull('too many outstanding read groups')

        demands = self._resolve_demands(keys)
        future = self._loop.create_future()
        self._groups.append(
            _ReadGroup(future, self._revision, keys, demands)
        )
        return future

    def _resolve_demands(self, keys):
        """Map each key to the incarnation that supplies the current view."""
        placeholders = ','.join('?' for _ in keys)
        db = self._connect()
        try:
            rows = db.execute(
                'SELECT o.key, o.body, v.uid, v.body FROM objects o '
                'LEFT JOIN _versions v ON v.key = o.key AND v.end_rev IS NULL '
                'WHERE o.key IN (%s) ' % placeholders,
                keys,
            ).fetchall()
            uids = {}
            repairs = []
            for key, body, uid, version_body in rows:
                if uid is None or version_body != body:
                    repairs.append((key, uid, body))
                else:
                    uids[key] = uid
            if repairs:
                db.execute('BEGIN IMMEDIATE')
                for key, uid, row_body in repairs:
                    current = db.execute(
                        'SELECT body FROM objects WHERE key = ?', (key,)
                    ).fetchone()
                    if current is None:
                        if uid is not None:
                            db.execute(
                                'UPDATE _versions SET end_rev = ? WHERE uid = ?',
                                (self._revision, uid),
                            )
                        continue
                    if uid is not None:
                        db.execute(
                            'UPDATE _versions SET end_rev = ? WHERE uid = ?',
                            (self._revision, uid),
                        )
                    uids[key] = self._mint_incarnation(db, key, current[0])
                db.execute('COMMIT')
            return {key: uids.get(key) for key in keys}
        finally:
            db.close()

    def _live_groups(self):
        return [group for group in self._groups if group.live()]

    def _next_work_revision(self, groups):
        revisions = [
            group.revision for group in groups if group.unsettled()
        ]
        return min(revisions) if revisions else None

    def dispatch(self):
        self._require_active()
        groups = self._live_groups()
        revision = self._next_work_revision(groups)
        if revision is None:
            return None

        same_revision = [
            group for group in groups
            if group.revision == revision and group.unsettled()
        ]
        selected = []
        selected_set = set()
        for group in same_revision:
            for key in group.keys:
                if key in group.claimed or key in selected_set:
                    continue
                if len(selected) >= self._max_keys:
                    break
                selected.append(key)
                selected_set.add(key)
            if len(selected) >= self._max_keys:
                break
        if not selected:
            return None

        participants = [
            group for group in same_revision
            if any(key in selected_set for key in group.unsettled())
        ]
        demand_uids = {}
        for group in participants:
            for key in group.unsettled():
                if key in selected_set:
                    demand_uids[key] = group.demands[key]

        keys = tuple(selected)
        try:
            lookup = {}
            needed = [uid for uid in demand_uids.values() if uid is not None]
            if needed:
                placeholders = ','.join('?' for _ in needed)
                db = self._connect()
                try:
                    rows = db.execute(
                        'SELECT uid, body FROM _versions '
                        'WHERE uid IN (%s)' % placeholders, needed
                    ).fetchall()
                finally:
                    db.close()
                lookup = {uid: body for uid, body in rows}
                if any(uid not in lookup for uid in needed):
                    raise ValueError('catalog lost a retained body')
            bodies = {
                key: (None if uid is None else lookup[uid])
                for key, uid in demand_uids.items()
            }
        except Exception as error:
            for group in participants:
                if group.live():
                    group.future.set_exception(error)
            return revision, keys

        for group in participants:
            for key in group.unsettled():
                if key in selected_set:
                    group.claimed.add(key)
                    group.values[key] = bodies[key]
            group.complete_if_ready()
        return revision, keys

    # -- publishing ------------------------------------------------------

    def _unclaimed_uids(self):
        uids = set()
        for group in self._live_groups():
            for key in group.unsettled():
                uid = group.demands[key]
                if uid is not None:
                    uids.add(uid)
        return uids

    def _retained_for(self, db, uids):
        if not uids:
            return 0
        placeholders = ','.join('?' for _ in uids)
        rows = db.execute(
            'SELECT uid, body_len, end_rev FROM _versions '
            'WHERE uid IN (%s)' % placeholders, tuple(uids)
        ).fetchall()
        return sum(body_len for _, body_len, end in rows if end is not None)

    def _reclaim_ended(self, db, demanded):
        """Drop superseded versions that no live read group still needs."""
        if demanded:
            placeholders = ','.join('?' for _ in demanded)
            db.execute(
                'DELETE FROM _versions WHERE end_rev IS NOT NULL '
                'AND uid NOT IN (%s)' % placeholders,
                tuple(demanded),
            )
        else:
            db.execute('DELETE FROM _versions WHERE end_rev IS NOT NULL')

    def _mint_incarnation(self, db, key, body, start_rev=None):
        """Allocate an incarnation identity for a newly published body.

        Databases that predate export support keep using auto-allocated
        ``_versions`` uids; export-enabled databases additionally record an
        append-only, never-reused identity in ``_incarnations`` and share the
        same uid with ``_versions``.
        """
        if start_rev is None:
            start_rev = self._revision
        has_incarnations = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='_incarnations'"
        ).fetchone()
        if has_incarnations is None:
            cursor = db.execute(
                'INSERT INTO _versions'
                '(key, body, start_rev, end_rev, body_len) '
                'VALUES(?, ?, ?, NULL, ?)',
                (key, body, start_rev, len(body)),
            )
            return cursor.lastrowid
        cursor = db.execute(
            'INSERT INTO _incarnations(key, body, body_len) VALUES(?, ?, ?)',
            (key, body, len(body)),
        )
        new_uid = cursor.lastrowid
        # Keep the autoincrement high-water mark ahead of every uid ever
        # issued, including ones whose `_versions` row was later reclaimed,
        # so an incarnation uid can never be reused for another body.
        watermark = db.execute(
            "SELECT seq FROM sqlite_sequence WHERE name='_incarnations'"
        ).fetchone()
        if watermark is None or int(watermark[0]) < new_uid:
            db.execute(
                "INSERT OR REPLACE INTO sqlite_sequence(name, seq) "
                "VALUES('_incarnations', ?)",
                (new_uid,),
            )
        db.execute(
            'INSERT INTO _versions'
            '(uid, key, body, start_rev, end_rev, body_len) '
            'VALUES(?, ?, ?, ?, NULL, ?)',
            (new_uid, key, body, start_rev, len(body)),
        )
        return new_uid

    def _mint_from_object(self, db, key, start_rev):
        """Mint an incarnation using the body already stored in ``objects``.

        The body moves only between SQLite tables in C space, so bulk repair
        never has to materialize thousands of bodies inside Python.
        """
        has_incarnations = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='_incarnations'"
        ).fetchone()
        if has_incarnations is None:
            cursor = db.execute(
                'INSERT INTO _versions'
                '(key, body, start_rev, end_rev, body_len) '
                'SELECT key, body, ?, NULL, length(body) FROM objects '
                'WHERE key = ?',
                (start_rev, key),
            )
            return cursor.lastrowid
        cursor = db.execute(
            'INSERT INTO _incarnations(key, body, body_len) '
            'SELECT key, body, length(body) FROM objects WHERE key = ?',
            (key,),
        )
        new_uid = cursor.lastrowid
        watermark = db.execute(
            "SELECT seq FROM sqlite_sequence WHERE name='_incarnations'"
        ).fetchone()
        if watermark is None or int(watermark[0]) < new_uid:
            db.execute(
                "INSERT OR REPLACE INTO sqlite_sequence(name, seq) "
                "VALUES('_incarnations', ?)",
                (new_uid,),
            )
        db.execute(
            'INSERT INTO _versions'
            '(uid, key, body, start_rev, end_rev, body_len) '
            'SELECT ?, key, body, ?, NULL, length(body) FROM objects '
            'WHERE key = ?',
            (new_uid, start_rev, key),
        )
        return new_uid

    def _mint_many_from_objects(self, db, key_subselect_sql, params, start_rev):
        """Mint current incarnations for many ``objects`` rows in pure SQL.

        ``key_subselect_sql`` yields the keys to mint.  Bodies never leave
        SQLite, so a full-capacity bulk install stays bounded in Python
        memory.  The append-only ``_incarnations`` table (when present) keeps
        allocating never-reused AUTOINCREMENT uids shared with ``_versions``.
        """
        has_incarnations = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='_incarnations'"
        ).fetchone()
        if has_incarnations is None:
            db.execute(
                'INSERT INTO _versions'
                '(key, body, start_rev, end_rev, body_len) '
                'SELECT key, body, ?, NULL, length(body) FROM objects '
                'WHERE key IN (%s)' % key_subselect_sql,
                (start_rev, *params),
            )
            return
        previous_max = db.execute(
            'SELECT COALESCE(MAX(uid), 0) FROM _incarnations'
        ).fetchone()[0]
        db.execute(
            'INSERT INTO _incarnations(key, body, body_len) '
            'SELECT key, body, length(body) FROM objects '
            'WHERE key IN (%s)' % key_subselect_sql,
            tuple(params),
        )
        # Every row inserted above got a uid above the previous high-water
        # mark; refresh the mark so the uid can never be reused.
        max_uid = db.execute(
            'SELECT COALESCE(MAX(uid), 0) FROM _incarnations'
        ).fetchone()[0]
        db.execute(
            "INSERT OR REPLACE INTO sqlite_sequence(name, seq) "
            "VALUES('_incarnations', ?)",
            (max_uid,),
        )
        # Only the rows just allocated (uid above the old mark) become the
        # new current versions; older incarnations of the same keys stay
        # historical.
        db.execute(
            'INSERT INTO _versions'
            '(uid, key, body, start_rev, end_rev, body_len) '
            'SELECT uid, key, body, ?, NULL, body_len FROM _incarnations '
            'WHERE uid > ? AND key IN (%s)' % key_subselect_sql,
            (start_rev, previous_max, *params),
        )

    def _repair_current(self, db, keys):
        """Ensure each live key has a current, body-matching version row.

        Keys are handled in small pages and BLOB comparison happens inside
        SQLite, so a repair over the whole catalog stays bounded in memory.
        """
        if not keys:
            return
        for offset in range(0, len(keys), _EXPORT_PAGE):
            page = keys[offset:offset + _EXPORT_PAGE]
            placeholders = ','.join('?' for _ in page)
            mismatched = db.execute(
                'SELECT o.key, v.uid FROM objects o '
                'LEFT JOIN _versions v ON v.key = o.key AND v.end_rev IS NULL '
                'WHERE o.key IN (%s) '
                'AND (v.uid IS NULL OR v.body != o.body)' % placeholders,
                tuple(page),
            ).fetchall()
            for key, uid in mismatched:
                if uid is not None:
                    db.execute(
                        'UPDATE _versions SET end_rev = ? WHERE uid = ?',
                        (self._revision, uid),
                    )
                self._mint_from_object(db, key, self._revision)

    @property
    def retained_bytes(self):
        self._require_active()
        db = self._connect()
        try:
            return self._retained_for(db, self._unclaimed_uids())
        finally:
            db.close()

    @property
    def revision(self):
        return self._revision

    def publish(self, changes):
        self._require_active()
        self._validate_changes(changes)
        new_revision, effective = self._publish_locked(changes)
        self._revision = new_revision
        if effective:
            self._note_published(effective.keys())
        return new_revision

    @staticmethod
    def _validate_changes(changes):
        if not isinstance(changes, dict):
            raise ValueError('changes must be a dict')
        if not 1 <= len(changes) <= MAX_PUBLISH_KEYS:
            raise ValueError('changes must contain between 1 and %d keys' % MAX_PUBLISH_KEYS)
        for key, body in changes.items():
            if not isinstance(key, str) or not key:
                raise ValueError('changes keys must be nonempty strings')
            if body is not None:
                if not isinstance(body, bytes):
                    raise ValueError('change bodies must be bytes or None')
                if len(body) > MAX_BODY_BYTES:
                    raise ValueError('change body exceeds %d bytes' % MAX_BODY_BYTES)

    def _publish_locked(self, changes, *, protected=None):
        """Commit ``changes`` in one transaction, honoring ``protected`` keys.

        ``protected`` defaults to the keys an active rollout protects; an
        explicit empty set lets the rollout publish its own window.  Returns
        ``(new_revision, effective)`` without updating the in-memory revision;
        callers do that only after the commit succeeds.
        """
        if protected is None:
            protected = self._protected_rollout_keys()
        protected = set(protected)
        new_revision = self._revision + 1
        db = self._connect(timeout=_LOCK_TIMEOUT_SECONDS)
        try:
            db.execute('BEGIN IMMEDIATE')
            current = {
                key: body
                for key, body in db.execute(
                    'SELECT key, body FROM objects WHERE key IN (%s)'
                    % ','.join('?' for _ in changes),
                    tuple(changes),
                )
            }
            # Decide which entries really replace or remove a live body.
            effective = {}
            for key, body in changes.items():
                old = current.get(key)
                if body is None:
                    if old is not None:
                        effective[key] = None
                elif old != body:
                    effective[key] = body
            # An ordinary write that really changes a rollout key is refused
            # inside this same transaction, before any mutation.
            self._check_protected(db, changes, protected, current)

            inserts = sum(
                1 for key, body in effective.items()
                if body is not None and key not in current
            )
            count = db.execute('SELECT COUNT(*) FROM objects').fetchone()[0]
            if count + inserts > MAX_CATALOG_KEYS:
                raise ValueError('catalog would exceed %d keys' % MAX_CATALOG_KEYS)

            demanded = self._unclaimed_uids()
            predicted = self._retained_for(db, demanded)
            current_versions = {}
            if effective:
                rows = db.execute(
                    'SELECT o.key, v.uid, v.body_len FROM objects o '
                    'JOIN _versions v ON v.key = o.key AND v.end_rev IS NULL '
                    'WHERE o.key IN (%s)' % ','.join('?' for _ in effective),
                    tuple(effective),
                ).fetchall()
                current_versions = {key: (uid, length) for key, uid, length in rows}
                for uid, length in current_versions.values():
                    if uid in demanded:
                        predicted += length
            if predicted > self._retained_limit:
                raise RetentionFull(predicted, self._retained_limit)

            for key, body in effective.items():
                version = current_versions.get(key)
                if version is not None:
                    db.execute(
                        'UPDATE _versions SET end_rev = ? WHERE uid = ?',
                        (new_revision, version[0]),
                    )
                if body is None:
                    db.execute('DELETE FROM objects WHERE key = ?', (key,))
                else:
                    db.execute(
                        'INSERT OR REPLACE INTO objects VALUES(?, ?)',
                        (key, body),
                    )
                    self._mint_incarnation(db, key, body, new_revision)
            # No future group can bind to a superseded incarnation, so any
            # ended version that no live group still needs can be reclaimed.
            self._reclaim_ended(db, demanded)
            db.execute(
                "UPDATE _catalog_meta SET value = ? WHERE name = 'revision'",
                (new_revision,),
            )
            db.execute('COMMIT')
        except Exception:
            try:
                db.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            db.close()
        return new_revision, effective

    def _protected_rollout_keys(self):
        """Keys an active rollout protects from ordinary writes, if any."""
        return frozenset()

    def _check_protected(self, db, changes, protected, current=None):
        """Raise if a real write would touch a protected rollout key.

        Runs inside the caller's transaction, before any mutation.  Only
        entries that actually change the live catalog count, so an identical
        re-publish of a protected body stays a no-op.  ``current`` may carry
        an already-read snapshot of the live bodies for these keys.
        """
        protected = set(protected)
        if not protected:
            return
        candidates = [key for key in changes if key in protected]
        if not candidates:
            return
        if current is None:
            placeholders = ','.join('?' for _ in candidates)
            current = dict(
                db.execute(
                    'SELECT key, body FROM objects WHERE key IN (%s)'
                    % placeholders,
                    tuple(candidates),
                ).fetchall()
            )
        changed = []
        for key in candidates:
            old = current.get(key)
            body = changes[key]
            if body is None:
                if old is not None:
                    changed.append(key)
            elif old != body:
                changed.append(key)
        if changed:
            raise RolloutProtected(changed)

    def _note_published(self, keys):
        """Hook: these keys experienced a real catalog write at this revision.

        The base reader has nothing to remember; the importing subclass uses
        the record to distinguish local changes made after an import range was
        fenced off from keys that merely look the same again.
        """


class ExportingCatalogReader(CatalogBatchReader):
    """Catalog reader with durable, takeover-process export registrations.

    An export snapshots the bodies currently published in a key range.  Each
    captured body is stored once per version incarnation (shared across
    registrations that reference the same incarnation) and charged separately
    from the read-group ``retained_bytes`` budget.  After the takeover process
    confirms a delivered file, the captured keys become eligible for one-shot
    retirement from the live catalog.
    """

    def __init__(self, path, *, max_keys, retained_limit, export_limit):
        _reject_bool(export_limit, 'export_limit', 0, MAX_EXPORT_BYTES)
        super().__init__(
            path, max_keys=max_keys, retained_limit=retained_limit
        )
        self._export_limit = export_limit
        self._open_export_tables()

    def _open_export_tables(self):
        db = self._connect()
        try:
            db.execute(
                'CREATE TABLE IF NOT EXISTS _exports ('
                'export_id TEXT PRIMARY KEY, revision INTEGER NOT NULL, '
                'confirmed INTEGER NOT NULL, last_digest TEXT, '
                'range_start TEXT, range_stop TEXT)'
            )
            # Databases created by the earlier release lack the exact captured
            # interval columns.  Existing registration rows stay NULL: the
            # ordinary export/delivery/confirmation/retirement flow keeps
            # working, while the scoped commitment and slice APIs reject them
            # with ValueError.
            export_columns = {
                row[1] for row in db.execute('PRAGMA table_info(_exports)')
            }
            if 'range_start' not in export_columns:
                db.execute(
                    'ALTER TABLE _exports ADD COLUMN range_start TEXT'
                )
            if 'range_stop' not in export_columns:
                db.execute(
                    'ALTER TABLE _exports ADD COLUMN range_stop TEXT'
                )
            db.execute(
                'CREATE TABLE IF NOT EXISTS _export_items ('
                'export_id TEXT NOT NULL, key TEXT NOT NULL, '
                'uid INTEGER NOT NULL, '
                'PRIMARY KEY(export_id, key))'
            )
            db.execute(
                'CREATE INDEX IF NOT EXISTS _export_items_key '
                'ON _export_items(key)'
            )
            db.execute(
                'CREATE TABLE IF NOT EXISTS _export_blobs ('
                'uid INTEGER PRIMARY KEY, body BLOB NOT NULL, '
                'body_len INTEGER NOT NULL, refcount INTEGER NOT NULL)'
            )
            db.execute('BEGIN IMMEDIATE')
            # First-time export enablement on a database created by the older
            # CatalogBatchReader: backfill every surviving version row into
            # the append-only incarnation table under its existing uid so the
            # identity shared by `_versions` stays stable.
            if db.execute(
                'SELECT COUNT(*) FROM _incarnations'
            ).fetchone()[0] == 0:
                db.execute(
                    'INSERT INTO _incarnations(uid, key, body, body_len) '
                    'SELECT uid, key, body, body_len FROM _versions'
                )
                # New allocations continue above every historical uid.
                max_uid = db.execute(
                    'SELECT COALESCE(MAX(uid), 0) FROM _incarnations'
                ).fetchone()[0]
                db.execute(
                    "DELETE FROM sqlite_sequence WHERE name='_incarnations'"
                )
                db.execute(
                    "INSERT INTO sqlite_sequence(name, seq) VALUES('_incarnations', ?)",
                    (max_uid,),
                )
            row = db.execute(
                "SELECT value FROM _catalog_meta WHERE name='export_limit'"
            ).fetchone()
            if row is None:
                db.execute(
                    "INSERT INTO _catalog_meta(name, value) VALUES('export_limit', ?)",
                    (self._export_limit,),
                )
            elif int(row[0]) != self._export_limit:
                raise ValueError(
                    'export_limit must stay %d for this database' % int(row[0])
                )
            db.execute('COMMIT')
        except Exception:
            try:
                db.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            db.close()

    # -- helpers ---------------------------------------------------------

    def _get_export(self, db, export_id):
        if not isinstance(export_id, str) or not export_id:
            raise ValueError('export_id must be a nonempty string')
        row = db.execute(
            'SELECT revision, confirmed, last_digest FROM _exports '
            'WHERE export_id = ?',
            (export_id,),
        ).fetchone()
        if row is None:
            raise ValueError('unknown export_id: %r' % export_id)
        return row

    @property
    def export_limit(self):
        return self._export_limit

    @property
    def export_bytes(self):
        """Bytes currently charged to unconfirmed export registrations."""
        self._require_active()
        db = self._connect()
        try:
            row = db.execute(
                'SELECT COALESCE(SUM(b.body_len), 0) FROM _export_blobs b '
                'WHERE EXISTS ('
                'SELECT 1 FROM _export_items i JOIN _exports e '
                'ON e.export_id = i.export_id '
                'WHERE i.uid = b.uid AND e.confirmed = 0)'
            ).fetchone()
            return int(row[0])
        finally:
            db.close()

    # -- registration ----------------------------------------------------

    def begin_export(self, start, stop):
        self._require_active()
        if not isinstance(start, str) or not start:
            raise ValueError('start must be a nonempty string')
        if not isinstance(stop, str) or not stop:
            raise ValueError('stop must be a nonempty string')
        if not start < stop:
            raise ValueError('require start < stop in Python string order')

        db = self._connect(timeout=_LOCK_TIMEOUT_SECONDS)
        try:
            db.execute('BEGIN IMMEDIATE')
            count = db.execute('SELECT COUNT(*) FROM _exports').fetchone()[0]
            if count >= MAX_EXPORTS:
                raise ReadFull('too many outstanding export registrations')

            revision = self._revision
            seq_row = db.execute(
                "SELECT value FROM _catalog_meta WHERE name='export_seq'"
            ).fetchone()
            next_seq = 1 if seq_row is None else int(seq_row[0]) + 1
            export_id = 'export-%d' % next_seq

            # Repair any current incarnations inside the range so the
            # captured uid always points at the exact body now published.
            range_keys = [
                key
                for (key,) in db.execute(
                    'SELECT key FROM objects WHERE key >= ? AND key < ? '
                    'ORDER BY key',
                    (start, stop),
                ).fetchall()
            ]
            self._repair_current(db, range_keys)

            # Charge one distinct incarnation blob once.  All length math and
            # body copies stay inside SQLite so registering a large range
            # never materializes the bodies in Python.
            current_charged = db.execute(
                'SELECT COALESCE(SUM(b.body_len), 0) FROM _export_blobs b '
                'WHERE EXISTS ('
                'SELECT 1 FROM _export_items i JOIN _exports e '
                'ON e.export_id = i.export_id '
                'WHERE i.uid = b.uid AND e.confirmed = 0)'
            ).fetchone()[0]
            required = db.execute(
                'SELECT COALESCE(SUM(v.body_len), 0) FROM objects o '
                'JOIN _versions v ON v.key = o.key AND v.end_rev IS NULL '
                'WHERE o.key >= ? AND o.key < ? '
                'AND v.uid NOT IN (SELECT uid FROM _export_blobs)',
                (start, stop),
            ).fetchone()[0]
            total = current_charged + required
            if total > self._export_limit:
                raise ExportFull(total, self._export_limit)

            # Reuse existing blob references once per captured incarnation.
            db.execute(
                'UPDATE _export_blobs SET refcount = refcount + 1 '
                'WHERE uid IN ('
                'SELECT v.uid FROM objects o '
                'JOIN _versions v ON v.key = o.key AND v.end_rev IS NULL '
                'WHERE o.key >= ? AND o.key < ?)',
                (start, stop),
            )
            # Copy the newly needed bodies directly between tables in C.
            db.execute(
                'INSERT INTO _export_blobs(uid, body, body_len, refcount) '
                'SELECT v.uid, v.body, v.body_len, 1 FROM objects o '
                'JOIN _versions v ON v.key = o.key AND v.end_rev IS NULL '
                'WHERE o.key >= ? AND o.key < ? '
                'AND v.uid NOT IN (SELECT uid FROM _export_blobs)',
                (start, stop),
            )

            db.execute(
                'INSERT INTO _exports(export_id, revision, confirmed, '
                'last_digest, range_start, range_stop) '
                'VALUES(?, ?, 0, NULL, ?, ?)',
                (export_id, revision, start, stop),
            )
            # Items reference the repaired current incarnations, in key
            # order.  The bodies themselves stay in the shared blob store.
            db.execute(
                'INSERT INTO _export_items(export_id, key, uid) '
                'SELECT ?, o.key, v.uid FROM objects o '
                'JOIN _versions v ON v.key = o.key AND v.end_rev IS NULL '
                'WHERE o.key >= ? AND o.key < ? ORDER BY o.key',
                (export_id, start, stop),
            )
            if seq_row is None:
                db.execute(
                    "INSERT INTO _catalog_meta(name, value) VALUES('export_seq', ?)",
                    (next_seq,),
                )
            else:
                db.execute(
                    "UPDATE _catalog_meta SET value = ? WHERE name='export_seq'",
                    (next_seq,),
                )
            db.execute('COMMIT')
        except Exception:
            try:
                db.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            db.close()
        return export_id, revision

    # -- delivery --------------------------------------------------------

    def write_export(self, export_id, destination):
        self._require_active()
        destination = os.fspath(destination)
        if not isinstance(destination, str) or not destination:
            raise ValueError('destination must be a nonempty path string')
        directory = os.path.dirname(destination) or '.'
        db = self._connect()
        try:
            revision, confirmed, _digest = self._get_export(db, export_id)
        finally:
            db.close()
        if confirmed:
            raise ValueError('export %r is already confirmed' % export_id)

        tmp_name = None
        try:
            fd, tmp_name = tempfile.mkstemp(
                prefix='.export-', suffix='.tmp', dir=directory
            )
            hasher = hashlib.sha256()
            with os.fdopen(fd, 'wb') as stream:
                header = json.dumps(
                    ['catalog-v1', export_id, revision],
                    ensure_ascii=True,
                    separators=(',', ':'),
                ) + '\n'
                stream.write(header.encode('ascii'))
                hasher.update(header.encode('ascii'))

                # Pages keep both the SQLite result and encoded lines bounded.
                db = self._connect()
                try:
                    offset = 0
                    while True:
                        rows = db.execute(
                            'SELECT i.key, b.body FROM _export_items i '
                            'JOIN _export_blobs b ON b.uid = i.uid '
                            'WHERE i.export_id = ? '
                            'ORDER BY i.key LIMIT ? OFFSET ?',
                            (export_id, _EXPORT_PAGE, offset),
                        ).fetchall()
                        if not rows:
                            break
                        for key, body in rows:
                            line = json.dumps(
                                [key, base64.standard_b64encode(body).decode('ascii')],
                                ensure_ascii=True,
                                separators=(',', ':'),
                            ) + '\n'
                            encoded = line.encode('ascii')
                            stream.write(encoded)
                            hasher.update(encoded)
                        offset += len(rows)
                finally:
                    db.close()
                stream.flush()
                os.fsync(stream.fileno())
            digest = hasher.hexdigest()
            os.replace(tmp_name, destination)
            tmp_name = None
        except BaseException:
            if tmp_name is not None:
                try:
                    os.unlink(tmp_name)
                except OSError:
                    pass
            raise

        # Record the successful, atomic delivery separately; no read
        # transaction stays open between calls.
        db = self._connect()
        try:
            db.execute('BEGIN IMMEDIATE')
            row = self._get_export(db, export_id)
            if row[1]:
                raise ValueError('export %r is already confirmed' % export_id)
            db.execute(
                'UPDATE _exports SET last_digest = ? WHERE export_id = ?',
                (digest, export_id),
            )
            db.execute('COMMIT')
        except Exception:
            try:
                db.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            db.close()
        return digest

    def confirm_export(self, export_id, sha256):
        self._require_active()
        if (
            not isinstance(sha256, str)
            or len(sha256) != 64
            or any(char not in '0123456789abcdef' for char in sha256)
        ):
            raise ValueError('sha256 must be 64 lowercase hex characters')
        db = self._connect(timeout=_LOCK_TIMEOUT_SECONDS)
        try:
            db.execute('BEGIN IMMEDIATE')
            _revision, confirmed, last_digest = self._get_export(db, export_id)
            if last_digest is None:
                raise ValueError('export has no successful delivery yet')
            if last_digest != sha256:
                raise ExportDigestMismatch('digest does not match delivered file')
            if not confirmed:
                # Confirmation releases the byte quota immediately (the
                # charged sum below only counts unconfirmed registrations)
                # while the blob and key identity stay on disk for
                # retirement until the registration is dropped.
                db.execute(
                    'UPDATE _exports SET confirmed = 1 WHERE export_id = ?',
                    (export_id,),
                )
            db.execute('COMMIT')
        except Exception:
            try:
                db.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            db.close()
        return None

    def drop_export(self, export_id):
        self._require_active()
        db = self._connect(timeout=_LOCK_TIMEOUT_SECONDS)
        try:
            db.execute('BEGIN IMMEDIATE')
            _revision, confirmed, _digest = self._get_export(db, export_id)
            # The blob outlives confirmation (retirement still needs its
            # bytes) and is freed only when the last referencing registration
            # is dropped, regardless of confirmed state.
            db.execute(
                'UPDATE _export_blobs SET refcount = refcount - 1 '
                'WHERE uid IN (SELECT uid FROM _export_items WHERE export_id = ?)',
                (export_id,),
            )
            db.execute('DELETE FROM _export_blobs WHERE refcount <= 0')
            db.execute('DELETE FROM _export_items WHERE export_id = ?', (export_id,))
            db.execute('DELETE FROM _exports WHERE export_id = ?', (export_id,))
            db.execute('COMMIT')
        except Exception:
            try:
                db.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            db.close()
        return None

    # -- retirement ------------------------------------------------------

    def retire_exported(self, export_id, keys):
        self._require_active()
        if not isinstance(keys, (list, tuple)):
            raise ValueError('keys must be a list or tuple')
        if not 1 <= len(keys) <= MAX_RETIRE_KEYS:
            raise ValueError(
                'keys must contain between 1 and %d keys' % MAX_RETIRE_KEYS
            )
        if any(not isinstance(key, str) or not key for key in keys):
            raise ValueError('keys must be nonempty strings')
        if len(set(keys)) != len(keys):
            raise ValueError('keys must be distinct')

        db = self._connect(timeout=_LOCK_TIMEOUT_SECONDS)
        try:
            db.execute('BEGIN IMMEDIATE')
            revision, confirmed, _digest = self._get_export(db, export_id)
            if not confirmed:
                db.execute('ROLLBACK')
                return self._revision, [(key, 'unconfirmed') for key in keys]

            # Retirement identity is the incarnation captured at registration
            # time.  Incarnation uids come from the append-only
            # ``_incarnations`` table and are never reused, so a
            # delete/recreate or change/restore cycle yields a different uid
            # even when the bytes happen to match again; surviving across a
            # process restart keeps the same uid.  The SQL-side byte
            # comparison guards against any repaired or legacy row, and no
            # BLOB needs to be read into Python to classify the keys.
            placeholders = ','.join('?' for _ in keys)
            present = {
                key
                for (key,) in db.execute(
                    'SELECT key FROM objects WHERE key IN (%s)' % placeholders,
                    tuple(keys),
                ).fetchall()
            }
            self._repair_current(db, [key for key in keys if key in present])
            identity = dict(
                db.execute(
                    'SELECT i.key, (v.uid = i.uid AND o.body = b.body) '
                    'FROM _export_items i '
                    'JOIN _export_blobs b ON b.uid = i.uid '
                    'JOIN objects o ON o.key = i.key '
                    'JOIN _versions v ON v.key = o.key AND v.end_rev IS NULL '
                    'WHERE i.export_id = ? AND i.key IN (%s)'
                    % placeholders,
                    (export_id, *keys),
                ).fetchall()
            )
            covered = set(
                key
                for (key,) in db.execute(
                    'SELECT key FROM _export_items WHERE export_id = ?',
                    (export_id,),
                ).fetchall()
            )

            decisions = []
            retire = []
            for key in keys:
                if key not in covered:
                    status = 'not_covered'
                elif key not in present:
                    status = 'absent'
                elif not identity.get(key):
                    status = 'changed'
                else:
                    status = 'retired'
                    retire.append(key)
                decisions.append((key, status))

            if not retire:
                db.execute('ROLLBACK')
                return self._revision, decisions

            # A deletion of a protected rollout key is a real catalog change
            # and must be refused in this same transaction.
            self._check_protected(
                db, {key: None for key in retire}, self._protected_rollout_keys()
            )

            # The deletions are one real publish: apply the same retention
            # constraints as an ordinary publish before changing anything.
            demanded = self._unclaimed_uids()
            predicted = self._retained_for(db, demanded)
            current_versions = {
                key: (uid, length)
                for key, uid, length in db.execute(
                    'SELECT o.key, v.uid, v.body_len FROM objects o '
                    'JOIN _versions v ON v.key = o.key AND v.end_rev IS NULL '
                    'WHERE o.key IN (%s)' % ','.join('?' for _ in retire),
                    tuple(retire),
                ).fetchall()
            }
            for uid, length in (
                (version[0], version[1]) for version in current_versions.values()
            ):
                if uid in demanded:
                    predicted += length
            if predicted > self._retained_limit:
                raise RetentionFull(predicted, self._retained_limit)

            new_revision = self._revision + 1
            for key in retire:
                uid = current_versions[key][0]
                db.execute(
                    'UPDATE _versions SET end_rev = ? WHERE uid = ?',
                    (new_revision, uid),
                )
                db.execute('DELETE FROM objects WHERE key = ?', (key,))
            self._reclaim_ended(db, demanded)
            db.execute(
                "UPDATE _catalog_meta SET value = ? WHERE name='revision'",
                (new_revision,),
            )
            db.execute('COMMIT')
        except Exception:
            try:
                db.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            db.close()
        self._revision = new_revision
        self._note_published(retire)
        return new_revision, decisions


class ImportingCatalogReader(ExportingCatalogReader):
    """Receiving-side reader that installs a handover ``catalog-v1`` file.

    A handover is fenced with :meth:`open_import`, which snapshots the target
    keys in a half-open range.  The complete source file is then streamed once
    through :meth:`stage_import` into a private staging directory; the target
    database is never written while a stream is being received.
    :meth:`install_import` merges the verified file into the live catalog in a
    single transaction: keys the source dropped are removed, while keys with a
    real local publish after fencing stay under local ownership.

    Tickets exist only inside this coordinating instance.  A process restart
    simply starts a new handover; nothing is persisted about tickets, and the
    staging directory is exclusive to one instance.
    """

    def __init__(self, path, *, max_keys, retained_limit, export_limit,
                 staging_dir):
        staging_dir = os.fspath(staging_dir)
        if not isinstance(staging_dir, str) or not staging_dir:
            raise ValueError('staging_dir must be a nonempty path string')
        if not os.path.isdir(staging_dir):
            raise ValueError('staging_dir must be an existing directory')
        if os.listdir(staging_dir):
            raise ValueError('staging_dir must be empty')
        super().__init__(
            path, max_keys=max_keys, retained_limit=retained_limit,
            export_limit=export_limit,
        )
        self._staging_dir = staging_dir
        self._ticket = None
        self._ticket_seq = 0

    # -- lifecycle -------------------------------------------------------

    def close(self):
        if self._ticket is not None:
            self._release_ticket(self._ticket)
        super().close()

    def _note_published(self, keys):
        state = self._ticket
        if state is None:
            return
        start, stop = state['start'], state['stop']
        touched = state['touched']
        for key in keys:
            if start <= key < stop:
                touched.add(key)

    # -- small helpers ---------------------------------------------------

    @staticmethod
    def _valid_endpoint(value):
        return (
            isinstance(value, str)
            and 1 <= len(value.encode('utf-8')) <= MAX_IMPORT_KEY_BYTES
        )

    @staticmethod
    def _valid_key(value):
        return (
            isinstance(value, str)
            and 1 <= len(value.encode('utf-8')) <= MAX_IMPORT_KEY_BYTES
        )

    def _staging_path(self, name):
        return os.path.join(self._staging_dir, name)

    def _staging_logical_bytes(self):
        total = 0
        for name in os.listdir(self._staging_dir):
            if name.startswith('.import-'):
                try:
                    total += os.path.getsize(
                        os.path.join(self._staging_dir, name)
                    )
                except OSError:
                    pass
        return total

    @staticmethod
    def _unlink(path):
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        except OSError:
            pass

    def _require_ticket(self, ticket):
        if not isinstance(ticket, str) or not ticket:
            raise ValueError('ticket must be a nonempty string')
        state = self._ticket
        if state is None or state['ticket'] != ticket:
            raise ValueError('unknown, spent or dropped import ticket')
        return state

    def _release_ticket(self, state):
        for name in (
            '.import-%s.sqlite' % state['ticket'],
        ):
            self._unlink(self._staging_path(name))
        for attempt in range(1, state['attempts'] + 1):
            self._unlink(self._staging_path(
                '.import-%s-attempt-%d.sqlite' % (state['ticket'], attempt)
            ))
        self._ticket = None

    # -- fencing ---------------------------------------------------------

    def open_import(self, start, stop):
        self._require_active()
        if not self._valid_endpoint(start) or not self._valid_endpoint(stop):
            raise ValueError(
                'endpoints must be strings of 1..%d UTF-8 bytes'
                % MAX_IMPORT_KEY_BYTES
            )
        if not start < stop:
            raise ValueError('require start < stop in Python string order')
        if self._ticket is not None:
            raise ReadFull('another import ticket is still outstanding')

        db = self._connect(timeout=_LOCK_TIMEOUT_SECONDS)
        try:
            db.execute('BEGIN IMMEDIATE')
            range_keys = [
                key
                for (key,) in db.execute(
                    'SELECT key FROM objects WHERE key >= ? AND key < ? '
                    'ORDER BY key',
                    (start, stop),
                ).fetchall()
            ]
            for key in range_keys:
                if not self._valid_key(key):
                    raise ValueError(
                        'range contains a key longer than %d UTF-8 bytes'
                        % MAX_IMPORT_KEY_BYTES
                    )
            # Repair first so the snapshot stores the exact current
            # incarnation uid for every fenced key.
            self._repair_current(db, range_keys)
            scoped = dict(
                db.execute(
                    'SELECT o.key, v.uid FROM objects o '
                    'JOIN _versions v ON v.key = o.key AND v.end_rev IS NULL '
                    'WHERE o.key >= ? AND o.key < ?',
                    (start, stop),
                ).fetchall()
            )
            db.execute('COMMIT')
        except Exception:
            try:
                db.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            db.close()

        self._ticket_seq += 1
        ticket = 'import-%d' % self._ticket_seq
        self._ticket = {
            'ticket': ticket,
            'kind': 'single',
            'start': start,
            'stop': stop,
            'scoped': scoped,
            'touched': set(),
            'verified': False,
            'attempts': 0,
            'staging_path': None,
            'export_id': None,
            'source_revision': None,
            'key_count': 0,
        }
        return ticket

    def drop_import(self, ticket):
        self._require_active()
        state = self._require_ticket(ticket)
        self._release_ticket(state)
        return None

    # -- streaming intake ------------------------------------------------

    @staticmethod
    def _validate_identity(export_id, source_revision, sha256):
        if (
            not isinstance(export_id, str)
            or not 1 <= len(export_id.encode('utf-8'))
            <= MAX_IMPORT_SOURCE_ID_BYTES
        ):
            raise ValueError(
                'export_id must be a string of 1..%d UTF-8 bytes'
                % MAX_IMPORT_SOURCE_ID_BYTES
            )
        if (
            type(source_revision) is not int
            or source_revision < 0
            or source_revision > MAX_IMPORT_REVISION
        ):
            raise ValueError(
                'source_revision must be an integer in [0, 2^63-1]'
            )
        if (
            not isinstance(sha256, str)
            or len(sha256) != 64
            or any(char not in '0123456789abcdef' for char in sha256)
        ):
            raise ValueError('sha256 must be 64 lowercase hex characters')

    def _open_staging_db(self, state):
        state['attempts'] += 1
        path = self._staging_path(
            '.import-%s-attempt-%d.sqlite' % (state['ticket'], state['attempts'])
        )
        staging = sqlite3.connect(path, isolation_level=None)
        try:
            staging.execute('PRAGMA journal_mode=OFF')
            staging.execute('PRAGMA synchronous=OFF')
            staging.execute('PRAGMA temp_store=MEMORY')
            staging.execute('PRAGMA cache_size=-256')
            staging.execute(
                'CREATE TABLE items ('
                'seq INTEGER PRIMARY KEY, key TEXT NOT NULL UNIQUE, '
                'body BLOB NOT NULL)'
            )
        except Exception:
            staging.close()
            self._unlink(path)
            raise
        return staging, path

    def stage_import(self, ticket, source, export_id, source_revision, sha256):
        self._require_active()
        state = self._require_ticket(ticket)
        if state.get('kind') == 'scope':
            raise ValueError(
                'scope ticket requires stage_scope_import with the whole part group'
            )
        if state['verified']:
            raise ValueError('ticket already verified; open a new import')
        self._validate_identity(export_id, source_revision, sha256)
        read = getattr(source, 'read', None)
        if not callable(read):
            raise ValueError('source must provide a read(n) method')

        staging, attempt_path = self._open_staging_db(state)
        hasher = hashlib.sha256()
        received = 0
        record_count = 0
        header_seen = False
        previous_key = None
        buffer = b''
        success = False
        try:
            while True:
                chunk = read(MAX_IMPORT_READ_BYTES // 2)
                if chunk is None or not isinstance(chunk, bytes):
                    raise ImportFormatError('source.read returned non-bytes data')
                if not chunk:
                    break
                received += len(chunk)
                hasher.update(chunk)
                buffer += chunk
                while True:
                    newline = buffer.find(b'\n')
                    if newline < 0:
                        if len(buffer) > MAX_IMPORT_LINE_BYTES:
                            raise ImportFormatError(
                                'stream line exceeds %d bytes'
                                % MAX_IMPORT_LINE_BYTES
                            )
                        break
                    line = buffer[:newline + 1]
                    buffer = buffer[newline + 1:]
                    if len(line) > MAX_IMPORT_LINE_BYTES:
                        raise ImportFormatError(
                            'stream line exceeds %d bytes'
                            % MAX_IMPORT_LINE_BYTES
                        )
                    if not line.isascii():
                        raise ImportFormatError('stream lines must be ASCII JSON')
                    payload = line[:-1]
                    try:
                        parsed = json.loads(payload)
                    except (json.JSONDecodeError, UnicodeDecodeError) as error:
                        raise ImportFormatError('invalid JSON line: %s' % error)
                    if not header_seen:
                        if (
                            not isinstance(parsed, list)
                            or len(parsed) != 3
                            or parsed[0] != 'catalog-v1'
                            or not isinstance(parsed[1], str)
                            or type(parsed[2]) is not int
                        ):
                            raise ImportFormatError('invalid catalog-v1 header')
                        if (
                            parsed[1] != export_id
                            or parsed[2] != source_revision
                        ):
                            raise ImportFormatError(
                                'header identity does not match the staged export'
                            )
                        header_seen = True
                        continue
                    if (
                        not isinstance(parsed, list)
                        or len(parsed) != 2
                        or not isinstance(parsed[0], str)
                        or not isinstance(parsed[1], str)
                    ):
                        raise ImportFormatError('invalid catalog record line')
                    key, blob = parsed
                    if not self._valid_key(key):
                        raise ImportFormatError(
                            'record key must be 1..%d UTF-8 bytes'
                            % MAX_IMPORT_KEY_BYTES
                        )
                    if not (state['start'] <= key < state['stop']):
                        raise ImportFormatError(
                            'record key %r falls outside the ticket range' % key
                        )
                    if previous_key is not None and not key > previous_key:
                        raise ImportFormatError(
                            'record keys must be strictly ascending'
                        )
                    try:
                        body = base64.b64decode(blob, validate=True)
                    except (binascii.Error, ValueError) as error:
                        raise ImportFormatError(
                            'invalid standard base64 body: %s' % error
                        )
                    if len(body) > MAX_BODY_BYTES:
                        raise ImportFormatError(
                            'record body exceeds %d bytes' % MAX_BODY_BYTES
                        )
                    record_count += 1
                    if record_count > MAX_IMPORT_RECORDS:
                        raise ImportFormatError(
                            'stream carries more than %d records'
                            % MAX_IMPORT_RECORDS
                        )
                    staging.execute(
                        'INSERT INTO items(seq, key, body) VALUES(?, ?, ?)',
                        (record_count, key, body),
                    )
                    previous_key = key
                    # Invariant: every staging file stays within the received
                    # bytes plus the fixed headroom (the target SQLite files
                    # live elsewhere and never count toward this budget).
                    if (
                        self._staging_logical_bytes()
                        > received + _IMPORT_STAGING_HEADROOM
                    ):
                        raise ImportFormatError(
                            'staging exceeded the received-byte budget'
                        )
            if not header_seen:
                raise ImportFormatError('stream ended before the catalog-v1 header')
            if buffer:
                raise ImportFormatError('stream ends without a final newline')
            if hasher.hexdigest() != sha256:
                raise ImportDigestMismatch(
                    'stream bytes do not match the supplied SHA-256'
                )
            success = True
        finally:
            staging.close()
            if not success:
                # A failed intake leaves the ticket usable for another stream.
                self._unlink(attempt_path)
        final_path = self._staging_path('.import-%s.sqlite' % state['ticket'])
        os.replace(attempt_path, final_path)
        state['staging_path'] = final_path
        state['verified'] = True
        state['export_id'] = export_id
        state['source_revision'] = source_revision
        state['key_count'] = record_count
        return export_id, source_revision, record_count

    # -- install ---------------------------------------------------------

    def _flush_touched(self, state):
        """Persist the locally touched key set into the staging database.

        An install may be retried with the same verified ticket, so the table
        is rebuilt rather than appended to.
        """
        staging = sqlite3.connect(state['staging_path'], isolation_level=None)
        try:
            staging.execute('PRAGMA journal_mode=OFF')
            staging.execute('PRAGMA synchronous=OFF')
            staging.execute('PRAGMA temp_store=MEMORY')
            staging.execute('DROP TABLE IF EXISTS touched')
            staging.execute('CREATE TABLE touched (key TEXT PRIMARY KEY)')
            if state['touched']:
                staging.executemany(
                    'INSERT INTO touched(key) VALUES(?)',
                    [(key,) for key in sorted(state['touched'])],
                )
        finally:
            staging.close()

    def install_import(self, ticket):
        self._require_active()
        state = self._require_ticket(ticket)
        if not state['verified']:
            raise ValueError('ticket has no verified stream yet')

        self._flush_touched(state)
        scoped = state['scoped']
        db = self._connect(timeout=_LOCK_TIMEOUT_SECONDS)
        attached = False
        try:
            # Keep the attached staging database from flooding this
            # connection's page cache: bound the cache and avoid memory-mapped
            # reads so a full-capacity install stays within the RSS budget.
            db.execute('PRAGMA cache_size=-2048')
            db.execute('PRAGMA mmap_size=0')
            db.execute('PRAGMA temp_store=MEMORY')
            db.execute('BEGIN IMMEDIATE')
            db.execute('ATTACH DATABASE ? AS imp', (state['staging_path'],))
            attached = True
            # Idempotent over retries on the same connection: temp tables
            # survive a ROLLBACK.
            db.execute('DROP TABLE IF EXISTS temp.scoped')
            db.execute('DROP TABLE IF EXISTS temp.decision')
            db.execute(
                'CREATE TEMP TABLE scoped (key TEXT PRIMARY KEY, uid INTEGER)'
            )
            if scoped:
                scoped_items = list(scoped.items())
                for offset in range(0, len(scoped_items), _EXPORT_PAGE):
                    db.executemany(
                        'INSERT INTO scoped(key, uid) VALUES(?, ?)',
                        scoped_items[offset:offset + _EXPORT_PAGE],
                    )

            # One SQL classification pass.  BLOB and uid comparisons stay in
            # SQLite C space, so no catalog body is materialized in Python even
            # for a full-capacity install.  The candidate universe is the
            # fenced snapshot, the source file, and every key with a real local
            # write after fencing (including ones absent at fence time that
            # were inserted and later deleted).
            db.execute(
                'CREATE TEMP TABLE IF NOT EXISTS decision '
                '(key TEXT PRIMARY KEY, status TEXT NOT NULL)'
            )
            db.execute(
                'INSERT INTO decision(key, status) '
                'SELECT k.key, '
                'CASE '
                # A real local publish after fencing always wins.  For a key
                # present at fence time a changed current incarnation also
                # means local ownership even without an explicit write record.
                '  WHEN t.key IS NOT NULL OR '
                '       (s.key IS NOT NULL AND v.uid IS NOT s.uid) '
                "    THEN 'kept_local' "
                '  WHEN i.key IS NOT NULL THEN '
                "    CASE WHEN o.key IS NULL OR o.body != i.body "
                "         THEN 'installed' ELSE 'unchanged' END "
                "  ELSE 'removed' "
                'END '
                'FROM ('
                '  SELECT key FROM scoped '
                '  UNION SELECT key FROM imp.items '
                '  UNION SELECT key FROM imp.touched'
                ') k '
                'LEFT JOIN scoped s ON s.key = k.key '
                'LEFT JOIN imp.touched t ON t.key = k.key '
                'LEFT JOIN objects o ON o.key = k.key '
                'LEFT JOIN _versions v ON v.key = k.key AND v.end_rev IS NULL '
                'LEFT JOIN imp.items i ON i.key = k.key'
            )
            # A key created after fencing that the source never mentions and
            # that is still live is purely local: it leaves no decision and is
            # untouched by the install.  (A touched key that was deleted again
            # stays classified, so its local churn is still acknowledged.)
            db.execute(
                'DELETE FROM decision WHERE '
                'key IN (SELECT key FROM imp.touched) '
                'AND key NOT IN (SELECT key FROM scoped) '
                'AND key NOT IN (SELECT key FROM imp.items) '
                "AND status = 'kept_local' "
                'AND EXISTS (SELECT 1 FROM objects o WHERE o.key = decision.key)'
            )

            decisions = db.execute(
                'SELECT key, status FROM decision ORDER BY key'
            ).fetchall()
            effective = db.execute(
                "SELECT COUNT(*) FROM decision "
                "WHERE status IN ('installed', 'removed')"
            ).fetchone()[0]

            # An active rollout owns its participating keys: any real change
            # to one of them is refused in this same transaction, so neither
            # the catalog nor the verified ticket changes.  The decision
            # table already classifies real changes, so no body is copied to
            # Python.  This check runs before the capacity and retention
            # decisions so a protected key is reported as such.
            protected = self._protected_rollout_keys()
            if effective and protected:
                order = tuple(sorted(protected))
                marks = ','.join('?' for _ in order)
                hits = {
                    key
                    for (key,) in db.execute(
                        "SELECT key FROM decision "
                        "WHERE status = 'installed' AND key IN (%s) "
                        'UNION '
                        "SELECT d.key FROM decision d "
                        "JOIN objects o ON o.key = d.key "
                        "WHERE d.status = 'removed' AND d.key IN (%s)"
                        % (marks, marks),
                        order + order,
                    ).fetchall()
                }
                if hits:
                    raise RolloutProtected(hits)

            required_keys = db.execute(
                'SELECT (SELECT COUNT(*) FROM objects) '
                "+ (SELECT COUNT(*) FROM decision d WHERE status = 'installed' "
                '   AND NOT EXISTS (SELECT 1 FROM objects o WHERE o.key = d.key)) '
                "- (SELECT COUNT(*) FROM decision d WHERE status = 'removed' "
                '   AND EXISTS (SELECT 1 FROM objects o WHERE o.key = d.key))'
            ).fetchone()[0]
            if required_keys > MAX_CATALOG_KEYS:
                raise ImportCapacity(required_keys, MAX_CATALOG_KEYS)

            # Retention: superseded live versions still demanded by read
            # groups keep billing against the same budget as a normal publish.
            demanded = self._unclaimed_uids()
            predicted = self._retained_for(db, demanded)
            ending_versions = db.execute(
                'SELECT v.uid, v.body_len FROM decision d '
                'JOIN objects o ON o.key = d.key '
                'JOIN _versions v ON v.key = o.key AND v.end_rev IS NULL '
                "WHERE d.status IN ('installed', 'removed')"
            ).fetchall()
            for uid, length in ending_versions:
                if uid in demanded:
                    predicted += length
            if predicted > self._retained_limit:
                raise RetentionFull(predicted, self._retained_limit)

            if not effective:
                db.execute('ROLLBACK')
                current_revision = self._revision
            else:
                new_revision = self._revision + 1
                # End every superseded live version first, so the incarnations
                # minted below stay current (end_rev NULL).  The ordering keeps
                # an injected trigger failure inside this one transaction.
                db.execute(
                    'UPDATE _versions SET end_rev = ? '
                    'WHERE end_rev IS NULL AND key IN ('
                    "SELECT key FROM decision WHERE status IN "
                    "('installed', 'removed'))",
                    (new_revision,),
                )
                # Copy every new body into objects straight from the staging
                # database; no BLOB passes through Python.
                db.execute(
                    'INSERT OR REPLACE INTO objects(key, body) '
                    'SELECT key, body FROM imp.items WHERE key IN ('
                    "SELECT key FROM decision WHERE status = 'installed')"
                )
                self._mint_many_from_objects(
                    db,
                    "SELECT key FROM decision WHERE status = 'installed'",
                    (),
                    new_revision,
                )
                db.execute(
                    "DELETE FROM objects WHERE key IN ("
                    "SELECT key FROM decision WHERE status = 'removed')"
                )
                self._reclaim_ended(db, demanded)
                db.execute(
                    "UPDATE _catalog_meta SET value = ? WHERE name = 'revision'",
                    (new_revision,),
                )
                db.execute('COMMIT')
                current_revision = new_revision
                self._revision = new_revision
        except Exception:
            try:
                db.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            if attached:
                try:
                    db.execute('DETACH DATABASE imp')
                except sqlite3.Error:
                    pass
            db.close()

        # Success (including a no-op merge) releases the ticket and every
        # staging artifact; failures keep the verified ticket for a replay.
        self._release_ticket(state)
        return current_revision, tuple(decisions)




MAX_ROLLOUT_KEYS = 8
MAX_COMPAT_RELATIONS = 16
MAX_COMPAT_PAIRS = 9
MAX_ROLLOUT_WINDOWS = 8
MAX_WINDOW_LIMIT = 4
MAX_RUNNING_PHASES = 3


def _rollout_key_ok(key):
    return (
        isinstance(key, str)
        and 1 <= len(key.encode('utf-8')) <= MAX_IMPORT_KEY_BYTES
    )


def _rollout_body_ok(body):
    return isinstance(body, bytes) and len(body) <= MAX_BODY_BYTES


class _PlanWindow:
    __slots__ = ('index', 'limit', 'eligible')

    def __init__(self, index, limit, eligible):
        self.index = index
        self.limit = limit
        self.eligible = eligible


class RollingCatalogReader(ImportingCatalogReader):
    """Plan and execute a checked multi-window configuration rollout.

    ``plan_rollout`` searches for a complete window-by-window arrangement
    against the committed catalog and the declared compatibility facts.
    ``advance_rollout`` re-checks every directed relation against the phases
    that may really still be running before committing one window's bodies in
    a single publish.  While a plan is active, ordinary publishes, confirmed
    export retirement and verified import installs may not change any
    participating key.
    """

    def __init__(self, path, *, max_keys, retained_limit, export_limit,
                 staging_dir):
        super().__init__(
            path, max_keys=max_keys, retained_limit=retained_limit,
            export_limit=export_limit, staging_dir=staging_dir,
        )
        self._rollout = None

    # -- lifecycle / protection -----------------------------------------

    def close(self):
        self._rollout = None
        super().close()

    def _protected_rollout_keys(self):
        state = self._rollout
        return frozenset() if state is None else state['keys']

    @staticmethod
    def _phase_of_body(bodies, key, body):
        target, bridge = bodies[key]
        if body == target:
            return 'target'
        if bridge is not None and body == bridge:
            return 'bridge'
        return 'current'

    def _phase_bodies(self, key, phase):
        target, bridge = self._rollout['bodies'][key]
        if phase == 'target':
            return target
        if phase == 'bridge':
            if bridge is None:
                raise ValueError('key %r has no bridge phase' % key)
            return bridge
        raise ValueError('cannot publish the current phase of %r' % key)

    # -- planning --------------------------------------------------------

    def plan_rollout(self, specs, compat, windows):
        self._require_active()
        if self._rollout is not None:
            raise ValueError('a rollout plan is already active')

        keys, bodies, edges = self._validate_specs(specs, compat)
        window_defs = self._validate_windows(windows, keys)
        current = self._read_current(keys, bodies)

        if not self._stationary_ok(current, edges):
            raise RolloutNoPlan(
                'the initial committed state is not compatible'
            )
        final = {key: 'target' for key in keys}
        if not self._stationary_ok(final, edges):
            raise RolloutNoPlan(
                'the final target state is not compatible'
            )
        plans = self._search(keys, bodies, current, edges, window_defs)
        if plans is None:
            raise RolloutNoPlan('no complete rollout arrangement exists')

        arrangement = []
        for definition in window_defs:
            changes = plans.get(definition.index, {})
            arrangement.append(tuple(
                (key, changes[key]) for key in sorted(changes)
            ))
        arrangement = tuple(arrangement)

        self._rollout = {
            'keys': frozenset(keys),
            'bodies': bodies,
            'edges': edges,
            'windows': arrangement,
            'plans': {
                definition.index: dict(plans.get(definition.index, {}))
                for definition in window_defs
            },
            'advanced': set(),
            'committed': {},
        }
        return arrangement

    def _validate_specs(self, specs, compat):
        if not isinstance(specs, dict):
            raise ValueError('specs must be a dict')
        if not 1 <= len(specs) <= MAX_ROLLOUT_KEYS:
            raise ValueError(
                'specs must contain between 1 and %d keys' % MAX_ROLLOUT_KEYS
            )
        bodies = {}
        for key, value in specs.items():
            if not _rollout_key_ok(key):
                raise ValueError(
                    'specs keys must be strings of 1..%d UTF-8 bytes'
                    % MAX_IMPORT_KEY_BYTES
                )
            if not isinstance(value, dict):
                raise ValueError('each spec value must be a dict')
            if set(value) - {'target', 'bridge'}:
                raise ValueError('specs values may only carry target and bridge')
            if 'target' not in value or not _rollout_body_ok(value['target']):
                raise ValueError('each spec needs a bytes target body')
            target = value['target']
            bridge = value.get('bridge')
            if 'bridge' in value and not _rollout_body_ok(bridge):
                raise ValueError('bridge bodies must be bytes up to %d bytes'
                                 % MAX_BODY_BYTES)
            bodies[key] = (target, bridge)

        if not isinstance(compat, dict):
            raise ValueError('compat must be a dict')
        if len(compat) > MAX_COMPAT_RELATIONS:
            raise ValueError(
                'compat may hold at most %d relations' % MAX_COMPAT_RELATIONS
            )
        edges = {}
        for relation, pairs in compat.items():
            if not isinstance(relation, tuple) or len(relation) != 2:
                raise ValueError('compat keys must be (consumer, provider) pairs')
            consumer, provider = relation
            if not isinstance(consumer, str) or not isinstance(provider, str):
                raise ValueError('compat relations must name two managed keys')
            if consumer not in bodies or provider not in bodies:
                raise ValueError('compat relations must name two managed keys')
            if consumer == provider:
                raise ValueError('compat relations must join two different keys')
            if not isinstance(pairs, (list, tuple)):
                raise ValueError('compat values must be lists or tuples')
            if len(pairs) > MAX_COMPAT_PAIRS:
                raise ValueError(
                    'compat relations may list at most %d pairs'
                    % MAX_COMPAT_PAIRS
                )
            known_consumer = {'current', 'target'}
            known_provider = {'current', 'target'}
            if bodies[consumer][1] is not None:
                known_consumer.add('bridge')
            if bodies[provider][1] is not None:
                known_provider.add('bridge')
            allowed = set()
            for pair in pairs:
                if not isinstance(pair, tuple) or len(pair) != 2:
                    raise ValueError(
                        'compat pairs must be (consumer_phase, provider_phase)'
                    )
                consumer_phase, provider_phase = pair
                if not isinstance(consumer_phase, str) or not isinstance(
                        provider_phase, str):
                    raise ValueError('compat phases must be nonempty strings')
                if consumer_phase not in known_consumer \
                        or provider_phase not in known_provider:
                    raise ValueError(
                        'compat pair references an unavailable phase'
                    )
                if (consumer_phase, provider_phase) in allowed:
                    raise ValueError('compat pairs must be distinct')
                allowed.add((consumer_phase, provider_phase))
            edges[(consumer, provider)] = frozenset(allowed)
        return tuple(sorted(bodies)), bodies, edges

    def _validate_windows(self, windows, keys):
        if not isinstance(windows, (list, tuple)):
            raise ValueError('windows must be a list or tuple')
        if not 1 <= len(windows) <= MAX_ROLLOUT_WINDOWS:
            raise ValueError(
                'windows must contain between 1 and %d entries'
                % MAX_ROLLOUT_WINDOWS
            )
        known = set(keys)
        defs = []
        for offset, entry in enumerate(windows):
            if not isinstance(entry, (list, tuple)) or len(entry) != 2:
                raise ValueError(
                    'each window must be a (limit, eligible_keys) pair'
                )
            limit, eligible = entry
            if type(limit) is not int or not 1 <= limit <= MAX_WINDOW_LIMIT:
                raise ValueError(
                    'window limits must be integers in [1, %d]'
                    % MAX_WINDOW_LIMIT
                )
            if not isinstance(eligible, (list, tuple)):
                raise ValueError('eligible_keys must be a list or tuple')
            if any(not isinstance(key, str) or key not in known
                   for key in eligible):
                raise ValueError('eligible_keys must name managed keys')
            if len(set(eligible)) != len(eligible):
                raise ValueError('eligible_keys must be distinct')
            defs.append(_PlanWindow(offset + 1, limit, frozenset(eligible)))
        return defs

    def _read_current(self, keys, bodies):
        db = self._connect()
        try:
            rows = dict(
                db.execute(
                    'SELECT key, body FROM objects WHERE key IN (%s)'
                    % ','.join('?' for _ in keys),
                    keys,
                ).fetchall()
            )
        finally:
            db.close()
        current = {}
        for key in keys:
            if key not in rows:
                raise ValueError('key %r is not in the committed catalog' % key)
            body = bytes(rows[key])
            target, bridge = bodies[key]
            if body == target:
                raise ValueError(
                    'key %r already holds its target body' % key
                )
            if bridge is not None and body == bridge:
                raise ValueError(
                    'key %r current body equals its bridge body' % key
                )
            if target == bridge:
                raise ValueError('key %r bridge equals its target body' % key)
            current[key] = 'current'
        return current

    def _next_phase_options(self, key, phase, bodies):
        if phase == 'current':
            options = ['target']
            if bodies[key][1] is not None:
                options.insert(0, 'bridge')
            return options
        if phase == 'bridge':
            return ['target']
        return []

    @staticmethod
    def _pair_ok(edges, consumer, consumer_phase, provider, provider_phase):
        allowed = edges.get((consumer, provider))
        return allowed is None or (consumer_phase, provider_phase) in allowed

    def _stationary_ok(self, state, edges):
        for consumer, provider in edges:
            if not self._pair_ok(
                edges, consumer, state[consumer], provider, state[provider]
            ):
                return False
        return True

    def _window_ok(self, before, after, assignment, edges):
        moved = set(assignment)
        for consumer, provider in edges:
            consumer_phases = {after[consumer]}
            if consumer in moved:
                consumer_phases.add(before[consumer])
            provider_phases = {after[provider]}
            if provider in moved:
                provider_phases.add(before[provider])
            for consumer_phase in consumer_phases:
                for provider_phase in provider_phases:
                    if not self._pair_ok(
                        edges, consumer, consumer_phase,
                        provider, provider_phase,
                    ):
                        return False
        return True

    def _window_assignments(self, definition, state, bodies, keys, edges):
        """Enumerate compatible move sets for one window."""
        eligible = [
            key for key in keys
            if key in definition.eligible and state[key] != 'target'
        ]
        eligible.sort()
        out = []

        def emit(assignment):
            if not assignment:
                after = state
            else:
                after = dict(state)
                after.update(assignment)
                if not self._window_ok(state, after, assignment, edges):
                    return
            if not self._stationary_ok(after, edges):
                return
            out.append((dict(assignment), after))

        def walk(pos, assignment):
            if len(assignment) > definition.limit:
                return
            if pos == len(eligible):
                emit(assignment)
                return
            # Leave this key where it is.
            walk(pos + 1, assignment)
            key = eligible[pos]
            for phase in self._next_phase_options(key, state[key], bodies):
                assignment[key] = phase
                walk(pos + 1, assignment)
                del assignment[key]

        walk(0, {})
        return out

    def _search(self, keys, bodies, current, edges, window_defs):
        """Depth-first search with state memoization over ordered windows."""
        memo = {}

        def feasible(pos, state):
            remaining = window_defs[pos:]
            if not remaining:
                return all(state[key] == 'target' for key in keys)
            capacity = sum(definition.limit for definition in remaining)
            moving = [key for key in keys if state[key] != 'target']
            if len(moving) > capacity:
                return False
            for key in moving:
                if not any(
                    key in definition.eligible for definition in remaining
                ):
                    return False
            return True

        def solve(pos, state):
            if pos == len(window_defs):
                if all(state[key] == 'target' for key in keys):
                    return {}
                return None
            if not feasible(pos, state):
                memo[(pos, tuple(state[key] for key in keys))] = None
                return None
            marker = (pos, tuple(state[key] for key in keys))
            if marker in memo:
                return memo[marker]
            definition = window_defs[pos]
            for assignment, after in self._window_assignments(
                definition, state, bodies, keys, edges
            ):
                tail = solve(pos + 1, after)
                if tail is not None:
                    combined = dict(tail)
                    combined[definition.index] = assignment
                    memo[marker] = combined
                    return combined
            memo[marker] = None
            return None

        return solve(0, dict(current))

    # -- execution -------------------------------------------------------

    def _next_window_index(self):
        state = self._rollout
        for index, changes in enumerate(state['windows'], 1):
            if changes and index not in state['advanced']:
                return index
        return None

    def _validate_running(self, running):
        state = self._rollout
        if not isinstance(running, dict):
            raise ValueError('running must be a dict')
        if set(running) != set(state['keys']):
            raise ValueError('running must report exactly the rollout keys')
        for key in state['keys']:
            target, bridge = state['bodies'][key]
            phases = {'current', 'target'}
            if bridge is not None:
                phases.add('bridge')
            report = running[key]
            if not isinstance(report, (list, tuple)):
                raise ValueError('running values must be lists or tuples')
            if not 1 <= len(report) <= MAX_RUNNING_PHASES:
                raise ValueError(
                    'running values must hold between 1 and %d phases'
                    % MAX_RUNNING_PHASES
                )
            if any(not isinstance(phase, str) for phase in report):
                raise ValueError('running phases must be strings')
            if len(set(report)) != len(report):
                raise ValueError('running phases must be distinct')
            for phase in report:
                if phase not in phases:
                    raise ValueError(
                        'running reports an unavailable phase for %r' % key
                    )
                if phase != 'current' and phase not in state['committed'].get(
                        key, set()):
                    raise ValueError(
                        'running reports phase %r that this rollout has not '
                        'published for %r' % (phase, key)
                    )
        return {key: tuple(running[key]) for key in state['keys']}

    def _validate_window_argument(self, window):
        if type(window) is not int:
            raise ValueError('window must be an integer')
        expected = self._next_window_index()
        if expected is None or window != expected:
            raise ValueError('window must be the next non-empty window')

    def _catalog_phases(self, keys):
        db = self._connect()
        try:
            rows = dict(
                db.execute(
                    'SELECT key, body FROM objects WHERE key IN (%s)'
                    % ','.join('?' for _ in keys),
                    tuple(keys),
                ).fetchall()
            )
        finally:
            db.close()
        state = self._rollout
        phases = {}
        for key in keys:
            body = rows.get(key)
            if body is None:
                raise ValueError('rollout key %r is missing from the catalog' % key)
            phases[key] = self._phase_of_body(state['bodies'], key, bytes(body))
        return phases

    def _unsafe_pair(self, possible, edges, window):
        for consumer, provider in edges:
            consumer_phases = sorted(possible[consumer])
            provider_phases = sorted(possible[provider])
            for consumer_phase in consumer_phases:
                for provider_phase in provider_phases:
                    if not self._pair_ok(
                        edges, consumer, consumer_phase,
                        provider, provider_phase,
                    ):
                        return (
                            consumer, consumer_phase,
                            provider, provider_phase,
                        )
        return None

    def advance_rollout(self, window, running):
        self._require_active()
        state = self._rollout
        if state is None:
            raise ValueError('no active rollout plan')
        self._validate_window_argument(window)
        reports = self._validate_running(running)
        changes = dict(state['plans'][window])
        if not changes:
            raise ValueError('window must be the next non-empty window')

        catalog_phases = self._catalog_phases(
            sorted(state['keys'])
        )
        possible = {}
        for key in state['keys']:
            phases = set(reports[key])
            phases.add(catalog_phases[key])
            if key in changes:
                phases.add(changes[key])
            possible[key] = phases
        unsafe = self._unsafe_pair(possible, state['edges'], window)
        if unsafe is not None:
            consumer, consumer_phase, provider, provider_phase = unsafe
            raise RolloutUnsafe(
                window, consumer, provider, consumer_phase, provider_phase
            )

        bodies = {
            key: self._phase_bodies(key, phase)
            for key, phase in changes.items()
        }
        new_revision, effective = self._publish_locked(bodies, protected=set())
        self._revision = new_revision
        if effective:
            self._note_published(effective.keys())

        state['advanced'].add(window)
        for key, phase in changes.items():
            state['committed'].setdefault(key, set()).add(phase)
        return new_revision

    def _all_windows_published(self):
        state = self._rollout
        return all(
            not changes or index in state['advanced']
            for index, changes in enumerate(state['windows'], 1)
        )

    def finish_rollout(self, running):
        self._require_active()
        state = self._rollout
        if state is None:
            raise ValueError('no active rollout plan')
        reports = self._validate_running(running)
        if not self._all_windows_published():
            return False
        if any(set(reports[key]) != {'target'} for key in state['keys']):
            return False
        self._rollout = None
        return True


# -- Scoped multi-region handover -----------------------------------------
#
# A trusted out-of-band channel carries one small checkpoint:
# ``(export_id, revision, registration_start, registration_stop, root)``.
# ``root`` is a SHA-256 commitment to the export identity, its revision, the
# exact captured interval and the ordered ``(key, raw body)`` records of the
# whole registration interval.  Each relay slice ships only the records of one
# requested sub-interval plus a compact Merkle range proof (a handful of
# digests, never out-of-range bodies).  The receiver reconstructs the
# checkpoint tree root from the slice records and the proof frontier, so a
# deleted line, a swapped body, or another range's genuine slice cannot pass.

_SCOPE_EMPTY_MERKLE = hashlib.sha256(b'scope-merkle-empty-v1').digest()


def _scope_validate_endpoint(value):
    if not isinstance(value, str):
        raise ValueError(
            'interval endpoints must be strings of 1..%d UTF-8 bytes'
            % MAX_SCOPE_ENDPOINT_BYTES
        )
    size = len(value.encode('utf-8'))
    if not 1 <= size <= MAX_SCOPE_ENDPOINT_BYTES:
        raise ValueError(
            'interval endpoints must be 1..%d UTF-8 bytes (got %d)'
            % (MAX_SCOPE_ENDPOINT_BYTES, size)
        )


def _scope_validate_range(start, stop):
    _scope_validate_endpoint(start)
    _scope_validate_endpoint(stop)
    if not start < stop:
        raise ValueError('require start < stop in Python string order')


def _scope_valid_root(value):
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(char in '0123456789abcdef' for char in value)
    )


def _scope_leaf_digest(key, body):
    """Commit to one ordered record: the UTF-8 key and the raw body bytes."""
    key_bytes = key.encode('utf-8')
    digest = hashlib.sha256()
    digest.update(b'scope-leaf-v1')
    digest.update(len(key_bytes).to_bytes(4, 'big'))
    digest.update(key_bytes)
    digest.update(len(body).to_bytes(8, 'big'))
    digest.update(body)
    return digest.digest()


def _scope_build_tree(leaves):
    """Build the deterministic floor-split segment Merkle tree.

    Returns ``(root_digest, nodes)`` where ``nodes[(lo, hi)]`` is the digest
    of the tree node covering global leaf indices ``[lo, hi)``.
    """
    nodes = {}
    if not leaves:
        return _SCOPE_EMPTY_MERKLE, nodes

    def build(lo, hi):
        if hi - lo == 1:
            digest = leaves[lo]
        else:
            mid = (lo + hi) // 2
            digest = hashlib.sha256(
                b'scope-node-v1' + build(lo, mid) + build(mid, hi)
            ).digest()
        nodes[(lo, hi)] = digest
        return digest

    return build(0, len(leaves)), nodes


def _scope_range_aux(nodes, n, lo, hi):
    """Frontier node hashes a verifier needs outside leaf span ``[lo, hi)``.

    The walk stops at the maximal tree nodes disjoint from the span; their
    hashes are the only auxiliary data.  For an empty span ``lo == hi`` the
    single root node is the frontier (the proof still carries the split index).
    """
    aux = []

    def walk(node_lo, node_hi):
        if max(node_lo, lo) >= min(node_hi, hi):
            aux.append([node_lo, node_hi, nodes[(node_lo, node_hi)].hex()])
            return
        if lo <= node_lo and node_hi <= hi:
            # Every leaf of this node is present in the slice file.
            return
        mid = (node_lo + node_hi) // 2
        walk(node_lo, mid)
        walk(mid, node_hi)

    if n:
        walk(0, n)
    return aux


def _scope_checkpoint_root_hex(export_id, revision, reg_start, reg_stop,
                               merkle_root):
    envelope = json.dumps(
        [SCOPE_CHECKPOINT_FORMAT, export_id, revision, reg_start, reg_stop],
        ensure_ascii=False,
        separators=(',', ':'),
    ).encode('utf-8')
    return hashlib.sha256(
        b'scope-checkpoint-root-v1\n' + envelope + b'\n' + merkle_root
    ).hexdigest()


def _scope_encode_proof(document, checkpoint_root_hex):
    """Seal a proof document with a keyed tag bound to the trusted root."""
    canonical = json.dumps(
        document, sort_keys=True, separators=(',', ':'), ensure_ascii=False
    ).encode('utf-8')
    tag = hmac.new(
        bytes.fromhex(checkpoint_root_hex), canonical, hashlib.sha256
    ).hexdigest()
    sealed = dict(document)
    sealed['tag'] = tag
    return json.dumps(
        sealed, ensure_ascii=False, separators=(',', ':')
    ).encode('utf-8')


def _scope_verify_proof(proof, *, checkpoint, part_range, leaves):
    """Verify one slice proof against the trusted checkpoint.

    ``leaves`` are the leaf digests recomputed from the staged slice records
    in ascending key order.  Raises :class:`ScopeProofError` on any semantic
    or cryptographic failure.
    """
    cp_eid, cp_revision, cp_start, cp_stop, cp_root = checkpoint
    if not isinstance(proof, bytes):
        raise ScopeProofError('proof must be bytes')
    if len(proof) > MAX_SCOPE_PROOF_BYTES:
        raise ScopeProofError(
            'proof exceeds the %d-byte limit' % MAX_SCOPE_PROOF_BYTES
        )
    try:
        document = json.loads(proof.decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ScopeProofError('proof is not a valid JSON document: %s' % error)
    if not isinstance(document, dict) or document.get('fmt') != SCOPE_PROOF_FORMAT:
        raise ScopeProofError('proof has an unknown format')

    tag = document.get('tag')
    if (
        not isinstance(tag, str)
        or len(tag) != 64
        or any(char not in '0123456789abcdef' for char in tag)
    ):
        raise ScopeProofError('proof is missing a valid authentication tag')
    untagged = {key: value for key, value in document.items() if key != 'tag'}
    canonical = json.dumps(
        untagged, sort_keys=True, separators=(',', ':'), ensure_ascii=False
    ).encode('utf-8')
    expected_tag = hmac.new(
        bytes.fromhex(cp_root), canonical, hashlib.sha256
    ).hexdigest()
    if not hmac.compare_digest(tag, expected_tag):
        raise ScopeProofError(
            'proof authentication tag does not match the trusted checkpoint'
        )

    if document.get('eid') != cp_eid or type(document.get('rev')) is not int \
            or document['rev'] != cp_revision:
        raise ScopeProofError(
            'proof identity does not match the checkpoint export identity'
        )
    registration = document.get('reg')
    if (
        not isinstance(registration, list)
        or len(registration) != 2
        or registration[0] != cp_start
        or registration[1] != cp_stop
    ):
        raise ScopeProofError(
            'proof registration interval does not match the checkpoint'
        )
    claimed = document.get('rng')
    if (
        not isinstance(claimed, list)
        or len(claimed) != 2
        or claimed[0] != part_range[0]
        or claimed[1] != part_range[1]
    ):
        raise ScopeProofError(
            'proof range %r does not match the requested segment %r'
            % (claimed, part_range)
        )

    n = document.get('n')
    lo = document.get('lo')
    hi = document.get('hi')
    if type(n) is not int or type(lo) is not int or type(hi) is not int \
            or not (0 <= lo <= hi <= n):
        raise ScopeProofError('proof carries invalid leaf indices')
    if hi - lo != len(leaves):
        raise ScopeProofError(
            'proof leaf span [%d,%d) does not match %d received records'
            % (lo, hi, len(leaves))
        )

    aux_raw = document.get('aux')
    if not isinstance(aux_raw, list):
        raise ScopeProofError('proof auxiliary structure is invalid')
    aux = {}
    for entry in aux_raw:
        if not isinstance(entry, list) or len(entry) != 3:
            raise ScopeProofError('proof auxiliary entry is invalid')
        node_lo, node_hi, digest_hex = entry
        if (
            type(node_lo) is not int
            or type(node_hi) is not int
            or not (0 <= node_lo < node_hi <= n)
        ):
            raise ScopeProofError('proof auxiliary interval is invalid')
        if (
            not isinstance(digest_hex, str)
            or len(digest_hex) != 64
            or any(char not in '0123456789abcdef' for char in digest_hex)
        ):
            raise ScopeProofError('proof auxiliary digest is invalid')
        interval = (node_lo, node_hi)
        if interval in aux:
            raise ScopeProofError('proof repeats an auxiliary interval')
        aux[interval] = bytes.fromhex(digest_hex)

    if n == 0:
        if lo != 0 or hi != 0 or leaves:
            raise ScopeProofError('empty-tree proof indices are invalid')
        merkle_root = _SCOPE_EMPTY_MERKLE
    else:
        used = set()
        position = 0

        def reconstruct(node_lo, node_hi):
            nonlocal position
            # No overlap with the claimed leaf span: take the authenticated
            # frontier hash supplied by the proof.
            if max(node_lo, lo) >= min(node_hi, hi):
                digest = aux.get((node_lo, node_hi))
                if digest is None:
                    raise ScopeProofError(
                        'proof is missing frontier node [%d,%d)'
                        % (node_lo, node_hi)
                    )
                used.add((node_lo, node_hi))
                return digest
            if lo <= node_lo and node_hi <= hi:
                if node_hi - node_lo == 1:
                    if position >= len(leaves) or node_lo != lo + position:
                        raise ScopeProofError('proof leaf positioning is invalid')
                    digest = leaves[position]
                    position += 1
                    return digest
                mid = (node_lo + node_hi) // 2
                return hashlib.sha256(
                    b'scope-node-v1'
                    + reconstruct(node_lo, mid)
                    + reconstruct(mid, node_hi)
                ).digest()
            mid = (node_lo + node_hi) // 2
            return hashlib.sha256(
                b'scope-node-v1'
                + reconstruct(node_lo, mid)
                + reconstruct(mid, node_hi)
            ).digest()

        merkle_root = reconstruct(0, n)
        if position != len(leaves):
            raise ScopeProofError('proof did not consume every received record')
        if used != set(aux):
            raise ScopeProofError('proof auxiliary coverage is inconsistent')

    expected_root = _scope_checkpoint_root_hex(
        cp_eid, cp_revision, cp_start, cp_stop, merkle_root
    )
    if not hmac.compare_digest(expected_root, cp_root):
        raise ScopeProofError(
            'slice records do not reconstruct the trusted checkpoint root'
        )


class ScopedCatalogReader(RollingCatalogReader):
    """Catalog reader for independently verified multi-region handovers.

    The source side registers one ordinary durable export over an interval and
    can hand out a tiny trusted checkpoint (:meth:`export_checkpoint`) plus
    per-region catalog-v1 slice files with compact Merkle range proofs
    (:meth:`write_scope_slice`).  The receiving side fixes the exact regions
    with :meth:`open_scope_import`, receives the whole group of slices through
    :meth:`stage_scope_import`, and installs the verified union with the
    inherited :meth:`install_import` (one transaction, one revision bump).

    The scope ticket shares the single receiving slot with the original
    :meth:`ImportingCatalogReader.open_import` ticket; ``drop_import`` and
    ``close`` release either kind.
    """

    # -- source side: registration with an exact captured interval --------

    def begin_export(self, start, stop):
        # The new capability tightens endpoint bounds without changing the
        # registration, billing or return semantics of the base method.
        _scope_validate_range(start, stop)
        return super().begin_export(start, stop)

    def _scope_read_registration(self, db, export_id):
        row = db.execute(
            'SELECT revision, confirmed, range_start, range_stop '
            'FROM _exports WHERE export_id = ?',
            (export_id,),
        ).fetchone()
        if row is None:
            raise ValueError('unknown export_id: %r' % export_id)
        revision, confirmed, reg_start, reg_stop = row
        if confirmed:
            raise ValueError(
                'export %r is already confirmed; scoped commitments and '
                'slices are only available while unconfirmed' % export_id
            )
        if reg_start is None or reg_stop is None:
            raise ValueError(
                'export %r was registered before exact interval recording; '
                'its ordinary export still works but scoped commitments and '
                'slices require a new registration' % export_id
            )
        # A registration written by older tooling (or directly) may carry
        # endpoints or captured records outside the new limits.  Ordinary
        # export rules are unaffected; the scoped capability refuses it.
        _scope_validate_range(reg_start, reg_stop)
        return revision, reg_start, reg_stop

    def _scope_iter_items(self, db, export_id):
        """Yield ``(key, raw_body)`` for one registration in key order.

        Enforces the receiving key/body/count bounds while streaming pages so
        a non-conforming legacy registration is rejected by the new APIs.
        """
        offset = 0
        count = 0
        while True:
            rows = db.execute(
                'SELECT i.key, b.body FROM _export_items i '
                'JOIN _export_blobs b ON b.uid = i.uid '
                'WHERE i.export_id = ? ORDER BY i.key LIMIT ? OFFSET ?',
                (export_id, _EXPORT_PAGE, offset),
            ).fetchall()
            if not rows:
                break
            for key, body in rows:
                count += 1
                if count > MAX_IMPORT_RECORDS:
                    raise ValueError(
                        'export %r covers more than %d keys'
                        % (export_id, MAX_IMPORT_RECORDS)
                    )
                if not isinstance(key, str) or not self._valid_key(key):
                    raise ValueError(
                        'export %r contains a key outside the 1..%d UTF-8 '
                        'byte limit' % (export_id, MAX_IMPORT_KEY_BYTES)
                    )
                body = bytes(body)
                if len(body) > MAX_BODY_BYTES:
                    raise ValueError(
                        'export %r contains a body larger than %d bytes'
                        % (export_id, MAX_BODY_BYTES)
                    )
                yield key, body
            offset += len(rows)

    def export_checkpoint(self, export_id):
        """Return the trusted-channel commitment tuple for a registration.

        ``(export_id, revision, start, stop, root)`` where ``root`` is the
        64-character lowercase hex SHA-256 commitment over the export identity,
        revision, exact captured interval and the ordered captured keys and
        raw bodies.  The value is derived only from durable registration rows,
        so rewriting the live catalog or reopening the coordinating instance
        leaves it unchanged.
        """
        self._require_active()
        if not isinstance(export_id, str) or not export_id:
            raise ValueError('export_id must be a nonempty string')
        db = self._connect()
        try:
            revision, reg_start, reg_stop = self._scope_read_registration(
                db, export_id
            )
            leaves = [
                _scope_leaf_digest(key, body)
                for key, body in self._scope_iter_items(db, export_id)
            ]
        finally:
            db.close()
        merkle_root, _nodes = _scope_build_tree(leaves)
        root = _scope_checkpoint_root_hex(
            export_id, revision, reg_start, reg_stop, merkle_root
        )
        return export_id, revision, reg_start, reg_stop, root

    def write_scope_slice(self, export_id, start, stop, destination):
        """Write one region's catalog-v1 slice and return its proof bytes.

        The file keeps the original ``catalog-v1`` header identity and only
        the registration records in the half-open ``[start, stop)`` interval.
        The proof (at most 48 KiB) authenticates the slice's complete ordered
        key/body set against the registration checkpoint.  Destination
        atomicity and temporary-file cleanup follow :meth:`write_export`.
        Writing a slice never records a full-export delivery and never
        confirms the registration.
        """
        self._require_active()
        _scope_validate_range(start, stop)
        destination = os.fspath(destination)
        if not isinstance(destination, str) or not destination:
            raise ValueError('destination must be a nonempty path string')
        directory = os.path.dirname(destination) or '.'

        db = self._connect()
        try:
            revision, reg_start, reg_stop = self._scope_read_registration(
                db, export_id
            )
            if not (reg_start <= start and stop <= reg_stop):
                raise ValueError(
                    'slice interval [%r, %r) is not contained in the '
                    'registration interval [%r, %r)'
                    % (start, stop, reg_start, reg_stop)
                )
        finally:
            db.close()

        tmp_name = None
        try:
            fd, tmp_name = tempfile.mkstemp(
                prefix='.scope-slice-', suffix='.tmp', dir=directory
            )
            leaves = []
            slice_count = 0
            lower_start = None
            lower_stop = None
            with os.fdopen(fd, 'wb') as stream:
                header = json.dumps(
                    ['catalog-v1', export_id, revision],
                    ensure_ascii=True,
                    separators=(',', ':'),
                ) + '\n'
                stream.write(header.encode('ascii'))

                db = self._connect()
                try:
                    for index, (key, body) in enumerate(
                        self._scope_iter_items(db, export_id)
                    ):
                        if lower_start is None and key >= start:
                            lower_start = index
                        if lower_stop is None and key >= stop:
                            lower_stop = index
                        leaves.append(_scope_leaf_digest(key, body))
                        if start <= key < stop:
                            line = json.dumps(
                                [
                                    key,
                                    base64.standard_b64encode(body).decode(
                                        'ascii'
                                    ),
                                ],
                                ensure_ascii=True,
                                separators=(',', ':'),
                            ) + '\n'
                            stream.write(line.encode('ascii'))
                            slice_count += 1
                finally:
                    db.close()
                stream.flush()
                os.fsync(stream.fileno())

            total = len(leaves)
            lo = total if lower_start is None else lower_start
            hi = total if lower_stop is None else lower_stop
            if not (0 <= lo <= hi <= total) or hi - lo != slice_count:
                raise ValueError(
                    'internal scope range index mismatch for %r' % export_id
                )

            merkle_root, nodes = _scope_build_tree(leaves)
            checkpoint_root = _scope_checkpoint_root_hex(
                export_id, revision, reg_start, reg_stop, merkle_root
            )
            proof_document = {
                'fmt': SCOPE_PROOF_FORMAT,
                'eid': export_id,
                'rev': revision,
                'reg': [reg_start, reg_stop],
                'rng': [start, stop],
                'n': total,
                'lo': lo,
                'hi': hi,
                'aux': _scope_range_aux(nodes, total, lo, hi),
            }
            proof = _scope_encode_proof(proof_document, checkpoint_root)
            if len(proof) > MAX_SCOPE_PROOF_BYTES:
                raise ValueError(
                    'scope proof is %d bytes, limit is %d'
                    % (len(proof), MAX_SCOPE_PROOF_BYTES)
                )

            os.replace(tmp_name, destination)
            tmp_name = None
        except BaseException:
            if tmp_name is not None:
                self._unlink(tmp_name)
            raise
        return proof

    # -- receiving side: fenced multi-region ticket ----------------------

    @staticmethod
    def _validate_scope_ranges(ranges):
        if isinstance(ranges, (str, bytes)) or not isinstance(
            ranges, (list, tuple)
        ):
            raise ValueError(
                'ranges must be a list or tuple of 1..%d (start, stop) pairs'
                % MAX_SCOPE_RANGES
            )
        if not 1 <= len(ranges) <= MAX_SCOPE_RANGES:
            raise ValueError(
                'ranges must contain between 1 and %d intervals'
                % MAX_SCOPE_RANGES
            )
        normalized = []
        previous_stop = None
        for entry in ranges:
            if not isinstance(entry, (list, tuple)) or len(entry) != 2:
                raise ValueError('each range must be a (start, stop) pair')
            start, stop = entry
            _scope_validate_range(start, stop)
            if previous_stop is not None and previous_stop > start:
                raise ValueError(
                    'ranges must be in ascending start order and pairwise '
                    'disjoint; adjacent intervals are allowed'
                )
            normalized.append((start, stop))
            previous_stop = stop
        return tuple(normalized)

    @staticmethod
    def _validate_scope_checkpoint(checkpoint):
        if not isinstance(checkpoint, (list, tuple)) or len(checkpoint) != 5:
            raise ValueError(
                'checkpoint must be the 5-tuple '
                '(export_id, revision, start, stop, root)'
            )
        export_id, revision, reg_start, reg_stop, root = checkpoint
        if (
            not isinstance(export_id, str)
            or not 1 <= len(export_id.encode('utf-8'))
            <= MAX_IMPORT_SOURCE_ID_BYTES
        ):
            raise ValueError(
                'checkpoint export_id must be a string of 1..%d UTF-8 bytes'
                % MAX_IMPORT_SOURCE_ID_BYTES
            )
        if (
            type(revision) is not int
            or revision < 0
            or revision > MAX_IMPORT_REVISION
        ):
            raise ValueError(
                'checkpoint revision must be an integer in [0, 2^63-1]'
            )
        _scope_validate_range(reg_start, reg_stop)
        if not _scope_valid_root(root):
            raise ValueError(
                'checkpoint root must be 64 lowercase hex characters'
            )
        return (
            export_id,
            revision,
            reg_start,
            reg_stop,
            root,
        )

    def open_scope_import(self, ranges, checkpoint):
        """Fence the exact authorized regions against the trusted checkpoint.

        The 1..8 ranges must be ascending, pairwise disjoint (adjacency is
        allowed), use 1..64 UTF-8 byte endpoints, and lie inside the
        checkpoint's registration interval.  Returns an in-process ticket
        sharing the single receiving slot with :meth:`open_import`.
        """
        self._require_active()
        normalized_ranges = self._validate_scope_ranges(ranges)
        cp = self._validate_scope_checkpoint(checkpoint)
        _cp_eid, _cp_rev, cp_start, cp_stop, _cp_root = cp
        for start, stop in normalized_ranges:
            if not (cp_start <= start and stop <= cp_stop):
                raise ValueError(
                    'scope range [%r, %r) is outside the checkpoint interval '
                    '[%r, %r)' % (start, stop, cp_start, cp_stop)
                )
        if self._ticket is not None:
            raise ReadFull('another import ticket is still outstanding')

        db = self._connect(timeout=_LOCK_TIMEOUT_SECONDS)
        try:
            db.execute('BEGIN IMMEDIATE')
            scoped = {}
            for start, stop in normalized_ranges:
                range_keys = [
                    key
                    for (key,) in db.execute(
                        'SELECT key FROM objects WHERE key >= ? AND key < ? '
                        'ORDER BY key',
                        (start, stop),
                    ).fetchall()
                ]
                for key in range_keys:
                    if not self._valid_key(key):
                        raise ValueError(
                            'range contains a key longer than %d UTF-8 bytes'
                            % MAX_IMPORT_KEY_BYTES
                        )
                # Repair first so the snapshot stores the exact current
                # incarnation uid for every fenced key.
                self._repair_current(db, range_keys)
                for key, uid in db.execute(
                    'SELECT o.key, v.uid FROM objects o '
                    'JOIN _versions v ON v.key = o.key AND v.end_rev IS NULL '
                    'WHERE o.key >= ? AND o.key < ?',
                    (start, stop),
                ).fetchall():
                    scoped[key] = uid
            db.execute('COMMIT')
        except Exception:
            try:
                db.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            raise
        finally:
            db.close()

        self._ticket_seq += 1
        ticket = 'import-%d' % self._ticket_seq
        self._ticket = {
            'ticket': ticket,
            'kind': 'scope',
            'ranges': normalized_ranges,
            'start': normalized_ranges[0][0],
            'stop': normalized_ranges[-1][1],
            'checkpoint': cp,
            'scoped': scoped,
            'touched': set(),
            'verified': False,
            'attempts': 0,
            'staging_path': None,
            'export_id': cp[0],
            'source_revision': cp[1],
            'key_count': 0,
        }
        return ticket

    def _note_published(self, keys):
        """Track real local writes only inside the ticket's authorized ranges."""
        state = self._ticket
        if state is None:
            return
        ranges = state.get('ranges')
        if ranges is None:
            super()._note_published(keys)
            return
        touched = state['touched']
        for key in keys:
            for start, stop in ranges:
                if start <= key < stop:
                    touched.add(key)
                    break

    def _ingest_scope_part(self, source, staging, state, part_range,
                           record_total, budget_base):
        """Stream one scope slice into a private attempt staging database.

        Wire limits and line handling match the single-range receiver; the
        header identity is checked against the trusted checkpoint and an
        identity mismatch is a :class:`ScopeProofError`.
        """
        start, stop = part_range
        cp_eid, cp_revision, _cp_start, _cp_stop, _cp_root = state[
            'checkpoint'
        ]
        read = getattr(source, 'read', None)
        if not callable(read):
            raise ValueError('source must provide a read(n) method')

        received = 0
        record_count = 0
        header_seen = False
        previous_key = None
        buffer = b''
        while True:
            chunk = read(MAX_IMPORT_READ_BYTES // 2)
            if chunk is None or not isinstance(chunk, bytes):
                raise ImportFormatError('source.read returned non-bytes data')
            if not chunk:
                break
            received += len(chunk)
            buffer += chunk
            while True:
                newline = buffer.find(b'\n')
                if newline < 0:
                    if len(buffer) > MAX_IMPORT_LINE_BYTES:
                        raise ImportFormatError(
                            'stream line exceeds %d bytes'
                            % MAX_IMPORT_LINE_BYTES
                        )
                    break
                line = buffer[:newline + 1]
                buffer = buffer[newline + 1:]
                if len(line) > MAX_IMPORT_LINE_BYTES:
                    raise ImportFormatError(
                        'stream line exceeds %d bytes'
                        % MAX_IMPORT_LINE_BYTES
                    )
                if not line.isascii():
                    raise ImportFormatError('stream lines must be ASCII JSON')
                payload = line[:-1]
                try:
                    parsed = json.loads(payload)
                except (json.JSONDecodeError, UnicodeDecodeError) as error:
                    raise ImportFormatError('invalid JSON line: %s' % error)
                if not header_seen:
                    if (
                        not isinstance(parsed, list)
                        or len(parsed) != 3
                        or parsed[0] != 'catalog-v1'
                        or not isinstance(parsed[1], str)
                        or type(parsed[2]) is not int
                    ):
                        raise ImportFormatError('invalid catalog-v1 header')
                    if parsed[1] != cp_eid or parsed[2] != cp_revision:
                        raise ScopeProofError(
                            'slice header identity (%r, %r) does not match '
                            'the trusted checkpoint (%r, %r)'
                            % (parsed[1], parsed[2], cp_eid, cp_revision)
                        )
                    header_seen = True
                    continue
                if (
                    not isinstance(parsed, list)
                    or len(parsed) != 2
                    or not isinstance(parsed[0], str)
                    or not isinstance(parsed[1], str)
                ):
                    raise ImportFormatError('invalid catalog record line')
                key, blob = parsed
                if not self._valid_key(key):
                    raise ImportFormatError(
                        'record key must be 1..%d UTF-8 bytes'
                        % MAX_IMPORT_KEY_BYTES
                    )
                if not (start <= key < stop):
                    raise ImportFormatError(
                        'record key %r falls outside the slice range %r'
                        % (key, part_range)
                    )
                if previous_key is not None and not key > previous_key:
                    raise ImportFormatError(
                        'record keys must be strictly ascending'
                    )
                try:
                    body = base64.b64decode(blob, validate=True)
                except (binascii.Error, ValueError) as error:
                    raise ImportFormatError(
                        'invalid standard base64 body: %s' % error
                    )
                if len(body) > MAX_BODY_BYTES:
                    raise ImportFormatError(
                        'record body exceeds %d bytes' % MAX_BODY_BYTES
                    )
                record_count += 1
                record_total[0] += 1
                if record_total[0] > MAX_IMPORT_RECORDS:
                    raise ImportFormatError(
                        'all scope segments together carry more than %d '
                        'records' % MAX_IMPORT_RECORDS
                    )
                staging.execute(
                    'INSERT INTO items(seq, key, body) VALUES(?, ?, ?)',
                    (record_count, key, body),
                )
                previous_key = key
                if (
                    self._staging_logical_bytes()
                    > budget_base + received + _IMPORT_STAGING_HEADROOM
                ):
                    raise ImportFormatError(
                        'staging exceeded the received-byte budget'
                    )
        if not header_seen:
            raise ImportFormatError(
                'stream ended before the catalog-v1 header'
            )
        if buffer:
            raise ImportFormatError('stream ends without a final newline')
        return record_count, received

    def _scope_read_leaf_digests(self, path):
        staging = sqlite3.connect(path, isolation_level=None)
        try:
            leaves = []
            for key, body in staging.execute(
                'SELECT key, body FROM items ORDER BY seq'
            ):
                leaves.append(_scope_leaf_digest(key, bytes(body)))
            return leaves
        finally:
            staging.close()

    def stage_scope_import(self, ticket, parts):
        """Receive and cryptographically verify the whole segment group.

        ``parts`` is a list/tuple of ``(start, stop, source, proof)`` in
        arbitrary order; every fenced range must appear exactly once.  All
        streams are parsed into private staging databases first, then every
        proof is checked against the ticket's trusted checkpoint.  Only when
        the entire group verifies is one combined staging database published
        and the ticket marked verified.  Any failure discards this attempt's
        staging and leaves the ticket ready to receive the full group again.

        Returns ``(export_id, source_revision, total_keys)``.
        """
        self._require_active()
        state = self._require_ticket(ticket)
        if state.get('kind') != 'scope':
            raise ValueError('ticket is not a scope import ticket')
        if state['verified']:
            raise ValueError('ticket already verified; open a new scope import')
        if isinstance(parts, (str, bytes)) or not isinstance(parts, (list, tuple)):
            raise ValueError(
                'parts must be a list or tuple of (start, stop, source, proof)'
            )

        # Phase 1: Python-level argument shape.  These are caller/programming
        # errors, matching the rest of the receiver API.
        shaped = []
        for part in parts:
            if not isinstance(part, (list, tuple)) or len(part) != 4:
                raise ValueError(
                    'each part must be a (start, stop, source, proof) tuple'
                )
            start, stop, source, proof = part
            _scope_validate_range(start, stop)
            read = getattr(source, 'read', None)
            if not callable(read):
                raise ValueError('source must provide a read(n) method')
            if not isinstance(proof, bytes):
                raise ValueError('proof must be bytes')
            shaped.append((start, stop, source, proof))

        # Phase 2: exact range combination fixed by the ticket.  Semantic
        # mismatches against the trusted fencing are ScopeProofError.
        ranges = state['ranges']
        range_set = set(ranges)
        by_range = {}
        for start, stop, source, proof in shaped:
            part_range = (start, stop)
            if part_range not in range_set:
                raise ScopeProofError(
                    'part range %r is not one of the fenced ranges %r'
                    % (part_range, ranges)
                )
            if part_range in by_range:
                raise ScopeProofError(
                    'duplicate slice for fenced range %r' % (part_range,)
                )
            if len(proof) > MAX_SCOPE_PROOF_BYTES:
                raise ScopeProofError(
                    'proof for range %r exceeds the %d-byte limit'
                    % (part_range, MAX_SCOPE_PROOF_BYTES)
                )
            by_range[part_range] = (source, proof)
        missing = [rng for rng in ranges if rng not in by_range]
        if missing or len(by_range) != len(ranges):
            raise ScopeProofError(
                'every fenced range needs exactly one slice; missing %r'
                % (missing,)
            )

        attempt_paths = []
        part_artifacts = []
        record_total = [0]
        group_received = 0
        succeeded = False
        try:
            # Phase 3: structurally read every slice into its own attempt DB.
            for part_range in ranges:
                source, _proof = by_range[part_range]
                staging, attempt_path = self._open_staging_db(state)
                attempt_paths.append(attempt_path)
                try:
                    count, received = self._ingest_scope_part(
                        source,
                        staging,
                        state,
                        part_range,
                        record_total,
                        group_received,
                    )
                finally:
                    staging.close()
                group_received += received
                part_artifacts.append(
                    (part_range, attempt_path, count, _proof)
                )

            # Phase 4: exhaustiveness and body integrity under the checkpoint.
            for part_range, attempt_path, count, proof in part_artifacts:
                leaves = self._scope_read_leaf_digests(attempt_path)
                if len(leaves) != count:
                    raise ScopeProofError(
                        'staged record count for %r changed during verification'
                        % (part_range,)
                    )
                _scope_verify_proof(
                    proof,
                    checkpoint=state['checkpoint'],
                    part_range=part_range,
                    leaves=leaves,
                )

            # Phase 5: combine the verified slices into the single staging DB
            # that the inherited install_import attaches as ``imp``.  Rows are
            # copied inside SQLite so bodies never pass through Python.
            combined_staging, combined_attempt = self._open_staging_db(state)
            attempt_paths.append(combined_attempt)
            try:
                seq_offset = 0
                for part_range, attempt_path, count, _proof in part_artifacts:
                    combined_staging.execute(
                        'ATTACH DATABASE ? AS partdb', (attempt_path,)
                    )
                    try:
                        combined_staging.execute(
                            'INSERT INTO items(seq, key, body) '
                            'SELECT ? + seq, key, body FROM partdb.items '
                            'ORDER BY seq',
                            (seq_offset,),
                        )
                    finally:
                        combined_staging.execute('DETACH DATABASE partdb')
                    seq_offset += count
            finally:
                combined_staging.close()

            final_path = self._staging_path(
                '.import-%s.sqlite' % state['ticket']
            )
            os.replace(combined_attempt, final_path)
            for _part_range, attempt_path, _count, _proof in part_artifacts:
                self._unlink(attempt_path)
            attempt_paths = []

            state['staging_path'] = final_path
            state['verified'] = True
            state['export_id'] = state['checkpoint'][0]
            state['source_revision'] = state['checkpoint'][1]
            state['key_count'] = record_total[0]
            succeeded = True
            return (
                state['export_id'],
                state['source_revision'],
                record_total[0],
            )
        finally:
            if not succeeded:
                # A failed group leaves no staging behind; the same ticket can
                # receive a fresh complete group.
                for path in attempt_paths:
                    self._unlink(path)
                for _part_range, attempt_path, _count, _proof in part_artifacts:
                    self._unlink(attempt_path)

