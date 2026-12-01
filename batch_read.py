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


class ImportCapacity(Exception):
    """Raised when an install would grow the catalog past the key ceiling."""

    def __init__(self, required_keys, limit):
        self.required_keys = required_keys
        self.limit = limit
        super().__init__(
            'install would hold %d keys, limit is %d' % (required_keys, limit)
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
        self._revision = new_revision
        if effective:
            self._note_published(effective.keys())
        return new_revision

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
                'confirmed INTEGER NOT NULL, last_digest TEXT)'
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
                'INSERT INTO _exports(export_id, revision, confirmed, last_digest) '
                'VALUES(?, ?, 0, NULL)',
                (export_id, revision),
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

            decisions = db.execute(
                'SELECT key, status FROM decision ORDER BY key'
            ).fetchall()
            effective = db.execute(
                "SELECT COUNT(*) FROM decision "
                "WHERE status IN ('installed', 'removed')"
            ).fetchone()[0]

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
