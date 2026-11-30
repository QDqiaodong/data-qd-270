"""Batch concurrent cache-free reads against a keyed backend.

``BatchReader`` batches independent single-key callers.  ``CatalogBatchReader``
adds multi-key read groups that keep a consistent view while the same local
catalog keeps accepting publishes.
"""

import asyncio
import sqlite3
from collections import OrderedDict
from contextlib import closing

MAX_GROUP_KEYS = 32
MAX_GROUPS = 64
MAX_PUBLISH_KEYS = 128
MAX_BODY_BYTES = 64 * 1024
MAX_CATALOG_KEYS = 4096
MAX_RETAINED_BYTES = 8 * 1024 * 1024
_LOCK_TIMEOUT_SECONDS = 0.1


class ReadFull(Exception):
    """Raised when too many read groups are outstanding."""


class RetentionFull(Exception):
    """Raised when a publish would retain more old bodies than allowed."""

    def __init__(self, required_bytes, limit):
        self.required_bytes = required_bytes
        self.limit = limit
        super().__init__(
            'publish would retain %d bytes, limit is %d' % (required_bytes, limit)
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
                'uid INTEGER PRIMARY KEY AUTOINCREMENT, '
                'key TEXT NOT NULL, body BLOB NOT NULL, '
                'start_rev INTEGER NOT NULL, end_rev INTEGER, '
                'body_len INTEGER NOT NULL)'
            )
            db.execute(
                'CREATE INDEX IF NOT EXISTS _versions_key '
                'ON _versions(key, end_rev)'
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
            for key, body in db.execute('SELECT key, body FROM objects').fetchall():
                current = db.execute(
                    'SELECT uid, body FROM _versions '
                    'WHERE key = ? AND end_rev IS NULL',
                    (key,),
                ).fetchone()
                if current is not None and current[1] == body:
                    continue
                if current is not None:
                    db.execute(
                        'UPDATE _versions SET end_rev = ? WHERE uid = ?',
                        (revision, current[0]),
                    )
                db.execute(
                    'INSERT INTO _versions(key, body, start_rev, end_rev, body_len) '
                    'VALUES(?, ?, ?, NULL, ?)',
                    (key, body, revision, len(body)),
                )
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
                    cursor = db.execute(
                        'INSERT INTO _versions'
                        '(key, body, start_rev, end_rev, body_len) '
                        'VALUES(?, ?, ?, NULL, ?)',
                        (key, current[0], self._revision, len(current[0])),
                    )
                    uids[key] = cursor.lastrowid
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
                    db.execute(
                        'INSERT INTO _versions'
                        '(key, body, start_rev, end_rev, body_len) '
                        'VALUES(?, ?, ?, NULL, ?)',
                        (key, body, new_revision, len(body)),
                    )
            # No future group can bind to a superseded incarnation, so any
            # ended version that no live group still needs can be reclaimed.
            if demanded:
                placeholders = ','.join('?' for _ in demanded)
                db.execute(
                    'DELETE FROM _versions WHERE end_rev IS NOT NULL '
                    'AND uid NOT IN (%s)' % placeholders,
                    tuple(demanded),
                )
            else:
                db.execute('DELETE FROM _versions WHERE end_rev IS NOT NULL')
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
        return new_revision
