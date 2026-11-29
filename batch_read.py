"""Batch concurrent cache-free reads against a keyed backend."""

import asyncio
import sqlite3
from collections import OrderedDict
from contextlib import closing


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
