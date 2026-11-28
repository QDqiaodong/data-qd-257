"""Stable rendezvous placement backed by independent SQLite shards."""

import hashlib
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path


class ShardUnavailable(RuntimeError):
    pass


def _identity(db):
    return db.execute("SELECT name FROM shard_identity WHERE slot = 1").fetchone()


def initialize_node(path, name):
    if not isinstance(name, str) or not name:
        raise ValueError("node name must be a nonempty string")
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("CREATE TABLE IF NOT EXISTS shard_identity "
                   "(slot INTEGER PRIMARY KEY CHECK(slot = 1), name TEXT NOT NULL)")
        db.execute("INSERT OR IGNORE INTO shard_identity VALUES (1, ?)", (name,))
        if _identity(db) != (name,):
            raise ValueError("database belongs to a different node")
        db.execute("CREATE TABLE IF NOT EXISTS entries (key TEXT PRIMARY KEY, value BLOB NOT NULL)")


class ShardMap:
    def __init__(self, nodes):
        if not nodes or any(not isinstance(name, str) or not name for name in nodes):
            raise ValueError("expected a nonempty map of node names to database files")
        self._nodes = {name: Path(path).resolve() for name, path in nodes.items()}
        if len(set(self._nodes.values())) != len(self._nodes):
            raise ValueError("nodes require distinct database paths")
        self._salts = {name: name.encode("utf-8") for name in self._nodes}

    def owner(self, key):
        if not isinstance(key, str) or not key:
            raise ValueError("key must be a nonempty string")
        digest = hashlib.sha256(key.encode("utf-8")).digest()
        return max(self._nodes, key=lambda name: (hashlib.sha256(digest + self._salts[name]).digest(), name))

    @contextmanager
    def _open(self, owner):
        try:
            with closing(sqlite3.connect(self._nodes[owner].as_uri() + "?mode=rw", uri=True)) as db, db:
                if _identity(db) != (owner,):
                    raise ShardUnavailable(f"shard {owner!r} has the wrong identity")
                yield db
        except sqlite3.Error as error:
            raise ShardUnavailable(f"shard {owner!r}: {error}") from error

    def put(self, key, value):
        if not isinstance(value, bytes):
            raise ValueError("value must be bytes")
        owner = self.owner(key)
        with self._open(owner) as db:
            db.execute("INSERT INTO entries VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                       (key, value))
        return owner

    def get(self, key):
        with self._open(self.owner(key)) as db:
            row = db.execute("SELECT value FROM entries WHERE key = ?", (key,)).fetchone()
        return None if row is None else row[0]
