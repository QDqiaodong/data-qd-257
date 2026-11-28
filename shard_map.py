"""Stable rendezvous placement backed by independent SQLite shards."""

import hashlib
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path

MAX_KEY_BYTES = 256
MAX_VALUE_BYTES = 64 * 1024
MAX_DRAIN_BATCH = 256
MAX_MANAGED_NODES = 16
MIN_MANAGED_NODES = 2


class ShardUnavailable(RuntimeError):
    pass


class DrainIncomplete(RuntimeError):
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
    def __init__(self, nodes, *, state_path=None):
        if not nodes or any(not isinstance(name, str) or not name for name in nodes):
            raise ValueError("expected a nonempty map of node names to database files")
        self._nodes = {name: Path(path).resolve() for name, path in nodes.items()}
        if len(set(self._nodes.values())) != len(self._nodes):
            raise ValueError("nodes require distinct database paths")
        self._salts = {name: name.encode("utf-8") for name in self._nodes}
        self._managed = state_path is not None
        if self._managed:
            if not (MIN_MANAGED_NODES <= len(self._nodes) <= MAX_MANAGED_NODES):
                raise ValueError("managed maps require between 2 and 16 nodes")
            self._state_path = str(Path(state_path).resolve())
            if self._state_path in {str(shard) for shard in self._nodes.values()}:
                raise ValueError("state_path must be different from every shard path")
            self._open_or_init_state()

    # ------------------------------------------------------------------ state

    def _require_managed(self):
        if not self._managed:
            raise ValueError("drain operations require a managed ShardMap (state_path)")

    def _state_connect(self):
        return closing(sqlite3.connect(self._state_path, timeout=30.0, isolation_level=None))

    def _open_or_init_state(self):
        path = Path(self._state_path)
        fresh = not path.exists() or path.stat().st_size == 0
        with self._state_connect() as db:
            if fresh:
                db.execute("BEGIN IMMEDIATE")
                db.execute("CREATE TABLE meta (slot INTEGER PRIMARY KEY CHECK(slot = 1), "
                           "phase TEXT NOT NULL, draining_node TEXT, "
                           "scanned INTEGER NOT NULL DEFAULT 0, "
                           "cursor INTEGER NOT NULL DEFAULT 0)")
                db.execute("CREATE TABLE config_nodes (name TEXT PRIMARY KEY, path TEXT NOT NULL)")
                db.execute("CREATE TABLE migration (key TEXT PRIMARY KEY, "
                           "ver INTEGER NOT NULL, copied_ver INTEGER NOT NULL)")
                db.executemany("INSERT INTO config_nodes(name, path) VALUES (?, ?)",
                               ((name, str(shard)) for name, shard in self._nodes.items()))
                db.execute("INSERT INTO meta(slot, phase, draining_node, scanned, cursor) "
                           "VALUES (1, 'idle', NULL, 0, 0)")
                db.execute("COMMIT")
                return
            try:
                stored = dict(db.execute("SELECT name, path FROM config_nodes").fetchall())
                if set(stored) != set(self._nodes) or any(
                        stored[name] != str(self._nodes[name]) for name in stored):
                    raise ValueError(
                        "managed state was created with a different node configuration")
                db.execute(
                    "SELECT phase, draining_node, scanned, cursor FROM meta WHERE slot = 1"
                ).fetchone()
                db.execute("SELECT key, ver, copied_ver FROM migration LIMIT 0").fetchall()
            except sqlite3.Error as error:
                raise ValueError("managed state database is not valid") from error

    def _read_meta(self, db):
        row = db.execute(
            "SELECT phase, draining_node, scanned, cursor FROM meta WHERE slot = 1"
        ).fetchone()
        if row is None:
            raise ValueError("managed state database is not valid")
        return row

    # ---------------------------------------------------------------- routing

    def _rendezvous(self, key, names):
        digest = hashlib.sha256(key.encode("utf-8")).digest()
        return max(names, key=lambda name:
                   (hashlib.sha256(digest + self._salts[name]).digest(), name))

    def _check_key(self, key):
        if not isinstance(key, str) or not key:
            raise ValueError("key must be a nonempty string")
        if self._managed and len(key.encode("utf-8")) > MAX_KEY_BYTES:
            raise ValueError(f"key must be at most {MAX_KEY_BYTES} UTF-8 bytes")

    def _check_value(self, value):
        if not isinstance(value, bytes):
            raise ValueError("value must be bytes")
        if self._managed and len(value) > MAX_VALUE_BYTES:
            raise ValueError(f"value must be at most {MAX_VALUE_BYTES} bytes")

    def _active_names(self, phase, draining):
        if phase == "switched":
            return tuple(name for name in self._nodes if name != draining)
        return tuple(self._nodes)

    def owner(self, key):
        self._check_key(key)
        if not self._managed:
            return self._rendezvous(key, tuple(self._nodes))
        with self._state_connect() as db:
            phase, draining, _, _ = self._read_meta(db)
        return self._rendezvous(key, self._active_names(phase, draining))

    # ----------------------------------------------------------------- shards

    @contextmanager
    def _open(self, owner):
        try:
            with closing(sqlite3.connect(self._nodes[owner].as_uri() + "?mode=rw",
                                         uri=True)) as db, db:
                if _identity(db) != (owner,):
                    raise ShardUnavailable(f"shard {owner!r} has the wrong identity")
                yield db
        except sqlite3.Error as error:
            raise ShardUnavailable(f"shard {owner!r}: {error}") from error

    def _check_node_identity(self, name):
        with self._open(name):
            pass

    # -------------------------------------------------------------------- K/V

    def put(self, key, value):
        self._check_key(key)
        self._check_value(value)
        if not self._managed:
            owner = self._rendezvous(key, tuple(self._nodes))
            with self._open(owner) as db:
                db.execute("INSERT INTO entries VALUES (?, ?) "
                           "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                           (key, value))
            return owner

        with self._state_connect() as state:
            phase, draining, _, _ = self._read_meta(state)
            switched = phase == "switched"
            names = self._active_names(phase, draining)
            owner = self._rendezvous(key, names)
            with self._open(owner) as db:
                db.execute("INSERT INTO entries VALUES (?, ?) "
                           "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                           (key, value))
            if not switched and owner == draining:
                state.execute(
                    "INSERT INTO migration(key, ver, copied_ver) VALUES (?, 1, 0) "
                    "ON CONFLICT(key) DO UPDATE SET ver = ver + 1", (key,))
            return owner

    def get(self, key):
        self._check_key(key)
        if self._managed:
            with self._state_connect() as state:
                phase, draining, _, _ = self._read_meta(state)
            owner = self._rendezvous(key, self._active_names(phase, draining))
        else:
            owner = self._rendezvous(key, tuple(self._nodes))
        with self._open(owner) as db:
            row = db.execute("SELECT value FROM entries WHERE key = ?", (key,)).fetchone()
        return None if row is None else row[0]

    # ------------------------------------------------------------- maintenance

    def begin_drain(self, node):
        self._require_managed()
        if not isinstance(node, str) or node not in self._nodes:
            raise ValueError("unknown node")
        with self._state_connect() as db:
            phase, current, _, _ = self._read_meta(db)
            if phase == "switched":
                raise ValueError("a drain has already been completed")
            if phase == "draining":
                if current == node:
                    return None  # idempotent retry
                raise ValueError("another node is already draining")
            self._check_node_identity(node)
            db.execute("BEGIN IMMEDIATE")
            db.execute("UPDATE meta SET phase = 'draining', draining_node = ? WHERE slot = 1",
                       (node,))
            db.execute("COMMIT")
        return None

    # Candidate predicate: never seen by the drain, or copied once but rewritten.
    _CANDIDATE_WHERE = "(m.key IS NULL OR m.copied_ver < m.ver)"

    def drain_step(self, limit):
        self._require_managed()
        if isinstance(limit, bool) or not isinstance(limit, int) or not (1 <= limit <= MAX_DRAIN_BATCH):
            raise ValueError(f"limit must be an int between 1 and {MAX_DRAIN_BATCH}")
        with self._state_connect() as state:
            phase, draining, scanned, cursor = self._read_meta(state)
        if phase == "switched":
            return {}
        if phase != "draining":
            raise ValueError("drain has not been started")

        remaining = tuple(name for name in self._nodes if name != draining)
        results = {}
        with self._open(draining) as source:
            source.execute("ATTACH DATABASE ? AS drain_state", (self._state_path,))
            join = ("FROM entries e "
                    "LEFT JOIN drain_state.migration m ON m.key = e.key "
                    f"WHERE {self._CANDIDATE_WHERE} ")
            # First bounded probe: continue just after the persisted rowid cursor.
            rows = source.execute(
                "SELECT e.rowid, e.key " + join +
                "AND e.rowid > ? ORDER BY e.rowid LIMIT ?",
                (cursor, limit)).fetchall()
            wrapped = False
            if len(rows) < limit:
                # Second bounded probe wraps around so a blocked prefix cannot
                # starve later keys when callers keep using small batches.
                head = source.execute(
                    "SELECT e.rowid, e.key " + join +
                    "AND e.rowid <= ? ORDER BY e.rowid LIMIT ?",
                    (cursor, limit - len(rows))).fetchall()
                rows.extend(head)
                wrapped = True
            if not rows:
                # No pending candidate anywhere: the whole source is covered.
                with self._state_connect() as state:
                    state.execute("UPDATE meta SET scanned = 1, cursor = 0 WHERE slot = 1")
                return results
            for rowid, key in rows:
                with self._state_connect() as state:
                    state.execute(
                        "INSERT OR IGNORE INTO migration(key, ver, copied_ver) VALUES (?, 1, 0)",
                        (key,))
                    ver = state.execute("SELECT ver FROM migration WHERE key = ?",
                                        (key,)).fetchone()[0]
                value = source.execute(
                    "SELECT value FROM entries WHERE key = ?", (key,)).fetchone()[0]
                target = self._rendezvous(key, remaining)
                try:
                    with self._open(target) as target_db:
                        target_db.execute(
                            "INSERT INTO entries VALUES (?, ?) "
                            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                            (key, value))
                except ShardUnavailable:
                    results[key] = "blocked"
                    continue
                with self._state_connect() as state:
                    state.execute(
                        "UPDATE migration SET copied_ver = ver WHERE key = ?", (key,))
                results[key] = "copied"
            last_rowid = rows[-1][0]
            # Full coverage only when both segments were probed and neither
            # was truncated by the budget; a filled batch may still hide
            # candidates behind its last row.
            fully_covered = wrapped and len(rows) < limit
            with self._state_connect() as state:
                if fully_covered:
                    state.execute("UPDATE meta SET scanned = 1, cursor = ? WHERE slot = 1",
                                  (last_rowid,))
                else:
                    state.execute("UPDATE meta SET cursor = ? WHERE slot = 1", (last_rowid,))
        return results

    def finish_drain(self):
        self._require_managed()
        with self._state_connect() as db:
            phase, draining, scanned, _ = self._read_meta(db)
            if phase == "switched":
                return tuple(sorted(name for name in self._nodes if name != draining))
            if phase != "draining":
                raise ValueError("drain has not been started")

            if not scanned:
                raise DrainIncomplete("source shard has not been fully scanned yet")
            pending = db.execute(
                "SELECT 1 FROM migration WHERE copied_ver < ver LIMIT 1").fetchone()
            if pending is not None:
                raise DrainIncomplete("some keys are missing or stale on their target shard")

            remaining = tuple(name for name in self._nodes if name != draining)
            for name in remaining:
                self._check_node_identity(name)

            db.execute("BEGIN IMMEDIATE")
            db.execute("UPDATE meta SET phase = 'switched' WHERE slot = 1")
            db.execute("COMMIT")
            return tuple(sorted(remaining))
