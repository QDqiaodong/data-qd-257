"""Stable rendezvous placement backed by independent SQLite shards."""

import base64
import hashlib
import json
import secrets
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path

MAX_KEY_BYTES = 256
MAX_VALUE_BYTES = 64 * 1024
MAX_DRAIN_BATCH = 256
MAX_MANAGED_NODES = 16
MIN_MANAGED_NODES = 2
MAX_BATCH_KEYS = 8
MAX_PAGE_LIMIT = 64
MAX_MIRROR_BUDGET = 128
MAX_BUSINESS_KEYS = 100_000
_BASELINE_INSERT_CHUNK = 500


class ShardUnavailable(RuntimeError):
    pass


class DrainIncomplete(RuntimeError):
    pass


class BatchConflict(RuntimeError):
    pass


class MirrorExpired(RuntimeError):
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
            raise ValueError("this operation requires a managed ShardMap (state_path)")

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
                           "cursor INTEGER NOT NULL DEFAULT 0, "
                           "next_revision INTEGER NOT NULL DEFAULT 0, "
                           "key_count INTEGER NOT NULL DEFAULT 0)")
                db.execute("CREATE TABLE config_nodes (name TEXT PRIMARY KEY, path TEXT NOT NULL)")
                db.execute("CREATE TABLE migration (key TEXT PRIMARY KEY, "
                           "ver INTEGER NOT NULL, copied_ver INTEGER NOT NULL)")
                db.executemany("INSERT INTO config_nodes(name, path) VALUES (?, ?)",
                               ((name, str(shard)) for name, shard in self._nodes.items()))
                db.execute("INSERT INTO meta(slot, phase, draining_node, scanned, cursor, "
                           "next_revision, key_count) VALUES (1, 'idle', NULL, 0, 0, 0, 0)")
                self._create_mirror_tables(db)
                db.execute("COMMIT")
                return
            try:
                stored = dict(db.execute("SELECT name, path FROM config_nodes").fetchall())
                if set(stored) != set(self._nodes) or any(
                        stored[name] != str(self._nodes[name]) for name in stored):
                    raise ValueError(
                        "managed state was created with a different node configuration")
                db.execute(
                    "SELECT phase, draining_node, scanned, cursor, next_revision, "
                    "key_count FROM meta WHERE slot = 1"
                ).fetchone()
                db.execute("SELECT key, ver, copied_ver FROM migration LIMIT 0").fetchall()
            except sqlite3.OperationalError:
                # State written by an earlier schema version: upgrade in place.
                columns = {row[1] for row in db.execute("PRAGMA table_info(meta)").fetchall()}
                if "next_revision" not in columns:
                    db.execute("ALTER TABLE meta ADD COLUMN "
                               "next_revision INTEGER NOT NULL DEFAULT 0")
                if "key_count" not in columns:
                    db.execute("ALTER TABLE meta ADD COLUMN "
                               "key_count INTEGER NOT NULL DEFAULT 0")
                self._create_mirror_tables(db)
                # Legacy state may already hold business data written before the
                # counter existed: backfill the count from the active shards.
                phase, draining, _, _, _, _ = db.execute(
                    "SELECT phase, draining_node, scanned, cursor, next_revision, "
                    "key_count FROM meta WHERE slot = 1").fetchone()
                active = self._active_names(phase, draining)
                if db.execute("SELECT key_count FROM meta WHERE slot = 1").fetchone()[0] == 0:
                    total = 0
                    for name in active:
                        with self._open(name) as shard:
                            total += shard.execute(
                                "SELECT COUNT(*) FROM entries").fetchone()[0]
                    db.execute("UPDATE meta SET key_count = ? WHERE slot = 1", (total,))
                db.execute(
                    "SELECT phase, draining_node, scanned, cursor, next_revision, "
                    "key_count FROM meta WHERE slot = 1"
                ).fetchone()
            except sqlite3.Error as error:
                raise ValueError("managed state database is not valid") from error

    @staticmethod
    def _create_mirror_tables(db):
        db.execute("CREATE TABLE IF NOT EXISTS commits "
                   "(rev INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
        db.execute("CREATE TABLE IF NOT EXISTS mirrors ("
                   "token TEXT PRIMARY KEY, budget INTEGER NOT NULL, "
                   "base_revision INTEGER NOT NULL, sealed INTEGER NOT NULL, "
                   "expired INTEGER NOT NULL, seal_revision INTEGER)")
        db.execute("CREATE TABLE IF NOT EXISTS mirror_baseline ("
                   "token TEXT NOT NULL, key BLOB NOT NULL, value BLOB NOT NULL, "
                   "PRIMARY KEY(token, key)) WITHOUT ROWID")

    def _read_meta(self, db):
        row = db.execute(
            "SELECT phase, draining_node, scanned, cursor, next_revision, key_count "
            "FROM meta WHERE slot = 1"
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

    @staticmethod
    def _check_page_limit(limit):
        if isinstance(limit, bool) or not isinstance(limit, int) \
                or not (1 <= limit <= MAX_PAGE_LIMIT):
            raise ValueError(f"limit must be an int between 1 and {MAX_PAGE_LIMIT}")

    def _active_names(self, phase, draining):
        if phase == "switched":
            return tuple(name for name in self._nodes if name != draining)
        return tuple(self._nodes)

    def owner(self, key):
        self._check_key(key)
        if not self._managed:
            return self._rendezvous(key, tuple(self._nodes))
        with self._state_connect() as db:
            phase, draining, _, _, _, _ = self._read_meta(db)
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

    def _connect_shard(self, owner):
        """Open a shard in manual-transaction mode for multi-shard commits."""
        try:
            db = sqlite3.connect(self._nodes[owner].as_uri() + "?mode=rw",
                                 uri=True, isolation_level=None, timeout=30.0)
        except sqlite3.Error as error:
            raise ShardUnavailable(f"shard {owner!r}: {error}") from error
        try:
            if _identity(db) != (owner,):
                raise ShardUnavailable(f"shard {owner!r} has the wrong identity")
        except ShardUnavailable:
            db.close()
            raise
        except sqlite3.Error as error:
            db.close()
            raise ShardUnavailable(f"shard {owner!r}: {error}") from error
        return db

    def _check_node_identity(self, name):
        with self._open(name):
            pass

    # ---------------------------------------------------- atomic publications

    def _validate_mapping(self, mapping, label, *, allow_none):
        if not isinstance(mapping, dict):
            raise ValueError(f"{label} must be a dict of key/value pairs")
        for key, value in mapping.items():
            self._check_key(key)
            if value is None:
                if not allow_none:
                    raise ValueError(f"{label} values must be bytes")
            else:
                self._check_value(value)

    def put_batch(self, expected, updates):
        self._require_managed()
        self._validate_mapping(expected, "expected", allow_none=True)
        self._validate_mapping(updates, "updates", allow_none=False)
        if not updates:
            raise ValueError("updates must be nonempty")
        if len(set(expected) | set(updates)) > MAX_BATCH_KEYS:
            raise ValueError(f"at most {MAX_BATCH_KEYS} distinct keys are allowed per batch")
        revision, _ = self._commit(updates, expected)
        return revision

    def _compensate(self, owners, preimages, committed_owners):
        """Restore pre-batch bytes on shards whose transaction already committed."""
        for owner in committed_owners:
            keys_here = [key for key, key_owner in owners.items() if key_owner == owner]
            if not keys_here:
                continue
            with self._open(owner) as db:
                for key in keys_here:
                    old_value = preimages[key]
                    if old_value is None:
                        db.execute("DELETE FROM entries WHERE key = ?", (key,))
                    else:
                        db.execute("INSERT INTO entries VALUES (?, ?) "
                                   "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                                   (key, old_value))

    def _commit(self, updates, expected):
        """Validate expected values and commit one atomic multi-shard write.

        Returns ``(revision, {key: owner})``.  Read failures are reported before
        any write; a failure after the first shard commit is rolled back from the
        captured preimages so no half batch can remain visible.
        """
        with self._state_connect() as state:
            phase, draining, _, _, _, key_count = self._read_meta(state)
        names = self._active_names(phase, draining)
        switched = phase == "switched"
        owners = {key: self._rendezvous(key, names)
                  for key in set(updates) | set(expected)}
        involved = sorted(set(owners.values()))

        connections = {}
        try:
            for owner in involved:  # open failures: nothing begun yet
                connections[owner] = self._connect_shard(owner)
            begun = []
            committed = []
            preimages = {}
            try:
                for owner in involved:
                    db = connections[owner]
                    db.execute("BEGIN IMMEDIATE")
                    begun.append(owner)
                    keys_here = [key for key, key_owner in owners.items()
                                 if key_owner == owner]
                    marks = ",".join("?" for _ in keys_here)
                    rows = dict(db.execute(
                        f"SELECT key, value FROM entries WHERE key IN ({marks})",
                        keys_here).fetchall())
                    for key in keys_here:
                        if key in updates:
                            preimages[key] = rows.get(key)  # None == absent (NOT NULL values)
                        if key in expected:
                            wanted = expected[key]
                            actual = rows.get(key)
                            if wanted is None:
                                if key in rows:
                                    raise BatchConflict(
                                        f"expected {key!r} to be absent")
                            elif actual != wanted:
                                raise BatchConflict(
                                    f"expected value for {key!r} does not match")
                # Cap distinct logical keys before applying anything; preimages
                # tell which update keys are genuinely new in this commit.
                new_key_count = sum(1 for value in preimages.values() if value is None)
                if key_count + new_key_count > MAX_BUSINESS_KEYS:
                    raise ValueError(
                        f"a managed group holds at most {MAX_BUSINESS_KEYS} "
                        "distinct business keys")
                # All expectations verified against the same topology snapshot:
                # apply the writes while every involved shard is locked.
                try:
                    for owner in involved:
                        db = connections[owner]
                        for key, value in updates.items():
                            if owners[key] == owner:
                                db.execute(
                                    "INSERT INTO entries VALUES (?, ?) "
                                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                                    (key, value))
                except sqlite3.Error as error:
                    raise ShardUnavailable(
                        f"a shard refused the batch write: {error}") from error
                for owner in involved:
                    try:
                        connections[owner].execute("COMMIT")
                    except sqlite3.Error as error:
                        try:
                            connections[owner].execute("ROLLBACK")
                        except sqlite3.Error:
                            pass
                        # Earlier shards already committed: restore their preimages.
                        self._compensate(owners, preimages, committed)
                        raise ShardUnavailable(
                            f"shard {owner!r} refused the commit: {error}") from error
                    committed.append(owner)
            except BaseException:
                # Roll back every shard whose transaction is still open; committed
                # shards were already restored to their pre-batch bytes above.
                for owner in reversed(begun):
                    if owner in committed:
                        continue
                    try:
                        connections[owner].execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                raise
        finally:
            for db in connections.values():
                db.close()

        try:
            with self._state_connect() as state:
                state.execute("BEGIN IMMEDIATE")
                revision = state.execute(
                    "SELECT next_revision FROM meta WHERE slot = 1").fetchone()[0]
                payload = json.dumps(
                    {key: base64.b64encode(value).decode("ascii")
                     for key, value in updates.items()},
                    separators=(",", ":"))
                state.execute("INSERT INTO commits(rev, payload) VALUES (?, ?)",
                              (revision, payload))
                state.execute(
                    "UPDATE meta SET next_revision = ?, key_count = key_count + ? "
                    "WHERE slot = 1",
                    (revision + 1, new_key_count))
                if not switched and draining is not None:
                    for key in updates:
                        if owners[key] == draining:
                            state.execute(
                                "INSERT INTO migration(key, ver, copied_ver) "
                                "VALUES (?, 1, 0) "
                                "ON CONFLICT(key) DO UPDATE SET ver = ver + 1", (key,))
                mirror = state.execute(
                    "SELECT token, base_revision, budget, sealed, expired "
                    "FROM mirrors LIMIT 1").fetchone()
                if mirror is not None:
                    token, base_revision, budget, sealed, expired = mirror
                    if not sealed and not expired \
                            and revision - base_revision > budget:
                        state.execute(
                            "UPDATE mirrors SET expired = 1 WHERE token = ?", (token,))
                state.execute("COMMIT")
        except sqlite3.Error as error:
            self._compensate(owners, preimages, involved)
            raise ShardUnavailable(f"managed state is unavailable: {error}") from error
        return revision, {key: owners[key] for key in updates}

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
        _, owners = self._commit({key: value}, {})
        return owners[key]

    def get(self, key):
        self._check_key(key)
        if self._managed:
            with self._state_connect() as state:
                phase, draining, _, _, _, _ = self._read_meta(state)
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
            phase, current, _, _, _, _ = self._read_meta(db)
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
            phase, draining, scanned, cursor, _, _ = self._read_meta(state)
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
            phase, draining, scanned, _, _, _ = self._read_meta(db)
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

    # --------------------------------------------------------- mirror handoff

    def _mirror_row(self, db, token):
        if not isinstance(token, str) or not token:
            raise ValueError("invalid mirror token")
        row = db.execute(
            "SELECT token, budget, base_revision, sealed, expired, seal_revision "
            "FROM mirrors WHERE token = ?", (token,)).fetchone()
        if row is None:
            raise ValueError("unknown or released mirror token")
        return row

    def _delete_mirror(self, token):
        with self._state_connect() as state:
            state.execute("DELETE FROM mirror_baseline WHERE token = ?", (token,))
            state.execute("DELETE FROM mirrors WHERE token = ?", (token,))

    def begin_mirror(self, change_budget):
        self._require_managed()
        if isinstance(change_budget, bool) or not isinstance(change_budget, int) \
                or not (1 <= change_budget <= MAX_MIRROR_BUDGET):
            raise ValueError(
                f"change_budget must be an int between 1 and {MAX_MIRROR_BUDGET}")
        with self._state_connect() as state:
            phase, draining, _, _, next_revision, _ = self._read_meta(state)
            if state.execute("SELECT 1 FROM mirrors LIMIT 1").fetchone() is not None:
                raise ValueError("a mirror is already retained for this group")
            names = self._active_names(phase, draining)
        # Active shards must be healthy before the slot is occupied.
        for name in names:
            self._check_node_identity(name)

        token = secrets.token_urlsafe(24)
        base_revision = next_revision - 1
        with self._state_connect() as state:
            state.execute("BEGIN IMMEDIATE")
            if state.execute("SELECT 1 FROM mirrors LIMIT 1").fetchone() is not None:
                state.execute("ROLLBACK")
                raise ValueError("a mirror is already retained for this group")
            state.execute(
                "INSERT INTO mirrors(token, budget, base_revision, sealed, expired, "
                "seal_revision) VALUES (?, ?, ?, 0, 0, NULL)",
                (token, change_budget, base_revision))
            state.execute("COMMIT")
        try:
            self._capture_baseline(token, names)
        except BaseException:
            self._delete_mirror(token)
            raise
        return token, base_revision

    def _capture_baseline(self, token, names):
        """Freeze the logical key/value set visible at the active topology."""
        batch = []
        with self._state_connect() as state:
            state.execute("BEGIN IMMEDIATE")
            try:
                for name in names:
                    with self._open(name) as shard:
                        for key, value in shard.execute(
                                "SELECT key, value FROM entries ORDER BY rowid"):
                            # During a drain the target holds not-yet-taken-over
                            # copies: only the current owner's row is logical data.
                            if self._rendezvous(key, names) != name:
                                continue
                            batch.append((token, key.encode("utf-8"), value))
                            if len(batch) >= _BASELINE_INSERT_CHUNK:
                                state.executemany(
                                    "INSERT INTO mirror_baseline(token, key, value) "
                                    "VALUES (?, ?, ?)", batch)
                                batch.clear()
                if batch:
                    state.executemany(
                        "INSERT INTO mirror_baseline(token, key, value) "
                        "VALUES (?, ?, ?)", batch)
                state.execute("COMMIT")
            except BaseException:
                state.execute("ROLLBACK")
                raise

    def snapshot_page(self, token, after_key, limit):
        self._require_managed()
        self._check_page_limit(limit)
        if after_key is not None:
            self._check_key(after_key)
        with self._state_connect() as state:
            _, _, _, _, expired, _ = self._mirror_row(state, token)
            if expired:
                raise MirrorExpired("mirror exceeded its change budget")
            if after_key is not None:
                present = state.execute(
                    "SELECT 1 FROM mirror_baseline WHERE token = ? AND key = ?",
                    (token, after_key.encode("utf-8"))).fetchone()
                if present is None:
                    raise ValueError("after_key must be a key present in the baseline")
            start = b"" if after_key is None else after_key.encode("utf-8")
            rows = state.execute(
                "SELECT key, value FROM mirror_baseline "
                "WHERE token = ? AND key > ? ORDER BY key LIMIT ?",
                (token, start, limit)).fetchall()
        return [(key.decode("utf-8"), value) for key, value in rows]

    def seal_mirror(self, token):
        self._require_managed()
        with self._state_connect() as state:
            _, _, _, sealed, expired, seal_revision = self._mirror_row(state, token)
            if expired:
                raise MirrorExpired("mirror exceeded its change budget")
            if sealed:
                return seal_revision
            next_revision = state.execute(
                "SELECT next_revision FROM meta WHERE slot = 1").fetchone()[0]
            seal_revision = next_revision - 1
            state.execute(
                "UPDATE mirrors SET sealed = 1, seal_revision = ? WHERE token = ?",
                (seal_revision, token))
            return seal_revision

    def changes_page(self, token, after_revision, limit):
        self._require_managed()
        self._check_page_limit(limit)
        if isinstance(after_revision, bool) or not isinstance(after_revision, int):
            raise ValueError("after_revision must be an int")
        with self._state_connect() as state:
            _, _, base_revision, sealed, expired, seal_revision = \
                self._mirror_row(state, token)
            if expired:
                raise MirrorExpired("mirror exceeded its change budget")
            if not sealed:
                raise ValueError("changes are only available after seal_mirror")
            if not (base_revision <= after_revision <= seal_revision):
                raise ValueError("after_revision is outside the handoff range")
            rows = state.execute(
                "SELECT rev, payload FROM commits "
                "WHERE rev > ? AND rev <= ? ORDER BY rev LIMIT ?",
                (after_revision, seal_revision, limit)).fetchall()
        page = []
        for revision, payload in rows:
            updates = {key: base64.b64decode(value)
                       for key, value in json.loads(payload).items()}
            page.append((revision, updates))
        return page

    def close_mirror(self, token):
        self._require_managed()
        with self._state_connect() as state:
            self._mirror_row(state, token)  # unknown token -> ValueError
            state.execute("DELETE FROM mirror_baseline WHERE token = ?", (token,))
            state.execute("DELETE FROM mirrors WHERE token = ?", (token,))
        return None
