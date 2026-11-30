"""Stable rendezvous placement backed by independent SQLite shards."""

import base64
import hashlib
import json
import secrets
import sqlite3
import struct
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
MAX_OBJECT_BYTES = 64 * 1024
MAX_OBJECT_CHILDREN = 4
MAX_OBJECT_CAPACITY = 6_553_600_000
MAX_OBJECTS = 100_000
MAX_OBJECT_ROOTS = 256
MAX_RECLAIM_BATCH = 64
MAX_INSTALL_CLOSURE = 4_096
MIN_INSTALL_NODES = 2
MAX_INSTALL_NODES = 8
MAX_STRIPES = 1_024
MAX_STRIPE_WIDTH = 65_536
MAX_STRIPE_ID_BYTES = 64
MAX_FEED_CAPACITY = 16_777_216
MAX_FEED_SUBSCRIPTIONS = 8
MAX_FEED_NAME_BYTES = 64
MAX_FEED_PREFIX_BYTES = 256
_STRIPE_MEMBERS = 3
_OBJECT_ID_HEX = frozenset("0123456789abcdef")
_BASELINE_INSERT_CHUNK = 500


class ShardUnavailable(RuntimeError):
    pass


class StripeUnrecoverable(ShardUnavailable):
    """A protected key cannot be served from verifiable bytes right now."""


class ObjectCapacityExceeded(Exception):
    pass


class DrainIncomplete(RuntimeError):
    pass


class BatchConflict(RuntimeError):
    pass


class MirrorExpired(RuntimeError):
    pass


class ChangeFeedFull(Exception):
    """The change-feed retention capacity cannot hold this publication."""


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
        db.execute("CREATE TABLE IF NOT EXISTS object_bodies ("
                   "object_id TEXT PRIMARY KEY, value BLOB NOT NULL)")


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
                self._create_object_tables(db)
                self._create_stripe_tables(db)
                self._create_feed_tables(db)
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
                self._create_object_tables(db)
                self._create_stripe_tables(db)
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
                self._create_object_tables(db)
                self._create_stripe_tables(db)
                self._create_feed_tables(db)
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

    @staticmethod
    def _create_stripe_tables(db):
        # Protection records live only in these ``stripe_`` tables so the
        # deployer can account their payload against the per-stripe budget.
        db.execute("CREATE TABLE IF NOT EXISTS stripe_meta ("
                   "stripe_id TEXT PRIMARY KEY, width INTEGER NOT NULL, "
                   "parity BLOB NOT NULL)")
        db.execute("CREATE TABLE IF NOT EXISTS stripe_members ("
                   "key TEXT PRIMARY KEY, stripe_id TEXT NOT NULL, "
                   "value_length INTEGER NOT NULL, digest BLOB NOT NULL)")

    @staticmethod
    def _create_feed_tables(db):
        # Retained historical payloads live only in these ``feed_`` tables;
        # a (revision, key) row exists exactly while a live subscription or a
        # retained mirror still requires that change.
        db.execute("CREATE TABLE IF NOT EXISTS feed_meta ("
                   "slot INTEGER PRIMARY KEY CHECK(slot = 1), "
                   "enabled INTEGER NOT NULL DEFAULT 0, "
                   "capacity_bytes INTEGER NOT NULL DEFAULT 0, "
                   "used_bytes INTEGER NOT NULL DEFAULT 0)")
        db.execute("INSERT OR IGNORE INTO feed_meta("
                   "slot, enabled, capacity_bytes, used_bytes) "
                   "VALUES (1, 0, 0, 0)")
        db.execute("CREATE TABLE IF NOT EXISTS feed_subs ("
                   "token TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, "
                   "prefix BLOB NOT NULL, start_rev INTEGER NOT NULL, "
                   "last_ack INTEGER NOT NULL)")
        db.execute("CREATE TABLE IF NOT EXISTS feed_entries ("
                   "rev INTEGER NOT NULL, key TEXT NOT NULL, value BLOB NOT NULL, "
                   "PRIMARY KEY(rev, key)) WITHOUT ROWID")
        db.execute("CREATE TABLE IF NOT EXISTS feed_pending ("
                   "token TEXT NOT NULL, rev INTEGER NOT NULL, key TEXT NOT NULL, "
                   "PRIMARY KEY(token, rev, key)) WITHOUT ROWID")
        # Read paging and ack probes locate one subscription's matching
        # revisions directly; no other subscription's debt is scanned.
        db.execute("CREATE INDEX IF NOT EXISTS feed_pending_rev "
                   "ON feed_pending(token, rev)")
        db.execute("CREATE TABLE IF NOT EXISTS feed_mirror_pending ("
                   "token TEXT NOT NULL, rev INTEGER NOT NULL, key TEXT NOT NULL, "
                   "PRIMARY KEY(token, rev, key)) WITHOUT ROWID")
        db.execute("CREATE INDEX IF NOT EXISTS feed_mirror_pending_rev "
                   "ON feed_mirror_pending(token, rev)")

    @staticmethod
    def _create_object_tables(db):
        db.execute("CREATE TABLE IF NOT EXISTS object_meta ("
                   "slot INTEGER PRIMARY KEY CHECK(slot = 1), "
                   "enabled INTEGER NOT NULL DEFAULT 0, "
                   "capacity_bytes INTEGER NOT NULL DEFAULT 0, "
                   "used_bytes INTEGER NOT NULL DEFAULT 0, "
                   "object_count INTEGER NOT NULL DEFAULT 0, "
                   "reclaim_cursor TEXT NOT NULL DEFAULT '')")
        db.execute("INSERT OR IGNORE INTO object_meta("
                   "slot, enabled, capacity_bytes, used_bytes, object_count, "
                   "reclaim_cursor) VALUES (1, 0, 0, 0, 0, '')")
        db.execute("CREATE TABLE IF NOT EXISTS objects ("
                   "object_id TEXT PRIMARY KEY, size INTEGER NOT NULL, "
                   "children TEXT NOT NULL, owner TEXT NOT NULL, "
                   "refcount INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID")
        db.execute("CREATE INDEX IF NOT EXISTS objects_owner ON objects(owner)")
        # (refcount, object_id) serves the bounded reclaim probe directly:
        # only rows with no live referrer are ever visited, in id order.
        db.execute("CREATE INDEX IF NOT EXISTS objects_reclaim "
                   "ON objects(refcount, object_id)")
        db.execute("CREATE TABLE IF NOT EXISTS object_roots ("
                   "name TEXT PRIMARY KEY, object_id TEXT NOT NULL) WITHOUT ROWID")

    def _read_object_meta(self, db):
        row = db.execute(
            "SELECT enabled, capacity_bytes, used_bytes, object_count, "
            "reclaim_cursor FROM object_meta WHERE slot = 1").fetchone()
        if row is None:
            raise ValueError("managed state database is not valid")
        return row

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
        captured preimages so no half batch can remain visible.  Protected keys
        are checked against their logical (verified or parity-recovered) value,
        and the stripe parity records move to the post-commit values in the
        same state transaction as the visible commit record.
        """
        with self._state_connect() as state:
            phase, draining, _, _, next_revision, key_count = self._read_meta(state)
            stripes = self._load_involved_stripes(state, set(updates) | set(expected))
            feed = self._feed_configuration(state)
        names = self._active_names(phase, draining)
        switched = phase == "switched"
        member_of = {key: sid for sid, stripe in stripes.items()
                     for key in stripe["members"]}
        # New values for protected keys must fit the stripe width; this is
        # parameter validation and runs before any shard is touched.
        for key, value in updates.items():
            sid = member_of.get(key)
            if sid is not None and len(value) > stripes[sid]["width"]:
                raise ValueError(
                    f"value for {key!r} exceeds stripe width "
                    f"{stripes[sid]['width']}")
        touched = {member_of[key] for key in updates if key in member_of}

        owners = {key: self._rendezvous(key, names)
                  for key in set(updates) | set(expected)}
        for stripe in stripes.values():
            for key in stripe["members"]:
                owners.setdefault(key, self._rendezvous(key, names))
        update_owners = {key: owners[key] for key in updates}
        # Shards needed by the batch itself must be reachable; stripe member
        # shards are opened best-effort, since one broken member per stripe
        # is tolerated (and recovered) as long as the stripe stays sound.
        strict = {owners[key] for key in updates}
        strict.update(owners[key] for key in expected if key not in member_of)
        tolerant = {owners[key] for key in member_of} - strict

        connections = {}
        try:
            for owner in sorted(strict):  # open failures: nothing begun yet
                connections[owner] = self._connect_shard(owner)
            for owner in sorted(tolerant):
                try:
                    connections[owner] = self._connect_shard(owner)
                except ShardUnavailable:
                    pass  # broken shard: its members are resolved below
            begun = []
            committed = []
            preimages = {}
            rows = {}
            try:
                for owner in sorted(connections):
                    db = connections[owner]
                    db.execute("BEGIN IMMEDIATE")
                    begun.append(owner)
                    keys_here = [key for key, key_owner in owners.items()
                                 if key_owner == owner]
                    marks = ",".join("?" for _ in keys_here)
                    for key, value in db.execute(
                            f"SELECT key, value FROM entries WHERE key IN ({marks})",
                            keys_here):
                        rows[key] = value
                    for key in keys_here:
                        if key in updates:
                            # None == absent (NOT NULL values)
                            preimages[key] = rows.get(key)
                # Recoverability is settled before any conflict is reported:
                # a written stripe may have at most one unverifiable member,
                # and every protected expectation must resolve to its logical
                # value (a shard being offline is not the key being absent).
                for sid in touched:
                    self._resolve_stripe(stripes[sid], rows)
                actual = {}
                for key in expected:
                    sid = member_of.get(key)
                    if sid is None:
                        actual[key] = rows.get(key)
                    elif sid in touched:
                        actual[key] = stripes[sid]["current"][key]
                    else:
                        actual[key] = self._resolve_member(stripes[sid], key, rows)
                for key, wanted in expected.items():
                    if wanted is None:
                        if actual[key] is not None:
                            raise BatchConflict(
                                f"expected {key!r} to be absent")
                        continue
                    if actual[key] != wanted:
                        raise BatchConflict(
                            f"expected value for {key!r} does not match")
                # Cap distinct logical keys before applying anything; preimages
                # tell which update keys are genuinely new in this commit.
                new_key_count = sum(1 for value in preimages.values()
                                    if value is None)
                if key_count + new_key_count > MAX_BUSINESS_KEYS:
                    raise ValueError(
                        f"a managed group holds at most {MAX_BUSINESS_KEYS} "
                        "distinct business keys")
                # Change-feed retention admission runs only after every
                # parameter/expectation/business-cap check and before any
                # business byte is modified: a rejected write starts nothing.
                if feed is not None:
                    self._feed_check_admission(feed, next_revision, updates)
                # All expectations verified against the same topology snapshot:
                # apply the writes while every involved shard is locked.
                try:
                    for owner in sorted(connections):
                        db = connections[owner]
                        for key, value in updates.items():
                            if update_owners[key] == owner:
                                db.execute(
                                    "INSERT INTO entries VALUES (?, ?) "
                                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                                    (key, value))
                except sqlite3.Error as error:
                    raise ShardUnavailable(
                        f"a shard refused the batch write: {error}") from error
                for owner in sorted(connections):
                    try:
                        connections[owner].execute("COMMIT")
                    except sqlite3.Error as error:
                        try:
                            connections[owner].execute("ROLLBACK")
                        except sqlite3.Error:
                            pass
                        # Earlier shards already committed: restore their preimages.
                        self._compensate(update_owners, preimages, committed)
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
                if feed is None:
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
                # Protection records advance to the post-commit values in the
                # same transaction as the visible commit record, so a refused
                # commit never leaks a new value into recovery reads.
                for sid in touched:
                    stripe = stripes[sid]
                    parity = self._stripe_parity(
                        (updates.get(key, stripe["current"][key])
                         for key in stripe["members"]), stripe["width"])
                    state.execute(
                        "UPDATE stripe_meta SET parity = ? WHERE stripe_id = ?",
                        (parity, sid))
                    for key in stripe["members"]:
                        if key in updates:
                            value = updates[key]
                            state.execute(
                                "UPDATE stripe_members SET value_length = ?, "
                                "digest = ? WHERE key = ?",
                                (len(value), hashlib.sha256(value).digest(), key))
                if not switched and draining is not None:
                    for key in updates:
                        if update_owners[key] == draining:
                            state.execute(
                                "INSERT INTO migration(key, ver, copied_ver) "
                                "VALUES (?, 1, 0) "
                                "ON CONFLICT(key) DO UPDATE SET ver = ver + 1", (key,))
                if feed is None:
                    mirror = state.execute(
                        "SELECT token, base_revision, budget, sealed, expired "
                        "FROM mirrors LIMIT 1").fetchone()
                    if mirror is not None:
                        token, base_revision, budget, sealed, expired = mirror
                        if not sealed and not expired \
                                and revision - base_revision > budget:
                            state.execute(
                                "UPDATE mirrors SET expired = 1 WHERE token = ?",
                                (token,))
                else:
                    self._feed_record_commit(state, feed, revision, updates)
                state.execute("COMMIT")
        except sqlite3.Error as error:
            self._compensate(update_owners, preimages, tuple(connections))
            raise ShardUnavailable(f"managed state is unavailable: {error}") from error
        return revision, update_owners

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
        stripe = None
        if self._managed:
            with self._state_connect() as state:
                phase, draining, _, _, _, _ = self._read_meta(state)
                stripe = self._load_stripe_for_key(state, key)
            names = self._active_names(phase, draining)
            owner = self._rendezvous(key, names)
        else:
            owner = self._rendezvous(key, tuple(self._nodes))
        if stripe is None:
            with self._open(owner) as db:
                row = db.execute("SELECT value FROM entries WHERE key = ?", (key,)).fetchone()
            return None if row is None else row[0]
        # Protected key: only bytes verifiable as the last successful commit
        # may be delivered; otherwise recover from the other two members.
        mlen, mdigest = stripe["members"][key]
        value = self._read_verified_member(owner, key, mlen, mdigest)
        if value is not None:
            return value
        return self._recover_member(stripe, key, names)

    # ------------------------------------------------------ stripe protection

    @staticmethod
    def _pad_value(value, width):
        if len(value) >= width:
            return value
        return value + b"\x00" * (width - len(value))

    @staticmethod
    def _xor_bytes(left, right):
        return (int.from_bytes(left, "big") ^ int.from_bytes(right, "big")
                ).to_bytes(len(left), "big")

    @classmethod
    def _stripe_parity(cls, values, width):
        parity = bytes(width)
        for value in values:
            parity = cls._xor_bytes(parity, cls._pad_value(value, width))
        return parity

    @staticmethod
    def _check_stripe_id(stripe_id):
        if not isinstance(stripe_id, str) or not stripe_id:
            raise ValueError("stripe_id must be a nonempty string")
        if len(stripe_id.encode("utf-8")) > MAX_STRIPE_ID_BYTES:
            raise ValueError(
                f"stripe_id must be at most {MAX_STRIPE_ID_BYTES} UTF-8 bytes")

    def _load_stripe_for_key(self, state, key):
        row = state.execute(
            "SELECT stripe_id FROM stripe_members WHERE key = ?", (key,)).fetchone()
        if row is None:
            return None
        return self._load_stripes(state, (row[0],)).get(row[0])

    @staticmethod
    def _load_stripes(state, stripe_ids):
        marks = ",".join("?" for _ in stripe_ids)
        stripes = {}
        for sid, width, parity in state.execute(
                f"SELECT stripe_id, width, parity FROM stripe_meta "
                f"WHERE stripe_id IN ({marks})", tuple(stripe_ids)):
            stripes[sid] = {"width": width, "parity": parity, "members": {}}
        for key, sid, mlen, mdigest in state.execute(
                f"SELECT key, stripe_id, value_length, digest FROM stripe_members "
                f"WHERE stripe_id IN ({marks})", tuple(stripe_ids)):
            stripes[sid]["members"][key] = (mlen, mdigest)
        return stripes

    def _load_involved_stripes(self, state, keys):
        """Full stripe records for stripes containing any of ``keys``."""
        if not keys:
            return {}
        marks = ",".join("?" for _ in keys)
        involved = sorted({row[0] for row in state.execute(
            f"SELECT stripe_id FROM stripe_members WHERE key IN ({marks})",
            tuple(keys))})
        if not involved:
            return {}
        return self._load_stripes(state, involved)

    def _read_verified_member(self, owner, key, mlen, mdigest):
        """On-disk bytes of a member when they match the recorded digest.

        Any deviation — shard unreadable, wrong identity, missing key or
        corrupted bytes — is reported as ``None`` so the caller can recover.
        """
        try:
            with self._open(owner) as db:
                row = db.execute(
                    "SELECT value FROM entries WHERE key = ?", (key,)).fetchone()
        except ShardUnavailable:
            return None
        if row is None:
            return None
        value = row[0]
        if len(value) != mlen or hashlib.sha256(value).digest() != mdigest:
            return None
        return value

    def _recovered_value(self, stripe, key, current):
        """Rebuild a member value from the parity record and the other members."""
        width = stripe["width"]
        recovered = stripe["parity"]
        for value in current.values():
            recovered = self._xor_bytes(recovered, self._pad_value(value, width))
        mlen, mdigest = stripe["members"][key]
        value = recovered[:mlen]
        if len(current) != len(stripe["members"]) - 1 \
                or hashlib.sha256(value).digest() != mdigest:
            raise StripeUnrecoverable(
                f"protected key {key!r} is unrecoverable")
        return value

    def _recover_member(self, stripe, key, names):
        """Recover one member from its two verified stripe mates."""
        current = {}
        for other, (olen, odigest) in stripe["members"].items():
            if other == key:
                continue
            value = self._read_verified_member(
                self._rendezvous(other, names), other, olen, odigest)
            if value is None:
                raise StripeUnrecoverable(
                    f"protected key {key!r} is unrecoverable: "
                    f"member {other!r} is not verifiable")
            current[other] = value
        return self._recovered_value(stripe, key, current)

    def _resolve_stripe(self, stripe, rows):
        """Pin down every member value of a stripe being written.

        At most one member may be unverifiable, and it must be recoverable
        from the parity record plus the two verified members; anything worse
        raises ``StripeUnrecoverable`` so one successful write can never
        mask a second broken member.
        """
        current = {}
        broken = []
        for key, (mlen, mdigest) in stripe["members"].items():
            value = rows.get(key)
            if value is not None and len(value) == mlen \
                    and hashlib.sha256(value).digest() == mdigest:
                current[key] = value
            else:
                broken.append(key)
        if len(broken) > 1:
            raise StripeUnrecoverable(
                f"a written stripe has {len(broken)} unverifiable members")
        if broken:
            current[broken[0]] = self._recovered_value(stripe, broken[0], current)
        stripe["current"] = current

    def _resolve_member(self, stripe, key, rows):
        """Logical value of one protected expectation: verified on-disk bytes,
        or a parity recovery when its own shard cannot serve them."""
        mlen, mdigest = stripe["members"][key]
        value = rows.get(key)
        if value is not None and len(value) == mlen \
                and hashlib.sha256(value).digest() == mdigest:
            return value
        current = {}
        for other, (olen, odigest) in stripe["members"].items():
            if other == key:
                continue
            other_value = rows.get(other)
            if other_value is None or len(other_value) != olen \
                    or hashlib.sha256(other_value).digest() != odigest:
                raise StripeUnrecoverable(
                    f"protected key {key!r} is unrecoverable")
            current[other] = other_value
        return self._recovered_value(stripe, key, current)

    def protect_stripe(self, stripe_id, keys, width):
        """Register parity protection for three keys on three active nodes.

        Registration is not a business commit.  A retry with the same id,
        member set and width is a no-op and does not touch any shard.
        """
        self._require_managed()
        self._check_stripe_id(stripe_id)
        if not isinstance(keys, (list, tuple)):
            raise ValueError("keys must be a list or tuple of three member keys")
        if len(keys) != _STRIPE_MEMBERS:
            raise ValueError("a stripe needs exactly three member keys")
        for key in keys:
            self._check_key(key)
        if len(set(keys)) != _STRIPE_MEMBERS:
            raise ValueError("stripe member keys must be distinct")
        if isinstance(width, bool) or not isinstance(width, int) \
                or not (1 <= width <= MAX_STRIPE_WIDTH):
            raise ValueError(
                f"width must be an int between 1 and {MAX_STRIPE_WIDTH}")
        with self._state_connect() as state:
            phase, draining, _, _, _, _ = self._read_meta(state)
            if phase == "draining":
                raise ValueError(
                    "cannot register a stripe while a drain is in progress")
            row = state.execute(
                "SELECT width FROM stripe_meta WHERE stripe_id = ?",
                (stripe_id,)).fetchone()
            if row is not None:
                members = {key for (key,) in state.execute(
                    "SELECT key FROM stripe_members WHERE stripe_id = ?",
                    (stripe_id,))}
                if row[0] != width or members != set(keys):
                    raise ValueError(
                        "stripe_id is already registered with a different "
                        "definition")
                return None  # idempotent retry: no shard access needed
            if state.execute(
                    "SELECT 1 FROM stripe_members WHERE key IN (?, ?, ?) LIMIT 1",
                    tuple(keys)).fetchone() is not None:
                raise ValueError("a key may belong to at most one stripe")
            count = state.execute("SELECT COUNT(*) FROM stripe_meta").fetchone()[0]
            if count >= MAX_STRIPES:
                raise ValueError(
                    f"a managed group holds at most {MAX_STRIPES} stripes")
        names = self._active_names(phase, draining)
        owners = {key: self._rendezvous(key, names) for key in keys}
        if len(set(owners.values())) != _STRIPE_MEMBERS:
            raise ValueError(
                "stripe members must belong to three different active nodes")
        values = {}
        for key in keys:
            with self._open(owners[key]) as shard:
                row = shard.execute(
                    "SELECT value FROM entries WHERE key = ?", (key,)).fetchone()
            if row is None:
                raise ValueError(
                    f"member key {key!r} is missing on shard {owners[key]!r}")
            if len(row[0]) > width:
                raise ValueError(
                    f"member value for {key!r} exceeds width {width}")
            values[key] = row[0]
        parity = self._stripe_parity(values.values(), width)
        with self._state_connect() as state:
            state.execute("BEGIN IMMEDIATE")
            try:
                state.execute(
                    "INSERT INTO stripe_meta(stripe_id, width, parity) "
                    "VALUES (?, ?, ?)", (stripe_id, width, parity))
                for key in keys:
                    value = values[key]
                    state.execute(
                        "INSERT INTO stripe_members(key, stripe_id, value_length, "
                        "digest) VALUES (?, ?, ?, ?)",
                        (key, stripe_id, len(value),
                         hashlib.sha256(value).digest()))
                state.execute("COMMIT")
            except BaseException:
                state.execute("ROLLBACK")
                raise
        return None

    def drop_stripe(self, stripe_id):
        """Drop a stripe once all three members read back their committed values."""
        self._require_managed()
        self._check_stripe_id(stripe_id)
        with self._state_connect() as state:
            phase, draining, _, _, _, _ = self._read_meta(state)
            if state.execute(
                    "SELECT 1 FROM stripe_meta WHERE stripe_id = ?",
                    (stripe_id,)).fetchone() is None:
                return None
            members = tuple(state.execute(
                "SELECT key, value_length, digest FROM stripe_members "
                "WHERE stripe_id = ?", (stripe_id,)))
        names = self._active_names(phase, draining)
        for key, mlen, mdigest in members:
            owner = self._rendezvous(key, names)
            with self._open(owner) as shard:
                row = shard.execute(
                    "SELECT value FROM entries WHERE key = ?", (key,)).fetchone()
            if row is None or len(row[0]) != mlen \
                    or hashlib.sha256(row[0]).digest() != mdigest:
                raise ShardUnavailable(
                    f"stripe member {key!r} on shard {owner!r} cannot be "
                    "verified; protection is kept")
        with self._state_connect() as state:
            state.execute("BEGIN IMMEDIATE")
            try:
                state.execute(
                    "DELETE FROM stripe_members WHERE stripe_id = ?", (stripe_id,))
                state.execute(
                    "DELETE FROM stripe_meta WHERE stripe_id = ?", (stripe_id,))
                state.execute("COMMIT")
            except BaseException:
                state.execute("ROLLBACK")
                raise
        return None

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
            _, _, _, object_count, _ = self._read_object_meta(db)
            if object_count > 0:
                raise ValueError(
                    "the object pool still holds registered objects")
            if db.execute("SELECT 1 FROM stripe_meta LIMIT 1").fetchone() is not None:
                raise ValueError(
                    "protection stripes must be dropped before a drain")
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
        """Freeze the logical key/value set visible at the active topology.

        Protected members whose on-disk bytes are missing or corrupted join
        the baseline with their parity-recovered value; an unrecoverable
        member refuses the capture (and the mirror slot is released).
        """
        batch = []
        with self._state_connect() as state:
            stripe_ids = [row[0] for row in state.execute(
                "SELECT stripe_id FROM stripe_meta")]
            stripes = self._load_stripes(state, stripe_ids) if stripe_ids else {}
            protected = {key: sid for sid, stripe in stripes.items()
                         for key in stripe["members"]}
            scanned = {}  # protected key -> on-disk bytes on its owner shard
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
                            sid = protected.get(key)
                            if sid is not None:
                                scanned[key] = value
                                mlen, mdigest = stripes[sid]["members"][key]
                                if len(value) != mlen or \
                                        hashlib.sha256(value).digest() != mdigest:
                                    continue  # corrupted: recovered below
                            batch.append((token, key.encode("utf-8"), value))
                            if len(batch) >= _BASELINE_INSERT_CHUNK:
                                state.executemany(
                                    "INSERT INTO mirror_baseline(token, key, value) "
                                    "VALUES (?, ?, ?)", batch)
                                batch.clear()
                # Protected members that were missing or corrupted on their
                # shard are recovered from the two verified mates.
                for sid, stripe in stripes.items():
                    for key, (mlen, mdigest) in stripe["members"].items():
                        value = scanned.get(key)
                        if value is not None and len(value) == mlen \
                                and hashlib.sha256(value).digest() == mdigest:
                            continue  # already captured from disk
                        current = {}
                        for other, (olen, odigest) in stripe["members"].items():
                            if other == key:
                                continue
                            other_value = scanned.get(other)
                            if other_value is None or len(other_value) != olen \
                                    or hashlib.sha256(other_value).digest() != odigest:
                                raise StripeUnrecoverable(
                                    f"stripe member {key!r} is unrecoverable")
                            current[other] = other_value
                        recovered = self._recovered_value(stripe, key, current)
                        batch.append((token, key.encode("utf-8"), recovered))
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
            if self._feed_configuration(state) is None:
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
            # Feed-enabled groups keep per-key payloads in feed_entries; the
            # distinct revision index on the mirror's pending rows pages whole
            # commits directly without scanning unrelated retained history.
            revisions = [row[0] for row in state.execute(
                "SELECT DISTINCT rev FROM feed_mirror_pending "
                "WHERE token = ? AND rev > ? AND rev <= ? "
                "ORDER BY rev LIMIT ?",
                (token, after_revision, seal_revision, limit)).fetchall()]
            page = []
            for revision in revisions:
                updates = dict(state.execute(
                    "SELECT key, value FROM feed_entries "
                    "WHERE rev = ? AND key IN ("
                    "SELECT key FROM feed_mirror_pending "
                    "WHERE token = ? AND rev = ?) ORDER BY key",
                    (revision, token, revision)).fetchall())
                page.append((revision, updates))
            return page

    def close_mirror(self, token):
        self._require_managed()
        with self._state_connect() as state:
            self._mirror_row(state, token)  # unknown token -> ValueError
            feed = self._feed_configuration(state)
            state.execute("BEGIN IMMEDIATE")
            state.execute("DELETE FROM mirror_baseline WHERE token = ?", (token,))
            state.execute("DELETE FROM mirrors WHERE token = ?", (token,))
            if feed is not None:
                # Only this mirror's requirements are released; subscription
                # debt keeps the same (revision, key) payloads retained.
                # Closing may process every revision the mirror held, so the
                # GC candidate scope is captured before its rows are removed.
                scope = [row[0] for row in state.execute(
                    "SELECT DISTINCT rev FROM feed_mirror_pending "
                    "WHERE token = ?", (token,)).fetchall()]
                state.execute(
                    "DELETE FROM feed_mirror_pending WHERE token = ?", (token,))
                self._feed_gc(state, feed, scope)
            state.execute("COMMIT")
        return None
    # ------------------------------------------------------------ change feed

    @staticmethod
    def _entry_size(key, value):
        return 1 + len(key.encode("utf-8")) + len(value)

    def _feed_configuration(self, state):
        """Return ``(capacity, used)`` when the feed is enabled, else ``None``."""
        row = state.execute(
            "SELECT enabled, capacity_bytes, used_bytes "
            "FROM feed_meta WHERE slot = 1").fetchone()
        if row is None:
            return None
        enabled, capacity, used = row
        return (capacity, used) if enabled else None

    @staticmethod
    def _feed_gc(state, feed, revision_scope=None):
        """Drop retained entries that no live subscription or mirror requires.

        The candidate probe is bounded to ``revision_scope`` (the revisions
        whose retainer set just changed): on a commit that is the single new
        revision, on an ack that revision only, on mirror expiry/close that
        mirror's at-most-budget range.  It never sweeps unrelated retained
        history.
        """
        if not revision_scope:
            # Nothing's retainer set changed (e.g. a mirror close with no
            # retained revisions): there is no candidate to probe.
            return 0
        marks = ",".join("?" for _ in revision_scope)
        scope_clause = f" AND e.rev IN ({marks})"
        params = tuple(revision_scope)
        orphaned = state.execute(
            "SELECT e.rev, e.key, e.value FROM feed_entries e "
            "WHERE NOT EXISTS ("
            "SELECT 1 FROM feed_pending p "
            "WHERE p.rev = e.rev AND p.key = e.key) "
            "AND NOT EXISTS ("
            "SELECT 1 FROM feed_mirror_pending m "
            "WHERE m.rev = e.rev AND m.key = e.key)"
            + scope_clause, params).fetchall()
        freed = 0
        for revision, key, value in orphaned:
            state.execute(
                "DELETE FROM feed_entries WHERE rev = ? AND key = ?",
                (revision, key))
            freed += ShardMap._entry_size(key, value)
        if freed:
            state.execute(
                "UPDATE feed_meta SET used_bytes = used_bytes - ? WHERE slot = 1",
                (freed,))
        return freed

    def _feed_live_mirrors(self, state):
        """Mirrors whose delivery requirements still retain whole commits."""
        return [tuple(row) for row in state.execute(
                "SELECT token, base_revision, budget, sealed FROM mirrors "
                "WHERE expired = 0").fetchall()]

    def _feed_check_admission(self, feed, revision, updates):
        """Read-only prospective capacity check before any business write.

        Computes exactly what retention would be needed if this commit
        succeeds, including the mirror that the same commit would push over
        its budget (its requirements count as released) but never a sealed
        mirror, which cannot be expired by overrun rules.
        """
        capacity, used = feed
        with self._state_connect() as state:
            subscriptions = state.execute(
                "SELECT token, prefix, start_rev FROM feed_subs").fetchall()
            mirrors = self._feed_live_mirrors(state)
            would_expire = set()
            for token, base_revision, budget, sealed in mirrors:
                if not sealed and revision - base_revision > budget:
                    would_expire.add(token)
            live_mirror_tokens = [token for token, _, _, _ in mirrors
                                  if token not in would_expire]
            required = set()
            key_bytes = {key.encode("utf-8"): key for key in updates}
            for _, prefix, start_rev in subscriptions:
                if revision < start_rev:
                    continue
                for raw, key in key_bytes.items():
                    if raw.startswith(prefix):
                        required.add((revision, key))
            if live_mirror_tokens:
                # A mirror retains every key of the whole commit; one entry is
                # shared across all live mirrors and every subscription.
                required.update((revision, key) for key in updates)
            added = sum(self._entry_size(key, updates[key])
                        for _, key in required
                        if state.execute(
                            "SELECT 1 FROM feed_entries WHERE rev = ? AND key = ?",
                            (revision, key)).fetchone() is None)
            # Entries that would lose every retainer once expiring mirrors
            # release this commit can give their space back in the same call.
            freed = 0
            if would_expire:
                marks = ",".join("?" for _ in would_expire)
                candidates = state.execute(
                    f"SELECT DISTINCT rev, key FROM feed_mirror_pending "
                    f"WHERE token IN ({marks})", tuple(would_expire)).fetchall()
                for old_rev, key in candidates:
                    other_mirror = state.execute(
                        "SELECT 1 FROM feed_mirror_pending "
                        "WHERE rev = ? AND key = ? AND token NOT IN ("
                        f"SELECT token FROM mirrors WHERE token IN ({marks})) "
                        "LIMIT 1", (old_rev, key, *would_expire)).fetchone()
                    if other_mirror is not None:
                        continue
                    sub_need = state.execute(
                        "SELECT 1 FROM feed_pending WHERE rev = ? AND key = ? LIMIT 1",
                        (old_rev, key)).fetchone()
                    if sub_need is not None:
                        continue
                    value = state.execute(
                        "SELECT value FROM feed_entries WHERE rev = ? AND key = ?",
                        (old_rev, key)).fetchone()
                    if value is not None:
                        freed += self._entry_size(key, value[0])
            if used + added - freed > capacity:
                raise ChangeFeedFull(
                    "change feed retention capacity is insufficient")

    def _feed_record_commit(self, state, feed, revision, updates):
        """Persist exactly the retention this successful commit created.

        Runs inside the post-shard state transaction together with the
        visible revision bump, so a state failure leaves the feed at its
        pre-commit state and the shard preimages are compensated.
        """
        subscriptions = state.execute(
            "SELECT token, prefix, start_rev FROM feed_subs").fetchall()
        mirrors = self._feed_live_mirrors(state)
        would_expire = [token for token, base_revision, budget, sealed in mirrors
                        if not sealed and revision - base_revision > budget]
        # A sealed mirror's delivery requirements can never be removed by the
        # overrun rule; only still-live unsealed mirrors retain this commit.
        live_mirror_tokens = [token for token, _, _, _ in mirrors
                              if token not in would_expire]
        needed_keys = set()
        raw_keys = {key: key.encode("utf-8") for key in updates}
        for sub_token, prefix, start_rev in subscriptions:
            if revision < start_rev:
                continue
            for key, raw in raw_keys.items():
                if raw.startswith(prefix):
                    needed_keys.add(key)
        if live_mirror_tokens:
            needed_keys.update(updates)
        added = 0
        for key in needed_keys:
            if state.execute(
                    "SELECT 1 FROM feed_entries WHERE rev = ? AND key = ?",
                    (revision, key)).fetchone() is None:
                state.execute(
                    "INSERT INTO feed_entries(rev, key, value) VALUES (?, ?, ?)",
                    (revision, key, updates[key]))
                added += self._entry_size(key, updates[key])
        for sub_token, prefix, start_rev in subscriptions:
            if revision < start_rev:
                continue
            for key, raw in raw_keys.items():
                if raw.startswith(prefix):
                    state.execute(
                        "INSERT OR IGNORE INTO feed_pending(token, rev, key) "
                        "VALUES (?, ?, ?)", (sub_token, revision, key))
        for mirror_token in live_mirror_tokens:
            for key in updates:
                state.execute(
                    "INSERT OR IGNORE INTO feed_mirror_pending(token, rev, key) "
                    "VALUES (?, ?, ?)", (mirror_token, revision, key))
        if would_expire:
            marks = ",".join("?" for _ in would_expire)
            state.execute(
                f"UPDATE mirrors SET expired = 1 WHERE token IN ({marks})",
                tuple(would_expire))
            scope = [row[0] for row in state.execute(
                f"SELECT DISTINCT rev FROM feed_mirror_pending "
                f"WHERE token IN ({marks})", tuple(would_expire)).fetchall()]
            state.execute(
                f"DELETE FROM feed_mirror_pending WHERE token IN ({marks})",
                tuple(would_expire))
        else:
            scope = [revision]
        if added:
            state.execute(
                "UPDATE feed_meta SET used_bytes = used_bytes + ? WHERE slot = 1",
                (added,))
        self._feed_gc(state, feed, scope)

    def enable_change_feed(self, capacity_bytes):
        self._require_managed()
        if isinstance(capacity_bytes, bool) or not isinstance(capacity_bytes, int) \
                or not (1 <= capacity_bytes <= MAX_FEED_CAPACITY):
            raise ValueError(
                f"capacity_bytes must be an int between 1 and {MAX_FEED_CAPACITY}")
        with self._state_connect() as state:
            if state.execute("SELECT 1 FROM mirrors LIMIT 1").fetchone() is not None:
                raise ValueError(
                    "close the retained mirror before enabling the change feed")
            enabled, capacity, used = state.execute(
                "SELECT enabled, capacity_bytes, used_bytes "
                "FROM feed_meta WHERE slot = 1").fetchone()
            if enabled:
                if capacity != capacity_bytes:
                    raise ValueError(
                        "the change feed is already enabled with a different "
                        "capacity")
                return None
            state.execute("BEGIN IMMEDIATE")
            try:
                # Pre-enable commits need no delivery and consume no quota;
                # their payloads must not remain as persistent history.
                state.execute("DELETE FROM commits")
                state.execute(
                    "UPDATE feed_meta SET enabled = 1, capacity_bytes = ?, "
                    "used_bytes = 0 WHERE slot = 1", (capacity_bytes,))
                state.execute("COMMIT")
            except BaseException:
                state.execute("ROLLBACK")
                raise
        return None

    @staticmethod
    def _check_feed_name(name):
        if not isinstance(name, str) \
                or not (1 <= len(name.encode("utf-8")) <= MAX_FEED_NAME_BYTES):
            raise ValueError(
                f"name must be a nonempty string of 1 to {MAX_FEED_NAME_BYTES} "
                "UTF-8 bytes")

    @staticmethod
    def _check_feed_prefix(prefix):
        if not isinstance(prefix, str) \
                or len(prefix.encode("utf-8")) > MAX_FEED_PREFIX_BYTES:
            raise ValueError(
                f"prefix must be a string of at most {MAX_FEED_PREFIX_BYTES} "
                "UTF-8 bytes")

    def _require_feed(self, state):
        feed = self._feed_configuration(state)
        if feed is None:
            raise ValueError("the change feed has not been enabled")
        return feed

    def open_change_feed(self, name, prefix):
        self._require_managed()
        self._check_feed_name(name)
        self._check_feed_prefix(prefix)
        raw_prefix = prefix.encode("utf-8")
        with self._state_connect() as state:
            self._require_feed(state)
            existing = state.execute(
                "SELECT token, prefix FROM feed_subs WHERE name = ?",
                (name,)).fetchone()
            if existing is not None:
                token, stored_prefix = existing
                if stored_prefix != raw_prefix:
                    raise ValueError(
                        "subscription name is already registered with a "
                        "different prefix")
                return token
            count = state.execute(
                "SELECT COUNT(*) FROM feed_subs").fetchone()[0]
            if count >= MAX_FEED_SUBSCRIPTIONS:
                raise ValueError(
                    f"a group holds at most {MAX_FEED_SUBSCRIPTIONS} "
                    "active change-feed subscriptions")
            next_revision = state.execute(
                "SELECT next_revision FROM meta WHERE slot = 1").fetchone()[0]
            token = secrets.token_urlsafe(24)
            # Deliver only commits that succeed after registration; the ack
            # cursor starts one revision before that boundary.
            state.execute(
                "INSERT INTO feed_subs(token, name, prefix, start_rev, "
                "last_ack) VALUES (?, ?, ?, ?, ?)",
                (token, name, raw_prefix, next_revision, next_revision - 1))
        return token

    def _feed_subscription(self, state, token):
        if not isinstance(token, str) or not token:
            raise ValueError("invalid change-feed token")
        row = state.execute(
            "SELECT name, prefix, start_rev, last_ack FROM feed_subs "
            "WHERE token = ?", (token,)).fetchone()
        if row is None:
            raise ValueError("unknown or closed change-feed token")
        return row

    def read_change_feed(self, token, limit):
        self._require_managed()
        self._check_page_limit(limit)
        with self._state_connect() as state:
            self._require_feed(state)
            _, _, _, last_ack = self._feed_subscription(state, token)
            # Distinct matching revisions page directly via the (token, rev)
            # index; commits with no matching key do not consume the limit.
            revisions = [row[0] for row in state.execute(
                "SELECT DISTINCT rev FROM feed_pending "
                "WHERE token = ? AND rev > ? ORDER BY rev LIMIT ?",
                (token, last_ack, limit)).fetchall()]
            page = []
            for revision in revisions:
                updates = dict(state.execute(
                    "SELECT e.key, e.value FROM feed_entries e "
                    "JOIN feed_pending p ON p.rev = e.rev AND p.key = e.key "
                    "WHERE p.token = ? AND p.rev = ? ORDER BY e.key",
                    (token, revision)).fetchall())
                page.append((revision, updates))
        return page

    def ack_change_feed(self, token, revision):
        self._require_managed()
        if isinstance(revision, bool) or not isinstance(revision, int) \
                or revision < 0:
            raise ValueError("revision must be a non-negative int")
        with self._state_connect() as state:
            feed = self._require_feed(state)
            _, _, start_rev, last_ack = self._feed_subscription(state, token)
            # Retrying the subscription's last successful ack is a no-op.
            if revision == last_ack:
                return None
            earliest = state.execute(
                "SELECT MIN(rev) FROM feed_pending WHERE token = ?",
                (token,)).fetchone()[0]
            if earliest is None or revision != earliest:
                raise ValueError(
                    "revision is not the earliest unacknowledged matching "
                    "commit for this subscription")
            state.execute("BEGIN IMMEDIATE")
            state.execute(
                "DELETE FROM feed_pending WHERE token = ? AND rev = ?",
                (token, revision))
            state.execute(
                "UPDATE feed_subs SET last_ack = ? WHERE token = ?",
                (revision, token))
            self._feed_gc(state, feed, [revision])
            state.execute("COMMIT")
        return None

    def close_change_feed(self, token):
        self._require_managed()
        with self._state_connect() as state:
            feed = self._require_feed(state)
            self._feed_subscription(state, token)  # invalid/closed -> ValueError
            state.execute("BEGIN IMMEDIATE")
            # Closing may process every record this subscription still owes.
            scope = [row[0] for row in state.execute(
                "SELECT DISTINCT rev FROM feed_pending WHERE token = ?",
                (token,)).fetchall()]
            state.execute("DELETE FROM feed_pending WHERE token = ?", (token,))
            state.execute("DELETE FROM feed_subs WHERE token = ?", (token,))
            self._feed_gc(state, feed, scope)
            state.execute("COMMIT")
        return None

    def change_feed_stats(self):
        self._require_managed()
        with self._state_connect() as state:
            capacity, used = self._require_feed(state)
            entries = state.execute(
                "SELECT COUNT(*) FROM feed_entries").fetchone()[0]
        return {"used_bytes": used, "capacity_bytes": capacity,
                "entries": entries}

    # ------------------------------------------------------------ object pool

    @staticmethod
    def _check_object_id(object_id):
        if not isinstance(object_id, str) or len(object_id) != 64 \
                or not set(object_id) <= _OBJECT_ID_HEX:
            raise ValueError("object_id must be a lowercase SHA-256 hex string")

    @staticmethod
    def _check_root_name(name):
        if not isinstance(name, str) or not name:
            raise ValueError("root name must be a nonempty string")
        if not (1 <= len(name.encode("utf-8")) <= 64):
            raise ValueError("root name must be 1 to 64 UTF-8 bytes")

    def _check_children(self, children):
        if not isinstance(children, (list, tuple)):
            raise ValueError("children must be a list or tuple of object ids")
        if len(children) > MAX_OBJECT_CHILDREN:
            raise ValueError(
                f"an object may reference at most {MAX_OBJECT_CHILDREN} children")
        for child in children:
            self._check_object_id(child)
        if len(set(children)) != len(children):
            raise ValueError("children must be distinct")
        return tuple(children)

    @staticmethod
    def _object_digest(value, children):
        digest = hashlib.sha256()
        digest.update(struct.pack(">I", len(value)))
        digest.update(value)
        digest.update(bytes([len(children)]))
        for child in sorted(children):
            digest.update(bytes.fromhex(child))
        return digest.hexdigest()

    def _object_phase(self, state):
        phase, draining, _, _, _, _ = self._read_meta(state)
        if phase == "draining":
            raise ValueError("the object pool is unavailable while a drain is in progress")
        return phase, draining

    def _require_object_pool(self):
        """Return the object meta for an enabled, usable pool."""
        self._require_managed()
        with self._state_connect() as state:
            phase, draining = self._object_phase(state)
            enabled, capacity, used, count, _ = self._read_object_meta(state)
        if not enabled:
            raise ValueError("the object pool has not been enabled")
        return phase, draining, capacity, used, count

    def _object_owner(self, object_id, phase, draining):
        return self._rendezvous(object_id, self._active_names(phase, draining))

    def enable_objects(self, capacity_bytes):
        self._require_managed()
        if isinstance(capacity_bytes, bool) or not isinstance(capacity_bytes, int) \
                or not (1 <= capacity_bytes <= MAX_OBJECT_CAPACITY):
            raise ValueError(
                f"capacity_bytes must be an int between 1 and {MAX_OBJECT_CAPACITY}")
        with self._state_connect() as state:
            self._object_phase(state)
            enabled, capacity, _, _, _ = self._read_object_meta(state)
            if enabled:
                if capacity != capacity_bytes:
                    raise ValueError(
                        "the object pool is already enabled with a different capacity")
                return None
            state.execute("BEGIN IMMEDIATE")
            try:
                state.execute(
                    "UPDATE object_meta SET enabled = 1, capacity_bytes = ? "
                    "WHERE slot = 1", (capacity_bytes,))
                state.execute("COMMIT")
            except BaseException:
                state.execute("ROLLBACK")
                raise
        return None

    def put_object(self, value, children=()):
        self._require_managed()
        if not isinstance(value, bytes):
            raise ValueError("object value must be bytes")
        if len(value) > MAX_OBJECT_BYTES:
            raise ValueError(f"an object body must be at most {MAX_OBJECT_BYTES} bytes")
        children = self._check_children(children)
        object_id = self._object_digest(value, children)
        encoded_children = json.dumps(sorted(children), separators=(",", ":"))

        with self._state_connect() as state:
            phase, draining = self._object_phase(state)
            enabled, capacity, used, count, _ = self._read_object_meta(state)
            if not enabled:
                raise ValueError("the object pool has not been enabled")
            # A retry of an object still in the pool is a no-op: no body rewrite
            # and no additional quota is consumed.
            if state.execute("SELECT 1 FROM objects WHERE object_id = ?",
                             (object_id,)).fetchone() is not None:
                return object_id
            for child in children:
                if state.execute("SELECT 1 FROM objects WHERE object_id = ?",
                                 (child,)).fetchone() is None:
                    raise ValueError(f"unknown child object {child!r}")
            if count + 1 > MAX_OBJECTS:
                raise ObjectCapacityExceeded(
                    f"a group holds at most {MAX_OBJECTS} objects")
            if used + len(value) > capacity:
                raise ObjectCapacityExceeded("the object pool is out of capacity")
            owner = self._object_owner(object_id, phase, draining)

            state.execute("BEGIN IMMEDIATE")
            try:
                # Write the body first: a shard that refuses the write consumes
                # no quota and registers nothing.
                with self._open(owner) as shard:
                    # A shard file that predates the object pool has no body
                    # table yet; create it lazily so no data migration is
                    # needed.
                    shard.execute("CREATE TABLE IF NOT EXISTS object_bodies ("
                                  "object_id TEXT PRIMARY KEY, value BLOB NOT NULL)")
                    shard.execute(
                        "INSERT OR IGNORE INTO object_bodies(object_id, value) "
                        "VALUES (?, ?)", (object_id, value))
                state.execute(
                    "INSERT INTO objects(object_id, size, children, owner, refcount) "
                    "VALUES (?, ?, ?, ?, 0)", (object_id, len(value),
                                               encoded_children, owner))
                for child in children:
                    state.execute(
                        "UPDATE objects SET refcount = refcount + 1 WHERE object_id = ?",
                        (child,))
                state.execute(
                    "UPDATE object_meta SET used_bytes = used_bytes + ?, "
                    "object_count = object_count + 1 WHERE slot = 1", (len(value),))
                state.execute("COMMIT")
            except BaseException:
                try:
                    state.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                # A registered-row failure must not leave a stray body behind.
                try:
                    with self._open(owner) as shard:
                        shard.execute(
                            "DELETE FROM object_bodies WHERE object_id = ?",
                            (object_id,))
                except (sqlite3.Error, ShardUnavailable):
                    pass
                raise
        return object_id

    def set_root(self, name, object_id):
        self._require_managed()
        self._check_root_name(name)
        if object_id is not None:
            self._check_object_id(object_id)
        with self._state_connect() as state:
            self._object_phase(state)
            enabled, _, _, _, _ = self._read_object_meta(state)
            if not enabled:
                raise ValueError("the object pool has not been enabled")
            state.execute("BEGIN IMMEDIATE")
            try:
                current = state.execute(
                    "SELECT object_id FROM object_roots WHERE name = ?",
                    (name,)).fetchone()
                if object_id is None:
                    if current is not None:
                        state.execute("DELETE FROM object_roots WHERE name = ?", (name,))
                        state.execute(
                            "UPDATE objects SET refcount = refcount - 1 "
                            "WHERE object_id = ?", (current[0],))
                    state.execute("COMMIT")
                    return None
                if state.execute("SELECT 1 FROM objects WHERE object_id = ?",
                                 (object_id,)).fetchone() is None:
                    raise ValueError("root target is not a registered object")
                if current is None:
                    count = state.execute(
                        "SELECT COUNT(*) FROM object_roots").fetchone()[0]
                    if count >= MAX_OBJECT_ROOTS:
                        raise ValueError(
                            f"a group holds at most {MAX_OBJECT_ROOTS} named roots")
                    state.execute(
                        "INSERT INTO object_roots(name, object_id) VALUES (?, ?)",
                        (name, object_id))
                    state.execute(
                        "UPDATE objects SET refcount = refcount + 1 WHERE object_id = ?",
                        (object_id,))
                elif current[0] != object_id:
                    state.execute(
                        "UPDATE object_roots SET object_id = ? WHERE name = ?",
                        (object_id, name))
                    state.execute(
                        "UPDATE objects SET refcount = refcount - 1 WHERE object_id = ?",
                        (current[0],))
                    state.execute(
                        "UPDATE objects SET refcount = refcount + 1 WHERE object_id = ?",
                        (object_id,))
                state.execute("COMMIT")
            except BaseException:
                try:
                    state.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
        return None

    def get_root(self, name):
        self._require_managed()
        self._check_root_name(name)
        self._require_object_pool()
        with self._state_connect() as state:
            row = state.execute(
                "SELECT object_id FROM object_roots WHERE name = ?", (name,)).fetchone()
        return None if row is None else row[0]

    def get_object(self, object_id):
        self._require_managed()
        self._check_object_id(object_id)
        phase, draining, _, _, _ = self._require_object_pool()
        with self._state_connect() as state:
            row = state.execute(
                "SELECT owner, children FROM objects WHERE object_id = ?",
                (object_id,)).fetchone()
        if row is None:
            return None
        owner, encoded_children = row
        with self._open(owner) as shard:
            body = shard.execute(
                "SELECT value FROM object_bodies WHERE object_id = ?",
                (object_id,)).fetchone()
        if body is None:
            raise ShardUnavailable(
                f"registered object {object_id!r} has no body on shard {owner!r}")
        return body[0], tuple(json.loads(encoded_children))

    def object_stats(self):
        self._require_managed()
        _, _, capacity, used, count = self._require_object_pool()
        return {"used_bytes": used, "capacity_bytes": capacity, "objects": count}

    def reclaim_objects(self, limit):
        self._require_managed()
        if isinstance(limit, bool) or not isinstance(limit, int) \
                or not (1 <= limit <= MAX_RECLAIM_BATCH):
            raise ValueError(
                f"limit must be an int between 1 and {MAX_RECLAIM_BATCH}")
        with self._state_connect() as state:
            phase, draining = self._object_phase(state)
            enabled, _, _, _, cursor = self._read_object_meta(state)
            if not enabled:
                raise ValueError("the object pool has not been enabled")

        removed = []
        blocked = []
        work = 0
        with self._state_connect() as state:
            # Bounded index probes only: at most ``limit`` candidate metadata
            # rows are ever pulled, never a full sweep of objects or roots.
            rows = state.execute(
                "SELECT object_id, size, children, owner FROM objects "
                "WHERE refcount = 0 AND object_id > ? ORDER BY object_id LIMIT ?",
                (cursor, limit)).fetchall()
            if len(rows) < limit:
                rows.extend(state.execute(
                    "SELECT object_id, size, children, owner FROM objects "
                    "WHERE refcount = 0 AND object_id <= ? ORDER BY object_id LIMIT ?",
                    (cursor, limit - len(rows))).fetchall())

            for object_id, size, encoded_children, owner in rows:
                work += 1  # one metadata row plus at most four direct checks
                children = tuple(json.loads(encoded_children))
                try:
                    with self._open(owner) as shard:
                        shard.execute(
                            "DELETE FROM object_bodies WHERE object_id = ?",
                            (object_id,))
                except ShardUnavailable:
                    blocked.append(object_id)
                    continue
                state.execute("BEGIN IMMEDIATE")
                try:
                    # Re-check under the write lock: the row may already have
                    # been swept as a child in this same batch.
                    present = state.execute(
                        "SELECT size FROM objects WHERE object_id = ?",
                        (object_id,)).fetchone()
                    if present is None:
                        state.execute("COMMIT")
                        continue  # already unregistered; never report twice
                    state.execute("DELETE FROM objects WHERE object_id = ?",
                                  (object_id,))
                    for child in children:
                        state.execute(
                            "UPDATE objects SET refcount = refcount - 1 "
                            "WHERE object_id = ?", (child,))
                    state.execute(
                        "UPDATE object_meta SET used_bytes = used_bytes - ?, "
                        "object_count = object_count - 1 WHERE slot = 1",
                        (present[0],))
                    state.execute("COMMIT")
                except BaseException:
                    try:
                        state.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                    raise
                removed.append((object_id, present[0]))

            last = rows[-1][0] if rows else cursor
            state.execute("UPDATE object_meta SET reclaim_cursor = ? WHERE slot = 1",
                          (last,))
            pending = state.execute(
                "SELECT 1 FROM objects WHERE refcount = 0 LIMIT 1").fetchone() is not None
        return {"work": work, "removed": removed, "blocked": blocked,
                "pending": pending}

    # -------------------------------------------------------- release install

    @staticmethod
    def _release_closure(state, root_id):
        """Metadata of every object reachable from ``root_id``.

        Returns ``{object_id: (size, children, owner, refcount)}`` using only
        the managed state database: the affected roots and references decide
        the scope, never a sweep of all bodies.  A release may span at most
        ``MAX_INSTALL_CLOSURE`` distinct objects.
        """
        closure = {}
        queue = [root_id]
        while queue:
            object_id = queue.pop()
            if object_id in closure:
                continue
            row = state.execute(
                "SELECT size, children, owner, refcount FROM objects "
                "WHERE object_id = ?", (object_id,)).fetchone()
            if row is None:
                raise ShardUnavailable(
                    f"release references unregistered object {object_id!r}")
            children = tuple(json.loads(row[1]))
            closure[object_id] = (row[0], children, row[2], row[3])
            queue.extend(children)
            if len(closure) > MAX_INSTALL_CLOSURE:
                raise ValueError(
                    f"a release may involve at most {MAX_INSTALL_CLOSURE} "
                    "distinct objects")
        return closure

    @staticmethod
    def _release_body_matches(object_id, body, size, children):
        """A body is trustworthy when its length and content id match."""
        return len(body) == size and \
            ShardMap._object_digest(body, children) == object_id

    def install_release(self, source, source_root, target_root):
        """Atomically replace ``target_root`` with the release at ``source_root``.

        ``source`` is the managed artifact pool, ``self`` the managed live
        pool; their state databases and node files must not overlap, and
        neither pool may be draining.  The whole release reachable from
        ``source_root`` is delivered: objects already registered here whose
        target shard holds a body matching the source object's length and
        content id are reused without reading the source copy; every other
        object is fetched from its source owner shard, verified the same
        way, and written or corrected on its target owner shard.  Only
        objects exclusive to the replaced ``target_root`` closure that lose
        their last reference in the switch are deleted, and their freed
        quota counts in the same atomic switch.  Returns the installed root
        object id.
        """
        self._require_managed()
        if not isinstance(source, ShardMap) or not source._managed:
            raise ValueError(
                "source must be a managed ShardMap with an enabled object pool")
        self._check_root_name(source_root)
        self._check_root_name(target_root)
        own_files = {self._state_path}
        own_files.update(str(path) for path in self._nodes.values())
        source_files = {source._state_path}
        source_files.update(str(path) for path in source._nodes.values())
        if own_files & source_files:
            raise ValueError(
                "source and target state databases and node files must not "
                "overlap")

        # ---- the release to deliver: source metadata only, no bodies yet
        with source._state_connect() as source_state:
            source._object_phase(source_state)
            source_enabled, _, _, _, _ = source._read_object_meta(source_state)
            if not source_enabled:
                raise ValueError("the source object pool has not been enabled")
            row = source_state.execute(
                "SELECT object_id FROM object_roots WHERE name = ?",
                (source_root,)).fetchone()
            if row is None:
                raise ValueError(f"unknown source root {source_root!r}")
            new_root_id = row[0]
            new_closure = self._release_closure(source_state, new_root_id)

        # ---- target metadata: replaced closure, registrations, quota
        with self._state_connect() as state:
            phase, draining = self._object_phase(state)
            enabled, capacity, used, count, _ = self._read_object_meta(state)
            if not enabled:
                raise ValueError("the target object pool has not been enabled")
            names = self._active_names(phase, draining)
            if not MIN_INSTALL_NODES <= len(names) <= MAX_INSTALL_NODES:
                raise ValueError(
                    f"install requires between {MIN_INSTALL_NODES} and "
                    f"{MAX_INSTALL_NODES} active target nodes")
            row = state.execute(
                "SELECT object_id FROM object_roots WHERE name = ?",
                (target_root,)).fetchone()
            old_root_id = row[0] if row is not None else None
            if old_root_id is None:
                roots = state.execute(
                    "SELECT COUNT(*) FROM object_roots").fetchone()[0]
                if roots >= MAX_OBJECT_ROOTS:
                    raise ValueError(
                        f"a group holds at most {MAX_OBJECT_ROOTS} named roots")
                old_closure = {}
            else:
                old_closure = self._release_closure(state, old_root_id)
            registered = {}
            for object_id in new_closure:
                row = state.execute(
                    "SELECT owner FROM objects WHERE object_id = ?",
                    (object_id,)).fetchone()
                if row is not None:
                    registered[object_id] = row[0]

        # Only objects exclusive to the replaced release may be freed, and
        # only when the root switch removes their last reference; every other
        # named root and every reference from a still-registered object keeps
        # them, rooted or not.  The graph is acyclic (children must be
        # registered before their referrers), so the cascade terminates.
        candidates = set(old_closure) - set(new_closure)
        deleted = []
        if candidates:
            remaining = {object_id: meta[3]
                         for object_id, meta in old_closure.items()}
            if old_root_id != new_root_id:
                remaining[old_root_id] -= 1
            stack = [object_id for object_id in candidates
                     if remaining[object_id] == 0]
            deleted_set = set()
            while stack:
                object_id = stack.pop()
                if object_id in deleted_set:
                    continue
                deleted_set.add(object_id)
                deleted.append(object_id)  # parents always precede children
                for child in old_closure[object_id][1]:
                    remaining[child] -= 1
                    if child in candidates and remaining[child] == 0:
                        stack.append(child)

        to_register = [object_id for object_id in new_closure
                       if object_id not in registered]
        add_bytes = sum(new_closure[object_id][0] for object_id in to_register)
        del_bytes = sum(old_closure[object_id][0] for object_id in deleted)
        # Quota is settled from registrations alone, before any body is read.
        if used + add_bytes - del_bytes > capacity:
            raise ObjectCapacityExceeded("the object pool is out of capacity")
        if count + len(to_register) - len(deleted) > MAX_OBJECTS:
            raise ObjectCapacityExceeded(
                f"a group holds at most {MAX_OBJECTS} objects")

        # ---- bodies: reuse verified target bodies, fetch the rest
        writes = {}  # object_id -> (target owner, verified body)
        for object_id, (size, children, source_owner, _) in new_closure.items():
            owner = registered.get(object_id)
            if owner is not None:
                try:
                    with self._open(owner) as shard:
                        row = shard.execute(
                            "SELECT value FROM object_bodies "
                            "WHERE object_id = ?", (object_id,)).fetchone()
                except ShardUnavailable:
                    row = None  # cannot verify: replace it from the source
                if row is not None and self._release_body_matches(
                        object_id, row[0], size, children):
                    continue  # verified body already on the target shard
            else:
                owner = self._rendezvous(object_id, names)
            with source._open(source_owner) as shard:
                row = shard.execute(
                    "SELECT value FROM object_bodies WHERE object_id = ?",
                    (object_id,)).fetchone()
            if row is None:
                raise ShardUnavailable(
                    f"no trustworthy body for object {object_id!r}")
            body = row[0]
            if not self._release_body_matches(object_id, body, size, children):
                raise ShardUnavailable(
                    f"source body for object {object_id!r} failed verification")
            writes[object_id] = (owner, body)

        if not writes and not deleted and old_root_id == new_root_id:
            return new_root_id  # the same complete release is already installed

        # ---- one atomic switch across the state db and the involved shards
        shard_writes = {}
        for object_id, (owner, body) in writes.items():
            shard_writes.setdefault(owner, []).append((object_id, body))
        shard_deletes = {}
        for object_id in deleted:
            owner = old_closure[object_id][2]
            shard_deletes.setdefault(owner, []).append(object_id)
        involved = sorted(set(shard_writes) | set(shard_deletes))

        state = sqlite3.connect(self._state_path, timeout=30.0,
                                isolation_level=None, uri=True)
        try:
            try:
                state.execute("PRAGMA journal_mode = DELETE")
            except sqlite3.Error as error:
                raise ShardUnavailable(
                    f"managed state is unavailable: {error}") from error
            aliases = {}
            for index, owner in enumerate(involved):
                alias = f"install_shard_{index}"
                try:
                    state.execute("ATTACH DATABASE ? AS " + alias,
                                  (self._nodes[owner].as_uri() + "?mode=rw",))
                    row = state.execute(
                        f"SELECT name FROM {alias}.shard_identity "
                        "WHERE slot = 1").fetchone()
                    state.execute(f"PRAGMA {alias}.journal_mode = DELETE")
                except sqlite3.Error as error:
                    raise ShardUnavailable(f"shard {owner!r}: {error}") from error
                if row != (owner,):
                    raise ShardUnavailable(
                        f"shard {owner!r} has the wrong identity")
                aliases[owner] = alias
            try:
                # Rollback-journal mode makes this multi-file transaction
                # atomic: a crash anywhere leaves every file either fully at
                # the pre-install state or fully at the post-install state,
                # so no unregistered body and no bodiless registration can
                # ever be left behind.
                state.execute("BEGIN IMMEDIATE")
                for owner in sorted(shard_writes):
                    alias = aliases[owner]
                    state.execute(
                        f"CREATE TABLE IF NOT EXISTS {alias}.object_bodies ("
                        "object_id TEXT PRIMARY KEY, value BLOB NOT NULL)")
                    for object_id, body in sorted(shard_writes[owner]):
                        state.execute(
                            f"INSERT OR REPLACE INTO {alias}.object_bodies("
                            "object_id, value) VALUES (?, ?)",
                            (object_id, body))
                for owner in sorted(shard_deletes):
                    alias = aliases[owner]
                    for object_id in sorted(shard_deletes[owner]):
                        state.execute(
                            f"DELETE FROM {alias}.object_bodies "
                            "WHERE object_id = ?", (object_id,))
                for object_id in to_register:
                    size, children, _, _ = new_closure[object_id]
                    state.execute(
                        "INSERT INTO objects(object_id, size, children, owner, "
                        "refcount) VALUES (?, ?, ?, ?, 0)",
                        (object_id, size,
                         json.dumps(sorted(children), separators=(",", ":")),
                         writes[object_id][0]))
                for object_id in to_register:
                    for child in new_closure[object_id][1]:
                        state.execute(
                            "UPDATE objects SET refcount = refcount + 1 "
                            "WHERE object_id = ?", (child,))
                if old_root_id is None:
                    state.execute(
                        "INSERT INTO object_roots(name, object_id) "
                        "VALUES (?, ?)", (target_root, new_root_id))
                    state.execute(
                        "UPDATE objects SET refcount = refcount + 1 "
                        "WHERE object_id = ?", (new_root_id,))
                elif old_root_id != new_root_id:
                    state.execute(
                        "UPDATE object_roots SET object_id = ? WHERE name = ?",
                        (new_root_id, target_root))
                    state.execute(
                        "UPDATE objects SET refcount = refcount - 1 "
                        "WHERE object_id = ?", (old_root_id,))
                    state.execute(
                        "UPDATE objects SET refcount = refcount + 1 "
                        "WHERE object_id = ?", (new_root_id,))
                for object_id in deleted:
                    cursor = state.execute(
                        "DELETE FROM objects WHERE object_id = ? "
                        "AND refcount = 0", (object_id,))
                    if cursor.rowcount != 1:
                        raise ShardUnavailable(
                            f"object {object_id!r} is still referenced")
                    for child in old_closure[object_id][1]:
                        state.execute(
                            "UPDATE objects SET refcount = refcount - 1 "
                            "WHERE object_id = ?", (child,))
                state.execute(
                    "UPDATE object_meta SET used_bytes = used_bytes + ?, "
                    "object_count = object_count + ? WHERE slot = 1",
                    (add_bytes - del_bytes, len(to_register) - len(deleted)))
                state.execute("COMMIT")
            except ShardUnavailable:
                try:
                    state.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            except sqlite3.Error as error:
                try:
                    state.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise ShardUnavailable(
                    f"the install transaction was refused: {error}") from error
        finally:
            state.close()
        return new_root_id

