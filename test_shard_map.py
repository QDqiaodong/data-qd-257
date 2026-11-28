import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from shard_map import ShardMap, ShardUnavailable, initialize_node


class ShardMapTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.nodes = {name: self.root / f"{name}.db" for name in ("east", "west")}
        for name, path in self.nodes.items():
            initialize_node(path, name)
        self.router = ShardMap(self.nodes)

    def test_router_reopens_and_places_each_key_in_one_real_database(self):
        keys = tuple(f"key-{index}" for index in range(20))
        assigned = {key: self.router.put(key, key.encode()) for key in keys}
        self.assertEqual(set(assigned.values()), set(self.nodes))
        reversed_nodes = dict(reversed(tuple(self.nodes.items())))
        restarted = ShardMap(reversed_nodes)
        for name, path in self.nodes.items():
            with closing(sqlite3.connect(path)) as db:
                actual = {row[0] for row in db.execute("SELECT key FROM entries")}
            self.assertEqual(actual, {key for key, owner in assigned.items() if owner == name})
        for key, name in assigned.items():
            self.assertEqual(restarted.owner(key), name)
            self.assertEqual(restarted.get(key), key.encode())

    def test_overwrite_and_missing_owner_do_not_have_missing_key_semantics(self):
        self.assertIsNone(self.router.get("absent"))
        owner = self.router.put("sample", b"old")
        self.assertEqual(self.router.put("sample", b"new"), owner)
        self.assertEqual(self.router.get("sample"), b"new")
        path = self.nodes[owner]
        path.rename(path.with_suffix(".offline"))
        with self.assertRaises(ShardUnavailable):
            self.router.get("sample")
        with self.assertRaises(ShardUnavailable):
            self.router.put("sample", b"ignored")
        self.assertFalse(path.exists())

    def test_incorrect_node_binding_is_rejected(self):
        nodes = {"east": self.nodes["west"], "west": self.nodes["east"]}
        with self.assertRaisesRegex(ShardUnavailable, "wrong identity"):
            ShardMap(nodes).get("sample")
        with self.assertRaises(ValueError):
            initialize_node(self.nodes["west"], "east")
