"""对象池：共享对象回收、写入配额与离线分片协同。"""

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from shard_map import (
    ObjectCapacityExceeded,
    ShardMap,
    ShardUnavailable,
    initialize_node,
)

NAMES = ("east", "west")


def build_group(root):
    nodes = {name: root / f"{name}.db" for name in NAMES}
    for name, path in nodes.items():
        initialize_node(path, name)
    return nodes


class ObjectPoolTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    # ------------------------------------------------------------- helpers

    def build(self, root):
        root.mkdir(parents=True, exist_ok=True)
        return build_group(root)

    def router(self, nodes, root):
        return ShardMap(nodes, state_path=root / "state.db")

    def move_away(self, nodes, name):
        nodes[name].rename(nodes[name].with_suffix(".offline"))

    def restore(self, nodes, name):
        nodes[name].with_suffix(".offline").rename(nodes[name])

    def acceptance_layout(self, router):
        """Pick bodies so the 3-byte parent lands on east and everything else
        needed on west, keeping total bodies at exactly 15 bytes."""
        shared = exclusive = independent = None
        for a in range(32, 96):
            for b in range(32, 96):
                candidate = bytes((a, b))
                if router.owner(ShardMap._object_digest(candidate, ())) == "west":
                    shared = candidate
                    break
            if shared:
                break
        for a in range(32, 96):
            candidate = bytes((a,))
            if router.owner(ShardMap._object_digest(candidate, ())) == "west":
                exclusive = candidate
                break
        from shard_map import ShardMap as _SM
        for a in range(32, 64):
            for b in range(32, 64):
                candidate = bytes((a, b, a, b, a))[:5]
                if router.owner(_SM._object_digest(candidate, ())) == "west":
                    independent = candidate
                    break
            if independent:
                break
        shared_id = _SM._object_digest(shared, ())
        exclusive_id = _SM._object_digest(exclusive, ())
        for p in range(32, 96):
            for q in range(32, 96):
                parent = bytes((p, q, 1))
                if router.owner(_SM._object_digest(
                        parent, (shared_id, exclusive_id))) == "east":
                    return shared, exclusive, independent, parent
        raise AssertionError("no layout found")

    # --------------------------------------------------------------- tests

    def test_enable_validation_and_static_rejection(self):
        root = self.root / "a"
        nodes = self.build(root)
        static = ShardMap(nodes)
        for call in (
            lambda: static.enable_objects(1),
            lambda: static.put_object(b"x"),
            lambda: static.get_object("a" * 64),
            lambda: static.get_root("r"),
            lambda: static.set_root("r", None),
            lambda: static.object_stats(),
            lambda: static.reclaim_objects(1),
        ):
            with self.assertRaises(ValueError):
                call()

        router = self.router(nodes, root)
        for call in (
            lambda: router.put_object(b"x"),
            lambda: router.get_object("a" * 64),
            lambda: router.get_root("r"),
            lambda: router.set_root("r", None),
            lambda: router.object_stats(),
            lambda: router.reclaim_objects(1),
        ):
            with self.assertRaises(ValueError):
                call()  # enabled 之前一律拒绝

        for bad in (0, 6_553_600_001, True, 1.0, "5", None):
            with self.assertRaises(ValueError):
                router.enable_objects(bad)
        self.assertIsNone(router.enable_objects(15))
        self.assertIsNone(router.enable_objects(15))  # 相同容量幂等
        with self.assertRaises(ValueError):
            router.enable_objects(16)
        for bad in (0, 65, True, 1.0, "1"):
            with self.assertRaises(ValueError):
                router.reclaim_objects(bad)

    def test_object_validation_and_digest(self):
        root = self.root / "a"
        nodes = self.build(root)
        router = self.router(nodes, root)
        router.enable_objects(1000)
        for bad in ("text", bytearray(b"x"), None):
            with self.assertRaises(ValueError):
                router.put_object(bad)
        with self.assertRaises(ValueError):
            router.put_object(b"x" * (64 * 1024 + 1))
        for bad_children in (["0" * 64] * 5, ["0" * 64, "0" * 64],
                             ["Z" * 64], ["0" * 63], [123]):
            with self.assertRaises(ValueError):
                router.put_object(b"x", bad_children)
        with self.assertRaises(ValueError):
            router.put_object(b"x", ("0" * 64,))  # 不存在的子对象
        for bad_name in ("", "x" * 65, 5, None):
            with self.assertRaises(ValueError):
                router.set_root(bad_name, None)
        with self.assertRaises(ValueError):
            router.set_root("root", "nothex")
        with self.assertRaises(ValueError):
            router.set_root("root", "a" * 64)  # 未登记目标
        self.assertIsNone(router.get_root("missing"))
        self.assertIsNone(router.set_root("missing", None))  # 撤下不存在的根
        self.assertIsNone(router.get_object("a" * 64))  # 合法但未登记
        with self.assertRaises(ValueError):
            router.get_object("A" * 64)

        # 引用次序无关，空正文合法，children 排序返回
        child = router.put_object(b"")
        first = router.put_object(b"body", (child,))
        again = router.put_object(b"body", [child])
        self.assertEqual(first, again)
        self.assertEqual(router.get_object(first), (b"body", (child,)))

    def test_acceptance_shared_reclaim_with_offline_shard(self):
        base = self.root / "base"
        nodes_a = self.build(base / "a")
        nodes_b = self.build(base / "b")
        map_a = self.router(nodes_a, base / "a")
        map_b = self.router(nodes_b, base / "b")
        for router in (map_a, map_b):
            router.enable_objects(15)
        shared, exclusive, independent, parent = self.acceptance_layout(map_a)

        results = []
        for router in (map_a, map_b):
            shared_id = router.put_object(shared)
            exclusive_id = router.put_object(exclusive)
            independent_id = router.put_object(independent)
            parent_id = router.put_object(parent, (shared_id, exclusive_id))
            other_id = router.put_object(bytes((ord("O"), ord("t"), 1, 1)),
                                         (shared_id,))
            self.assertEqual(router.owner(parent_id), "east")
            self.assertEqual(router.owner(shared_id), "west")
            self.assertEqual(router.owner(exclusive_id), "west")
            self.assertEqual(router.owner(independent_id), "west")
            self.assertEqual(router.object_stats(),
                             {"used_bytes": 15, "capacity_bytes": 15,
                              "objects": 5})
            router.set_root("parent", parent_id)
            router.set_root("other", other_id)
            router.set_root("independent", independent_id)
            results.append((shared_id, exclusive_id, independent_id,
                            parent_id, other_id))

        (s_a, e_a, i_a, p_a, o_a) = results[0]
        (s_b, e_b, i_b, p_b, o_b) = results[1]
        self.assertEqual((s_a, e_a, i_a, p_a, o_a),
                         (s_b, e_b, i_b, p_b, o_b))

        entries = (
            (nodes_a, map_a, base / "a", p_a, i_a),
            (nodes_b, map_b, base / "b", p_b, i_b),
        )
        for nodes, router, group_root, p, i in entries:
            self.move_away(nodes, "east")
            router.set_root("parent", None)
            first = router.reclaim_objects(1)
            self.assertEqual(first["blocked"], [p])
            self.assertEqual(first["removed"], [])
            self.assertTrue(first["pending"])
            router.set_root("independent", None)
            second = router.reclaim_objects(1)
            self.assertEqual([oid for oid, _ in second["removed"]], [i])
            self.assertEqual(second["removed"][0][1], 5)
            # 健康片上的子对象仍可读，共享子对象也仍可读
            self.assertEqual(router.get_object(e_a), (exclusive, ()))
            self.assertEqual(router.get_object(s_a), (shared, ()))
            self.assertEqual(router.object_stats()["used_bytes"], 10)
            # 重开实例核对用量与对象数保持一致
            reopened = ShardMap(nodes, state_path=group_root / "state.db")
            self.assertEqual(reopened.object_stats(),
                             {"used_bytes": 10, "capacity_bytes": 15,
                              "objects": 4})
            with self.assertRaises(ObjectCapacityExceeded):
                reopened.put_object(b"NEWNEW")  # 6 字节超出余额
            self.restore(nodes, "east")

        # A：恢复前给仍登记的父对象重新挂根
        map_a.set_root("parent", p_a)
        self.assertEqual(map_a.reclaim_objects(64),
                         {"work": 0, "removed": [], "blocked": [],
                          "pending": False})
        self.assertEqual(map_a.object_stats(),
                         {"used_bytes": 10, "capacity_bytes": 15,
                          "objects": 4})
        with self.assertRaises(ObjectCapacityExceeded):
            map_a.put_object(b"NEWNEW")
        self.assertEqual(map_a.get_object(p_a),
                         (parent, tuple(sorted((s_a, e_a)))))
        self.assertEqual(map_a.get_object(s_a)[0], shared)
        self.assertEqual(map_a.get_object(e_a)[0], exclusive)

        # B：收掉父对象与独占子对象，保留另一个根与共享子对象
        batches = []
        for _ in range(8):
            report = map_b.reclaim_objects(1)
            batches.append(report)
            if report["pending"] is False:
                break
        removed = {oid for report in batches for oid, _ in report["removed"]}
        self.assertEqual(removed, {p_b, e_b})
        self.assertEqual(map_b.object_stats(),
                         {"used_bytes": 6, "capacity_bytes": 15,
                          "objects": 2})
        self.assertEqual(map_b.get_object(o_b), (bytes((79, 116, 1, 1)),
                                                  (s_b,)))
        self.assertEqual(map_b.get_object(s_b)[0], shared)
        new_id = map_b.put_object(b"NEWNEW")
        self.assertEqual(map_b.object_stats()["used_bytes"], 12)
        # 相同正文与引用重试只占一份配额
        self.assertEqual(map_b.put_object(b"NEWNEW"), new_id)
        self.assertEqual(map_b.object_stats()["used_bytes"], 12)

    def test_retry_does_not_consume_quota_or_rewrite(self):
        root = self.root / "a"
        nodes = self.build(root)
        router = self.router(nodes, root)
        router.enable_objects(10)
        child = router.put_object(b"ab")
        first = router.put_object(b"xyz", (child,))
        before = router.object_stats()
        for _ in range(5):
            self.assertEqual(router.put_object(b"xyz", (child,)), first)
        self.assertEqual(router.object_stats(), before)

    def test_capacity_counts_unrooted_and_reclaimable_objects(self):
        root = self.root / "a"
        nodes = self.build(root)
        router = self.router(nodes, root)
        router.enable_objects(6)
        a = router.put_object(b"aaa")  # 未挂根也计入
        self.assertEqual(router.object_stats()["used_bytes"], 3)
        b = router.put_object(b"bbb")
        with self.assertRaises(ObjectCapacityExceeded):
            router.put_object(b"x")
        self.assertEqual(router.object_stats()["objects"], 2)
        self.assertEqual(router.reclaim_objects(64)["pending"], False)
        self.assertEqual(router.object_stats(),
                         {"used_bytes": 0, "capacity_bytes": 6, "objects": 0})
        router.put_object(b"abcdef")  # 回收后额度恢复

    def test_drain_requires_empty_usable_pool(self):
        root = self.root / "a"
        nodes = self.build(root)
        router = self.router(nodes, root)
        router.enable_objects(100)
        oid = router.put_object(b"x")
        self.assertIsNone(router.set_root("r", oid))
        with self.assertRaises(ValueError):
            router.begin_drain("east")
        # 撤根并回收后池空，摘盘可以开始
        router.set_root("r", None)
        router.reclaim_objects(8)
        router.begin_drain("east")
        for call in (
            lambda: router.enable_objects(100),
            lambda: router.put_object(b"y"),
            lambda: router.get_object(oid),
            lambda: router.set_root("r", None),
            lambda: router.get_root("r"),
            lambda: router.object_stats(),
            lambda: router.reclaim_objects(1),
        ):
            with self.assertRaises(ValueError):
                call()
        router.drain_step(8)
        self.assertEqual(router.finish_drain(), ("west",))
        # 摘盘完成后对象池可继续使用
        self.assertIsNone(router.enable_objects(100))
        fresh = router.put_object(b"after")
        self.assertEqual(router.get_object(fresh), (b"after", ()))
        self.assertEqual(router.object_stats()["used_bytes"], 5)

    def test_offline_shard_reads_and_write_refusal_without_quota_loss(self):
        root = self.root / "a"
        nodes = self.build(root)
        router = self.router(nodes, root)
        router.enable_objects(1000)
        ids = {}
        for index in range(200):
            body = bytes((index % 256, (index // 256) + 1, 9))
            oid = router.put_object(body)
            ids.setdefault(router.owner(oid), (oid, body))
            if len(ids) == 2:
                break
        east_id, east_body = ids["east"]
        west_id, west_body = ids["west"]
        before = router.object_stats()
        self.move_away(nodes, "east")
        with self.assertRaises(ShardUnavailable):
            router.get_object(east_id)
        self.assertEqual(router.get_object(west_id), (west_body, ()))
        # 找一个归 east 但容量本够的新正文
        for index in range(400):
            body = bytes(((index * 7) % 256, 77, 3))
            if router.owner(ShardMap._object_digest(body, ())) == "east":
                break
        with self.assertRaises(ShardUnavailable):
            router.put_object(body)
        self.assertEqual(router.object_stats(), before)
        self.restore(nodes, "east")
        oid = router.put_object(body)
        self.assertEqual(router.get_object(oid), (body, ()))
        self.assertEqual(router.object_stats()["objects"], before["objects"] + 1)

    def test_child_on_offline_shard_still_referenceable_and_protected(self):
        root = self.root / "a"
        nodes = self.build(root)
        router = self.router(nodes, root)
        router.enable_objects(100)
        # 先只按摘要与归属挑选正文，避免登记多余对象
        east_body = None
        for index in range(400):
            body = bytes((index % 256, (index // 256) + 5, 4))
            digest = ShardMap._object_digest(body, ())
            if router.owner(digest) == "east":
                east_body = body
                break
        east_child = router.put_object(east_body)
        parent_body = None
        for index in range(400):
            candidate = bytes((41, index % 200, 7))
            digest = ShardMap._object_digest(candidate, (east_child,))
            if router.owner(digest) == "west":
                parent_body = candidate
                break
        self.move_away(nodes, "east")
        parent = router.put_object(parent_body, (east_child,))  # 仅引用离线对象也可登记
        self.assertEqual(router.get_object(parent), (parent_body, (east_child,)))
        router.set_root("parent", parent)
        router.set_root("parent", None)
        # 父仍登记时子对象受保护：先回收父，子随后因归属片离线而阻塞
        blocked, removed = set(), set()
        for _ in range(8):
            report = router.reclaim_objects(8)
            removed.update(oid for oid, _ in report["removed"])
            blocked.update(report["blocked"])
            if not report["pending"]:
                break
        self.assertIn(parent, removed)
        self.assertIn(east_child, blocked)  # 离线时不得把暂时读不到的对象当已回收
        self.assertNotIn(east_child, removed)
        self.restore(nodes, "east")
        reports = []
        for _ in range(8):
            report = router.reclaim_objects(8)
            reports.append(report)
            if not report["pending"]:
                break
        removed = {oid for r in reports for oid, _ in r["removed"]}
        self.assertIn(east_child, removed)
        self.assertEqual(router.object_stats()["objects"], 0)

    def test_kv_namespace_unaffected_by_objects(self):
        root = self.root / "a"
        nodes = self.build(root)
        router = self.router(nodes, root)
        router.enable_objects(50)
        router.put("key", b"value")
        oid = router.put_object(b"payload")  # 对象正文与键值互不影响
        router.set_root("r", oid)
        self.assertEqual(router.get("key"), b"value")
        self.assertEqual(router.get_object(oid), (b"payload", ()))
        # 回收对象不动普通键值；镜像契约照旧
        router.set_root("r", None)
        router.reclaim_objects(8)
        self.assertEqual(router.get("key"), b"value")
        self.assertIsNone(router.get_object(oid))
        token, base = router.begin_mirror(2)
        self.assertEqual(dict(router.snapshot_page(token, None, 64)),
                         {"key": b"value"})
        router.put_batch({"key": b"value"}, {"key": b"next"})
        self.assertEqual(router.seal_mirror(token), base + 1)
        router.close_mirror(token)


if __name__ == "__main__":
    unittest.main()
