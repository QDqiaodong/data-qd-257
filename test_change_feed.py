"""端到端验收：带容量约束的前缀变更订阅（change feed）。

覆盖：
  1. 26 字节容量下 wide/narrow 订阅与预算 1 镜像的确认对照、封存对照；
  2. 失败语义、移片重开续读、迟到订阅、空字节与确认次序、旧 token 失效；
  3. 原地启用、长历史分页不扫他人待交付、镜像释放、摘盘/条带协同与校验。
"""

import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from shard_map import (
    BatchConflict,
    ChangeFeedFull,
    MirrorExpired,
    ShardMap,
    ShardUnavailable,
    initialize_node,
)

NAMES = ("east", "west")


def add_write_trap(path):
    with closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TRIGGER fail_writes BEFORE INSERT ON entries "
                   "BEGIN SELECT RAISE(ABORT, 'injected write failure'); END")
        db.execute("CREATE TRIGGER fail_writes_upd BEFORE UPDATE ON entries "
                   "BEGIN SELECT RAISE(ABORT, 'injected write failure'); END")
        db.commit()


def remove_write_trap(path):
    with closing(sqlite3.connect(path)) as db:
        db.execute("DROP TRIGGER IF EXISTS fail_writes")
        db.execute("DROP TRIGGER IF EXISTS fail_writes_upd")
        db.commit()


def build_group(root):
    nodes = {name: root / f"{name}.db" for name in NAMES}
    for name, path in nodes.items():
        initialize_node(path, name)
    return nodes


class ChangeFeedCase(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.nodes = build_group(self.root)
        self.state_path = self.root / "state.db"

    def router(self):
        return ShardMap(self.nodes, state_path=self.state_path)

    def prime(self, capacity=26):
        router = self.router()
        router.enable_change_feed(capacity)
        wide = router.open_change_feed("wide", "cfg/")
        narrow = router.open_change_feed("narrow", "cfg/a")
        mirror, _ = router.begin_mirror(1)
        return router, wide, narrow, mirror


class CapacityAndMirrorContrastTest(ChangeFeedCase):
    """本地验收 1：确认状态与镜像封存如何改变同一次发布的结果。"""

    def _initial_commit(self, router, wide, narrow):
        revision = router.put_batch(
            {}, {"cfg/a": b"AAA", "cfg/b": b"BB", "misc": b"x"})
        self.assertEqual(revision, 0)
        self.assertEqual(
            router.change_feed_stats(),
            {"used_bytes": 23, "capacity_bytes": 26, "entries": 3})
        self.assertEqual(router.read_change_feed(wide, 64),
                         [(0, {"cfg/a": b"AAA", "cfg/b": b"BB"})])
        self.assertEqual(router.read_change_feed(narrow, 64),
                         [(0, {"cfg/a": b"AAA"})])
        # cfg/a 与 cfg/b 分属两片
        self.assertEqual(router.owner("cfg/a"), "east")
        self.assertEqual(router.owner("cfg/b"), "west")

    def test_unacked_unsealed_mirror_rejects_but_still_delivers(self):
        router, wide, narrow, mirror = self.prime()
        self._initial_commit(router, wide, narrow)
        with self.assertRaises(ChangeFeedFull):
            router.put("cfg/c", b"CCCCCCCC")
        # 镜像仍可封存并完整交付提交 0 的三个键
        self.assertEqual(router.seal_mirror(mirror), 0)
        self.assertEqual(
            router.changes_page(mirror, -1, 64),
            [(0, {"cfg/a": b"AAA", "cfg/b": b"BB", "misc": b"x"})])
        self.assertIsNone(router.get("cfg/c"))

    def test_wide_ack_keeps_usage_until_mirror_requirement_goes_away(self):
        router, wide, narrow, mirror = self.prime()
        self._initial_commit(router, wide, narrow)
        router.ack_change_feed(wide, 0)
        # wide 确认后用量仍为 23：narrow 与镜像仍需要这些载荷
        self.assertEqual(router.change_feed_stats()["used_bytes"], 23)
        # 未封存镜像将因这次写入过量，它的要求被撤销后只剩 narrow 的 cfg/a
        revision = router.put_batch({}, {"cfg/c": b"CCCCCCCC"})
        self.assertEqual(revision, 1)
        self.assertEqual(
            router.change_feed_stats(),
            {"used_bytes": 23, "capacity_bytes": 26, "entries": 2})
        self.assertEqual(router.read_change_feed(narrow, 64),
                         [(0, {"cfg/a": b"AAA"})])
        self.assertEqual(router.read_change_feed(wide, 64),
                         [(1, {"cfg/c": b"CCCCCCCC"})])
        with self.assertRaises(MirrorExpired):
            router.snapshot_page(mirror, None, 1)

    def test_sealed_mirror_blocks_until_closed_even_with_acks(self):
        router, wide, narrow, mirror = self.prime()
        self._initial_commit(router, wide, narrow)
        router.ack_change_feed(wide, 0)
        self.assertEqual(router.seal_mirror(mirror), 0)
        # 已封存镜像的交付要求不能被过量规则撤销
        with self.assertRaises(ChangeFeedFull):
            router.put("cfg/c", b"CCCCCCCC")
        self.assertEqual(
            router.changes_page(mirror, -1, 64),
            [(0, {"cfg/a": b"AAA", "cfg/b": b"BB", "misc": b"x"})])
        # 只有关闭镜像后才有空间提交
        router.close_mirror(mirror)
        self.assertEqual(router.put("cfg/c", b"CCCCCCCC"), "east")
        self.assertEqual(router.read_change_feed(wide, 64),
                         [(1, {"cfg/c": b"CCCCCCCC"})])


class FailureReopenAndAckOrderTest(ChangeFeedCase):
    """本地验收 2：拒绝、重开、迟到订阅与确认次序。"""

    def test_conflict_refusal_reopen_late_subscriber_and_ack_order(self):
        router, wide, narrow, mirror = self.prime()
        router.put_batch({}, {"cfg/a": b"AAA", "cfg/b": b"BB", "misc": b"x"})
        router.ack_change_feed(wide, 0)
        baseline = dict(router.snapshot_page(mirror, None, 64))

        # 错误预期发起本可容纳的更新 -> BatchConflict
        with self.assertRaises(BatchConflict):
            router.put_batch({"cfg/c": b"surprise"}, {"cfg/c": b"CCCCCCCC"})
        # east 的 SQLite 拒写这个键 -> ShardUnavailable
        add_write_trap(self.nodes["east"])
        try:
            with self.assertRaises(ShardUnavailable):
                router.put_batch({}, {"cfg/c": b"CCCCCCCC"})
        finally:
            remove_write_trap(self.nodes["east"])

        # 两种拒绝后用量、订阅待交付与镜像基线不变
        self.assertEqual(router.change_feed_stats()["used_bytes"], 23)
        self.assertEqual(router.read_change_feed(wide, 64), [])
        self.assertEqual(router.read_change_feed(narrow, 64),
                         [(0, {"cfg/a": b"AAA"})])
        self.assertEqual(dict(router.snapshot_page(mirror, None, 64)), baseline)

        # 解除故障重试，提交号仍为 1
        self.assertEqual(router.put_batch({}, {"cfg/c": b"CCCCCCCC"}), 1)

        # 移走 east：新实例只靠状态库重读订阅，不访问原分片
        self.nodes["east"].rename(self.root / "east.offline")
        reopened = self.router()
        self.assertEqual(reopened.read_change_feed(narrow, 64),
                         [(0, {"cfg/a": b"AAA"})])
        self.assertEqual(reopened.read_change_feed(wide, 64),
                         [(1, {"cfg/c": b"CCCCCCCC"})])
        # wide 之前的确认（rev0）可安全重试
        reopened.ack_change_feed(wide, 0)

        # 恢复原片，确认 narrow 的提交 0
        (self.root / "east.offline").rename(self.nodes["east"])
        router.ack_change_feed(narrow, 0)

        # 迟到订阅 late 也订阅 cfg/，但不能收到旧的提交 1
        late = router.open_change_feed("late", "cfg/")
        self.assertEqual(router.read_change_feed(late, 64), [])

        # 提交 2 只更新 misc（无订阅匹配，不交付），提交 3 写空字节
        self.assertEqual(router.put("misc", b"y"), "east")
        self.assertEqual(
            router.put_batch({"misc": b"y"}, {"cfg/a": b""}), 3)

        self.assertEqual(router.read_change_feed(wide, 64),
                         [(1, {"cfg/c": b"CCCCCCCC"}), (3, {"cfg/a": b""})])
        self.assertEqual(router.read_change_feed(narrow, 64),
                         [(3, {"cfg/a": b""})])
        self.assertEqual(router.read_change_feed(late, 64),
                         [(3, {"cfg/a": b""})])

        # 跳过 1 确认 3 必须拒绝
        with self.assertRaises(ValueError):
            router.ack_change_feed(wide, 3)
        # 按序确认 wide，再关闭 narrow
        router.ack_change_feed(wide, 1)
        router.ack_change_feed(wide, 3)
        router.close_change_feed(narrow)
        # 空字节变更仍须保留给 late（1 + 5 + 0 = 6 字节）
        self.assertEqual(router.read_change_feed(late, 64),
                         [(3, {"cfg/a": b""})])
        self.assertEqual(
            router.change_feed_stats(),
            {"used_bytes": 6, "capacity_bytes": 26, "entries": 1})
        router.ack_change_feed(late, 3)
        self.assertEqual(
            router.change_feed_stats(),
            {"used_bytes": 0, "capacity_bytes": 26, "entries": 0})

        # 重新登记 narrow 使用新 token，旧 token 不能读也不能确认
        new_narrow = router.open_change_feed("narrow", "cfg/a")
        self.assertNotEqual(new_narrow, narrow)
        with self.assertRaises(ValueError):
            router.read_change_feed(narrow, 1)
        with self.assertRaises(ValueError):
            router.ack_change_feed(narrow, 3)


class EnablePagingAndRegressionTest(ChangeFeedCase):
    """本地验收 3：原地启用、长历史有界查询与既有功能回归。"""

    def test_enable_on_existing_group_requires_mirror_closed(self):
        router = self.router()
        router.put("old/1", b"v1")
        router.put("old/2", b"v2")
        token, _ = router.begin_mirror(2)
        with self.assertRaises(ValueError):
            router.enable_change_feed(26)
        router.close_mirror(token)
        router.enable_change_feed(26)
        # 原值、配置身份和下一提交号保留
        self.assertEqual(router.get("old/1"), b"v1")
        self.assertEqual(router.get("old/2"), b"v2")
        self.assertEqual(router.put_batch({}, {"new/1": b"v3"}), 2)
        # 启用前的提交不需要再交付或占用额度
        sub = router.open_change_feed("sub", "old/")
        self.assertEqual(router.read_change_feed(sub, 64), [])
        self.assertEqual(router.change_feed_stats()["used_bytes"], 0)
        # 启用前的提交载荷不再留在 commits 表
        with closing(sqlite3.connect(self.state_path)) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM commits").fetchone()[0], 0)

    def test_enable_idempotent_and_capacity_change_rejected(self):
        router = self.router()
        router.enable_change_feed(26)
        router.enable_change_feed(26)
        with self.assertRaises(ValueError):
            router.enable_change_feed(27)

    def test_long_history_paging_and_ack_are_indexed_and_bounded(self):
        router = self.router()
        router.enable_change_feed(16_777_216)
        token_a = router.open_change_feed("a", "noise/")
        token_b = router.open_change_feed("b", "cfg/")
        for index in range(60):
            router.put_batch({}, {f"noise/{index:03d}": b"x"})
        router.put_batch({}, {"cfg/one": b"v"})       # rev60
        for index in range(60, 120):
            router.put_batch({}, {f"noise/{index:03d}": b"x"})
        router.put_batch({}, {"cfg/two": b"w"})       # rev121

        # 分页直接定位 B 的匹配提交；无匹配提交不占 limit
        self.assertEqual(router.read_change_feed(token_b, 64),
                         [(60, {"cfg/one": b"v"}), (121, {"cfg/two": b"w"})])
        self.assertEqual(router.read_change_feed(token_b, 1),
                         [(60, {"cfg/one": b"v"})])
        with closing(sqlite3.connect(self.state_path)) as db:
            plan = db.execute(
                "EXPLAIN QUERY PLAN SELECT DISTINCT rev FROM feed_pending "
                "WHERE token = ? AND rev > ? ORDER BY rev LIMIT ?",
                (token_b, -1, 64)).fetchall()
            self.assertTrue(
                any("feed_pending_rev" in row[-1] for row in plan), plan)
            ack_plan = db.execute(
                "EXPLAIN QUERY PLAN SELECT MIN(rev) FROM feed_pending "
                "WHERE token = ?", (token_b,)).fetchall()
            self.assertTrue(
                any("feed_pending_rev" in row[-1] for row in ack_plan),
                ack_plan)
            a_debt = db.execute(
                "SELECT COUNT(DISTINCT rev) FROM feed_pending WHERE token = ?",
                (token_a,)).fetchone()[0]
        self.assertEqual(a_debt, 120)

        # B 确认自己的两条，不走访 A 的 120 条待交付历史
        router.ack_change_feed(token_b, 60)
        router.ack_change_feed(token_b, 121)
        self.assertEqual(router.read_change_feed(token_b, 64), [])
        with closing(sqlite3.connect(self.state_path)) as db:
            self.assertEqual(db.execute(
                "SELECT COUNT(DISTINCT rev) FROM feed_pending WHERE token = ?",
                (token_a,)).fetchone()[0], 120)

    def test_closing_mirror_releases_only_its_own_payload(self):
        router = self.router()
        router.enable_change_feed(16_777_216)
        token_a = router.open_change_feed("a", "noise/")
        router.put_batch({}, {"noise/1": b"x"})
        mirror, base = router.begin_mirror(128)
        # other/ 不匹配任何订阅：仅镜像需要
        router.put_batch({}, {"other/only": b"z"})
        self.assertEqual(router.seal_mirror(mirror), 1)
        self.assertEqual(
            router.changes_page(mirror, base, 64),
            [(1, {"other/only": b"z"})])
        used_before = router.change_feed_stats()["used_bytes"]
        router.close_mirror(mirror)
        used_after = router.change_feed_stats()["used_bytes"]
        self.assertLess(used_after, used_before)
        # 订阅所欠的 noise/1 仍保留
        self.assertEqual(router.read_change_feed(token_a, 64),
                         [(0, {"noise/1": b"x"})])

    def test_feed_enabled_drain_and_stripe_still_work(self):
        three_nodes = {name: self.root / f"{name}.db"
                       for name in ("east", "west", "north")}
        for name, path in three_nodes.items():
            initialize_node(path, name)
        router = ShardMap(three_nodes, state_path=self.state_path)
        router.enable_change_feed(16_777_216)

        def key_on(node, prefix):
            index = 0
            while True:
                key = f"{prefix}-{index}"
                if router.owner(key) == node:
                    return key
                index += 1

        stripe_keys = {name: key_on(name, "cfg") for name in three_nodes}
        initial = {name: name[0].encode() * 16 for name in three_nodes}
        for name, key in stripe_keys.items():
            router.put(key, initial[name])
        router.protect_stripe("s1", list(stripe_keys.values()), 16)
        sub = router.open_change_feed("sub", "cfg")
        revision = router.put_batch(
            {stripe_keys["east"]: initial["east"]},
            {stripe_keys["west"]: b"w" * 16})
        self.assertEqual(
            router.read_change_feed(sub, 64),
            [(revision, {stripe_keys["west"]: b"w" * 16})])
        self.assertEqual(router.get(stripe_keys["east"]), initial["east"])
        router.drop_stripe("s1")

        # 摘盘仍可完成，摘盘后的提交继续进入 feed
        router.begin_drain("east")
        while router.drain_step(64):
            pass
        self.assertEqual(router.finish_drain(), ("north", "west"))
        next_rev = router.put_batch({}, {"cfg/after": b"q"})
        self.assertEqual(router.read_change_feed(sub, 64)[-1],
                         (next_rev, {"cfg/after": b"q"}))

    def test_unrequired_changes_are_released_immediately(self):
        router = self.router()
        router.enable_change_feed(26)
        # 没有任何订阅或镜像：变更即时释放
        router.put_batch({}, {"lonely/key": b"payload"})
        self.assertEqual(
            router.change_feed_stats(),
            {"used_bytes": 0, "capacity_bytes": 26, "entries": 0})
        with closing(sqlite3.connect(self.state_path)) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM feed_entries").fetchone()[0], 0)
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM commits").fetchone()[0], 0)

    def test_state_refusal_changes_nothing_and_retry_keeps_revision(self):
        router, wide, narrow, mirror = self.prime()
        router.put_batch({}, {"cfg/a": b"AAA", "cfg/b": b"BB", "misc": b"x"})
        # 对齐验收 2：先确认 wide，使 8 字节值的新写入恰好可容纳
        # （cfg/c 计 1+5+8=14 字节；镜像过量释放后 23 + 14 - 14 = 23 ≤ 26）
        router.ack_change_feed(wide, 0)
        stats_before = router.change_feed_stats()
        with closing(sqlite3.connect(self.state_path)) as db:
            next_before = db.execute(
                "SELECT next_revision FROM meta WHERE slot=1").fetchone()[0]
            db.execute(
                "CREATE TRIGGER reject_feed BEFORE INSERT ON feed_entries "
                "BEGIN SELECT RAISE(ABORT, 'injected feed refusal'); END")
            db.commit()
        try:
            with self.assertRaises(ShardUnavailable):
                router.put_batch({}, {"cfg/c": b"CCCCCCCC"})
        finally:
            with closing(sqlite3.connect(self.state_path)) as db:
                db.execute("DROP TRIGGER IF EXISTS reject_feed")
                db.commit()
        self.assertEqual(router.change_feed_stats(), stats_before)
        with closing(sqlite3.connect(self.state_path)) as db:
            self.assertEqual(db.execute(
                "SELECT next_revision FROM meta WHERE slot=1").fetchone()[0],
                next_before)
        self.assertEqual(
            router.put_batch({}, {"cfg/c": b"CCCCCCCC"}), next_before)


class ValidationTest(ChangeFeedCase):
    def test_parameter_validation_and_static_rejection(self):
        router = self.router()
        for bad in (0, 16_777_217, True, 1.0, "26", -1):
            with self.assertRaises(ValueError):
                router.enable_change_feed(bad)
        router.enable_change_feed(26)
        with self.assertRaises(ValueError):
            router.enable_change_feed(27)

        for bad_name in ("", "x" * 65, 123, None):
            with self.assertRaises(ValueError):
                router.open_change_feed(bad_name, "p/")
        with self.assertRaises(ValueError):
            router.open_change_feed("big", "字" * 86)  # 258 UTF-8 字节
        token = router.open_change_feed("dup", "a/")
        with self.assertRaises(ValueError):
            router.open_change_feed("dup", "b/")
        self.assertEqual(router.open_change_feed("dup", "a/"), token)

        for index in range(7):  # 已有 dup，再开 7 个即达 8 个上限
            router.open_change_feed(f"s{index}", f"p{index}/")
        with self.assertRaises(ValueError):
            router.open_change_feed("ninth", "z/")

        for bad_limit in (0, 65, True, 1.0, "1"):
            with self.assertRaises(ValueError):
                router.read_change_feed(token, bad_limit)
        for bad_rev in (-1, True, 1.0, "1"):
            with self.assertRaises(ValueError):
                router.ack_change_feed(token, bad_rev)
        with self.assertRaises(ValueError):
            router.ack_change_feed(token, 0)  # 尚无待确认提交
        with self.assertRaises(ValueError):
            router.read_change_feed("bogus", 1)
        router.close_change_feed(token)
        with self.assertRaises(ValueError):
            router.read_change_feed(token, 1)
        with self.assertRaises(ValueError):
            router.ack_change_feed(token, 0)

        static = ShardMap(self.nodes)
        for call in (
            lambda: static.enable_change_feed(26),
            lambda: static.open_change_feed("n", ""),
            lambda: static.read_change_feed("t", 1),
            lambda: static.ack_change_feed("t", 0),
            lambda: static.close_change_feed("t"),
            lambda: static.change_feed_stats(),
        ):
            with self.assertRaises(ValueError):
                call()

    def test_feed_apis_rejected_when_disabled(self):
        router = self.router()
        token = "whatever"
        with self.assertRaises(ValueError):
            router.open_change_feed("n", "")
        with self.assertRaises(ValueError):
            router.read_change_feed(token, 1)
        with self.assertRaises(ValueError):
            router.ack_change_feed(token, 0)
        with self.assertRaises(ValueError):
            router.close_change_feed(token)
        with self.assertRaises(ValueError):
            router.change_feed_stats()

    def test_empty_prefix_matches_everything_and_bytes_are_accounted(self):
        router = self.router()
        router.enable_change_feed(26)
        all_sub = router.open_change_feed("all", "")
        router.put_batch({}, {"k": b""})  # 空值仍有 1 + 1 + 0 = 2 字节开销
        self.assertEqual(router.read_change_feed(all_sub, 64), [(0, {"k": b""})])
        self.assertEqual(
            router.change_feed_stats(),
            {"used_bytes": 2, "capacity_bytes": 26, "entries": 1})
        # 同键跨提交是不同变更，各计一次
        router.put_batch({}, {"k": b"ab"})  # 1 + 1 + 2 = 4
        self.assertEqual(
            router.change_feed_stats()["used_bytes"], 6)
        self.assertEqual(
            router.read_change_feed(all_sub, 64),
            [(0, {"k": b""}), (1, {"k": b"ab"})])

    def test_reopened_instance_shares_feed_state(self):
        router = self.router()
        router.enable_change_feed(26)
        token = router.open_change_feed("sub", "cfg/")
        router.put_batch({}, {"cfg/k": b"v"})
        reopened = self.router()
        self.assertEqual(reopened.read_change_feed(token, 64),
                         [(0, {"cfg/k": b"v"})])
        reopened.ack_change_feed(token, 0)
        self.assertEqual(router.read_change_feed(token, 64), [])
        self.assertEqual(reopened.change_feed_stats(),
                         router.change_feed_stats())


if __name__ == "__main__":
    unittest.main()
