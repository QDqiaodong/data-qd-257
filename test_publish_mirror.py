"""端到端验收：跨片原子发布、可续读基线镜像、预算交接与摘盘协同。"""

import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from shard_map import (
    BatchConflict,
    DrainIncomplete,
    MirrorExpired,
    ShardMap,
    ShardUnavailable,
    initialize_node,
)

NAMES = ("drain", "east", "west")
LATE = "k-00-late"


def add_write_trap(path, message="injected write failure"):
    """让目标分片拒绝一切 entries 写入（读取与身份检查仍正常）。"""
    with closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TRIGGER fail_writes BEFORE INSERT ON entries "
                   f"BEGIN SELECT RAISE(ABORT, '{message}'); END")
        db.execute("CREATE TRIGGER fail_writes_upd BEFORE UPDATE ON entries "
                   f"BEGIN SELECT RAISE(ABORT, '{message}'); END")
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


class PublishAndMirrorTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.nodes = build_group(self.root)
        self.state_path = self.root / "state.db"

    def router(self):
        return ShardMap(self.nodes, state_path=self.state_path)

    def static_view(self, names=NAMES):
        return ShardMap({name: self.nodes[name] for name in names})

    # ------------------------------------------------------------ validation

    def test_batch_validation_and_static_rejection(self):
        router = self.router()
        with self.assertRaises(ValueError):
            router.put_batch({}, {})  # 空更新
        with self.assertRaises(ValueError):
            router.put_batch([], {"k": b"v"})  # 非映射
        with self.assertRaises(ValueError):
            router.put_batch({"k": b"v"}, {"k": "not-bytes"})
        with self.assertRaises(ValueError):
            router.put_batch({}, {"": b"v"})
        with self.assertRaises(ValueError):
            router.put_batch({}, {"k": b"v" * (64 * 1024 + 1)})
        with self.assertRaises(ValueError):
            router.put_batch({}, {"键" * 129: b"v"})
        many = {f"k{i:02d}": b"v" for i in range(9)}
        with self.assertRaises(ValueError):
            router.put_batch({}, many)
        with self.assertRaises(ValueError):
            router.put_batch({}, {"k": None})  # None 只允许出现在 expected
        static = self.static_view()
        for call in (
            lambda: static.begin_mirror(1),
            lambda: static.snapshot_page("t", None, 1),
            lambda: static.seal_mirror("t"),
            lambda: static.changes_page("t", 0, 1),
            lambda: static.close_mirror("t"),
        ):
            with self.assertRaises(ValueError):
                call()
        with self.assertRaises(ValueError):
            static.put_batch({}, {"k": b"v"})
        for bad in (0, 129, True, 1.0, "2"):
            with self.assertRaises(ValueError):
                router.begin_mirror(bad)
        token, _ = router.begin_mirror(1)
        with self.assertRaises(ValueError):
            router.begin_mirror(1)  # 名额已占用
        for bad in (0, 65, True):
            with self.assertRaises(ValueError):
                router.snapshot_page(token, None, bad)
            with self.assertRaises(ValueError):
                router.changes_page(token, -1, bad)
        with self.assertRaises(ValueError):
            router.snapshot_page(token, 42, 1)  # 非字符串键
        router.close_mirror(token)

    def test_conflict_changes_nothing_and_read_failure_wins(self):
        router = self.router()
        router.put("k-00", b"old")
        router.put("k-01", b"stay")
        before = (router.get("k-00"), router.get("k-01"))
        # 预期不符（包含不存在预期与值不匹配）
        with self.assertRaises(BatchConflict):
            router.put_batch({"k-01": None}, {"k-00": b"new"})
        with self.assertRaises(BatchConflict):
            router.put_batch({"k-00": b"other"}, {"k-00": b"new"})
        self.assertEqual((router.get("k-00"), router.get("k-01")), before)
        # 提交号没有被失败消耗：前两次成功 put 已占 rev0/rev1，本次为 rev2
        self.assertEqual(router.put_batch({"k-00": b"old"}, {"k-00": b"go"}), 2)

        # 读取所需分片不可用优先于冲突
        path = self.nodes["drain"]
        path.rename(path.with_suffix(".offline"))
        try:
            with self.assertRaises(ShardUnavailable):
                router.put_batch({"k-00": b"definitely-wrong"}, {"k-00": b"x"})
        finally:
            path.with_suffix(".offline").rename(path)

    def test_write_rejection_leaves_no_half_batch_and_no_migration_regression(self):
        router = self.router()
        # 初态写入
        self.assertEqual(router.put("a-11", b"keep"), "drain")
        self.assertEqual(router.put("k-00", b"old"), "drain")
        self.assertEqual(router.put("k-01", b""), "west")

        # 摘盘：预算 1 的批次先把 k-00=old 搬到 east（a-11 随后也会被搬到目标）
        router.begin_drain("drain")
        moved = {}
        while "k-00" not in moved:
            moved.update(router.drain_step(1))
        self.assertEqual(moved["k-00"], "copied")
        # 旧归属改写为 base（基线要看到新值）
        self.assertEqual(router.put("k-00", b"base"), "drain")
        with self.assertRaises(DrainIncomplete):
            router.finish_drain()

        # 重新搬齐：k-00 因改写重新成为候选；a-11 若首批未搬则本轮到位
        flat = {}
        for _ in range(16):
            step = router.drain_step(8)
            if not step:
                break
            flat.update(step)
        self.assertEqual(flat.get("k-00"), "copied")
        self.assertEqual(self.static_view(("east", "west")).get("k-00"), b"base")
        self.assertEqual(self.static_view(("east", "west")).get("a-11"), b"keep")

        updates = {"k-00": b"new", "k-01": b"filled"}
        # 错误预期：k-01 实际存在空字节
        with self.assertRaises(BatchConflict):
            router.put_batch({"k-01": None}, updates)
        self.assertEqual(router.get("k-00"), b"base")
        self.assertEqual(router.get("k-01"), b"")

        # 让 k-00 的归属片 drain 拒绝写入；k-01 归 west
        add_write_trap(self.nodes["drain"])
        try:
            with self.assertRaises(ShardUnavailable):
                router.put_batch(
                    {"k-00": b"base", "k-01": b""}, updates)
        finally:
            remove_write_trap(self.nodes["drain"])
        actual = (router.get("k-00"), router.get("k-01"))
        self.assertEqual(actual, (b"base", b""),
                         f"失败发布后各片实际值: k-00={actual[0]!r}, k-01={actual[1]!r}")
        # 已搬键没有重新进入待搬：目标 east 仍持有 base，且迁移表未被失败发布改动
        self.assertEqual(self.static_view(("east", "west")).get("k-00"), b"base")
        with closing(sqlite3.connect(self.state_path)) as state_db:
            migration = dict(state_db.execute(
                "SELECT key, ver - copied_ver FROM migration").fetchall())
        self.assertEqual(migration.get("k-00"), 0)

        # 让 west 拒绝写入，验证另一方向也不留半批
        add_write_trap(self.nodes["west"])
        try:
            with self.assertRaises(ShardUnavailable):
                router.put_batch(
                    {"k-00": b"base", "k-01": b""}, updates)
        finally:
            remove_write_trap(self.nodes["west"])
        self.assertEqual((router.get("k-00"), router.get("k-01")), (b"base", b""))

        # 解除拒绝后同一批成功：前面 4 次成功 put 占 rev0..3，本批为 rev4
        revision = router.put_batch({"k-00": b"base", "k-01": b""}, updates)
        self.assertEqual(revision, 4)  # a-11=0, k-00=1, k-01=2, base 改写=3, 本批=4
        self.assertEqual((router.get("k-00"), router.get("k-01")), (b"new", b"filled"))
        # 普通 ShardMap 同样读到
        self.assertEqual(self.static_view().get("k-00"), b"new")
        # 已搬键 k-00 又被改写：摘盘确认必须发现新值未搬
        with self.assertRaises(DrainIncomplete):
            router.finish_drain()

        # 基线游标 k-00 之后再写一个普通 put（k-00-late 归 west）
        late_rev = router.put(LATE, b"late")
        self.assertEqual(late_rev, "west")

        # 搬齐并确认
        pending = {}
        for _ in range(8):
            pending.update(router.drain_step(8))
        self.assertEqual(pending.get("k-00"), "copied")
        remaining_view = self.static_view(("east", "west"))
        self.assertEqual(remaining_view.get("k-00"), b"new")
        self.assertEqual(remaining_view.get(LATE), b"late")
        self.assertEqual(router.drain_step(8), {})
        self.assertEqual(router.finish_drain(), ("east", "west"))

        # 旧盘可以移走，之后不再访问
        old_path = self.nodes["drain"]
        old_path.rename(old_path.with_suffix(".offline"))
        reopened = self.router()
        self.assertEqual(reopened.get("k-00"), b"new")
        self.assertEqual(reopened.get(LATE), b"late")
        self.assertEqual(reopened.owner("k-00"), "east")

    # ------------------------------------------------------------- baseline

    def _publish_baseline_scenario(self):
        router = self.router()
        router.put("a-11", b"keep")       # rev 0 -> drain
        router.put("k-00", b"old")        # rev 1 -> drain
        router.put("k-01", b"")           # rev 2 -> west
        router.begin_drain("drain")
        moved = {}
        while "k-00" not in moved:
            moved.update(router.drain_step(8))
        self.assertEqual(moved["k-00"], "copied")
        router.put("k-00", b"base")       # rev 3
        token, base_revision = router.begin_mirror(2)
        # 基线首批内容（打开时的逻辑值，目标副本不重复/不盖源值）
        first = router.snapshot_page(token, None, 64)
        self.assertEqual(first, [("a-11", b"keep"), ("k-00", b"base"), ("k-01", b"")])
        return router, token, base_revision

    def test_baseline_is_frozen_and_resumable_across_processes(self):
        router, token, _ = self._publish_baseline_scenario()
        # 打开镜像后继续改写未拉取/已拉取的键并插新键
        router.put_batch({"k-00": b"base"}, {"k-00": b"new", "k-01": b"filled"})  # rev 4
        router.put("z-zzz", b"inserted")  # rev 5
        # 分页：每页 2 条，模拟分批拉取后“重开进程”
        p1 = router.snapshot_page(token, None, 2)
        self.assertEqual(p1, [("a-11", b"keep"), ("k-00", b"base")])
        reopened = self.router()
        p2 = reopened.snapshot_page(token, "k-00", 2)
        self.assertEqual(p2, [("k-01", b"")])
        p3 = reopened.snapshot_page(token, "k-01", 2)
        self.assertEqual(p3, [])
        # 重读已拉取页得到冻结内容
        self.assertEqual(reopened.snapshot_page(token, None, 2),
                         [("a-11", b"keep"), ("k-00", b"base")])
        # after_key 必须是有效键
        with self.assertRaises(ValueError):
            reopened.snapshot_page(token, "missing-key", 2)
        # 满页语义
        router2 = self.router()
        self.assertEqual(len(router2.snapshot_page(token, None, 2)), 2)

    def test_full_handoff_replay_matches_source_at_seal(self):
        router, token, base_revision = self._publish_baseline_scenario()
        # base_revision=3：rev4 是跨片批（含两个更新），rev5 是普通 put，预算 2 恰好
        router.put_batch({"k-00": b"base", "k-01": b""},
                         {"k-00": b"new", "k-01": b"filled"})  # rev 4
        router.put(LATE, b"late")         # rev 5 -> west
        seal_rev = router.seal_mirror(token)
        self.assertEqual(seal_rev, 5)
        # 封存后线上再改一次，不推进边界
        router.put("k-00", b"after-seal")  # rev 6
        self.assertEqual(router.seal_mirror(token), 5)

        # 每页一个提交拉增量：第一条含两个更新，第二条只有普通 put
        c1 = router.changes_page(token, base_revision, 1)
        self.assertEqual(c1, [(4, {"k-00": b"new", "k-01": b"filled"})])
        c2 = router.changes_page(token, 4, 1)
        self.assertEqual(c2, [(5, {LATE: b"late"})])
        c3 = router.changes_page(token, 5, 1)
        self.assertEqual(c3, [])

        # 回放：基线 + 增量 = 封存时完整数据
        mirror = {}
        after = None
        while True:
            page = router.snapshot_page(token, after, 64)
            if not page:
                break
            mirror.update(page)
            after = page[-1][0]
        for revision, updates in c1 + c2:
            mirror.update(updates)

        # 期望：源库在封存版本（rev5）的完整数据（rev6 的后续改写不进入交付）
        expected = {"a-11": b"keep", "k-00": b"new", "k-01": b"filled",
                    LATE: b"late"}
        self.assertEqual(mirror, expected)
        # 与受管视图核对（线上 rev6 已覆盖 k-00，但交付边界固定在 rev5）
        for key, value in expected.items():
            self.assertEqual(router.get(key), value if key != "k-00" else b"after-seal")
        # 区间两端与非法参数
        with self.assertRaises(ValueError):
            router.changes_page(token, base_revision - 1, 1)
        with self.assertRaises(ValueError):
            router.changes_page(token, seal_rev + 1, 1)
        with self.assertRaises(ValueError):
            router.changes_page(token, base_revision, True)
        # 摘盘完成后移走旧盘，已封存镜像不依赖它
        pending = {}
        for _ in range(8):
            pending.update(router.drain_step(8))
        router.finish_drain()
        self.nodes["drain"].rename(self.nodes["drain"].with_suffix(".offline"))
        # 释放后 token 失效；整个过程不需要访问已移走的旧盘
        router.close_mirror(token)
        with self.assertRaises(ValueError):
            router.snapshot_page(token, None, 1)
        with self.assertRaises(ValueError):
            router.changes_page(token, base_revision, 1)

    def test_baseline_excludes_takeover_copies_during_drain(self):
        router = self.router()
        router.put("k-00", b"old")
        router.put("k-01", b"stay")
        router.begin_drain("drain")
        # 只搬 k-00，不切换；east 上出现接管副本
        self.assertEqual(router.drain_step(1), {"k-00": "copied"})
        token, _ = router.begin_mirror(1)
        baseline = dict(router.snapshot_page(token, None, 64))
        self.assertEqual(baseline, {"k-00": b"old", "k-01": b"stay"})
        router.close_mirror(token)
        # 切换后的基线只含活动拓扑逻辑值，且旧盘缺失也能封存
        for _ in range(6):
            router.drain_step(8)
        router.finish_drain()
        self.nodes["drain"].rename(self.nodes["drain"].with_suffix(".offline"))
        token2, _ = self.router().begin_mirror(1)
        baseline2 = dict(self.router().snapshot_page(token2, None, 64))
        self.assertEqual(baseline2, {"k-00": b"old", "k-01": b"stay"})
        self.assertEqual(self.router().seal_mirror(token2), 1)

    # ------------------------------------------------------------- budgets

    def test_budget_exact_fit_vs_overrun_and_restart(self):
        # 两份相同盘组
        (self.root / "a").mkdir(exist_ok=True)
        (self.root / "b").mkdir(exist_ok=True)
        group_a = build_group(self.root / "a")
        group_b = build_group(self.root / "b")
        map_a = ShardMap(group_a, state_path=self.root / "a" / "state.db")
        map_b = ShardMap(group_b, state_path=self.root / "b" / "state.db")
        key = "k-01"  # 两组路由一致（west）
        self.assertEqual(map_a.put(key, b"v1"), "west")
        self.assertEqual(map_b.put(key, b"v1"), "west")

        token_a, base_a = map_a.begin_mirror(1)
        token_b, base_b = map_b.begin_mirror(1)

        # 各成功一次普通写入：恰好达到预算，仍可完整交接
        map_a.put(key, b"v2")
        map_b.put(key, b"v2")
        # A 组在预算用满时封存；B 组保持未封存，让下一次成功提交去过量
        self.assertEqual(map_a.seal_mirror(token_a), base_a + 1)

        # A 组用错误旧值核对 -> 拒绝；B 组用正确旧值 -> 成功
        with self.assertRaises(BatchConflict):
            map_a.put_batch({key: b"stale"}, {key: b"v3"})
        rev_b = map_b.put_batch({key: b"v2"}, {key: b"v3"})
        self.assertEqual(map_b.get(key), b"v3")
        self.assertEqual(rev_b, 2)

        # 被拒绝的 A 组：线上值不变，封存镜像仍交付一次完整提交
        self.assertEqual(map_a.get(key), b"v2")
        delivered_a = map_a.changes_page(token_a, base_a, 64)
        self.assertEqual(delivered_a, [(1, {key: b"v2"})])

        # B 组未封存，第二次成功提交超过预算 1 -> 镜像失效，但业务写入成功
        with self.assertRaises(MirrorExpired):
            map_b.snapshot_page(token_b, None, 1)
        with self.assertRaises(MirrorExpired):
            map_b.seal_mirror(token_b)
        with self.assertRaises(MirrorExpired):
            map_b.changes_page(token_b, base_b, 1)
        # A 组交付完成后释放名额
        map_a.close_mirror(token_a)
        # 释放过量镜像后可重新开始，分页读到最新线上值
        map_b.close_mirror(token_b)
        new_token, new_base = map_b.begin_mirror(1)
        self.assertEqual(new_base, 2)
        self.assertEqual(map_b.snapshot_page(new_token, None, 64),
                         [(key, b"v3")])

    def test_budget_overrun_marks_expiry_only_on_success(self):
        router = self.router()
        token, base = router.begin_mirror(2)
        router.put("k-01", b"a")           # rev 0
        router.put_batch({}, {"k-00": b"b"})  # rev 1
        # 两次成功后恰好达到预算：未过量
        self.assertEqual(router.seal_mirror(token), 1)
        router.close_mirror(token)

        token2, _ = router.begin_mirror(2)
        router.put("k-01", b"c")           # rev 2
        # 失败发布不消耗预算
        add_write_trap(self.nodes["west"])
        try:
            with self.assertRaises(ShardUnavailable):
                router.put_batch({}, {"k-01": b"d"})
        finally:
            remove_write_trap(self.nodes["west"])
        router.put("k-01", b"d")           # rev 3，恰好第二次
        router.put("k-01", b"e")           # rev 4，第三次 -> 过量
        with self.assertRaises(MirrorExpired):
            router.snapshot_page(token2, None, 1)
        # 仍可关闭释放名额
        router.close_mirror(token2)
        token3, base3 = router.begin_mirror(1)
        self.assertEqual(base3, 4)

    def test_unavailable_shard_during_open_does_not_consume_slot(self):
        router = self.router()
        router.put("k-00", b"v")
        path = self.nodes["west"]
        path.rename(path.with_suffix(".offline"))
        try:
            with self.assertRaises(ShardUnavailable):
                router.begin_mirror(1)
        finally:
            path.with_suffix(".offline").rename(path)
        # 打开失败不占名额
        token, _ = router.begin_mirror(1)
        router.close_mirror(token)

    def test_mirror_survives_drain_switch_and_old_file_removal(self):
        router = self.router()
        router.put("k-00", b"v0")       # drain
        router.put("k-01", b"w0")       # west
        router.begin_drain("drain")
        token, base = router.begin_mirror(128)
        # 摘盘与切换本身不产生提交；镜像基线在切换前后一致可读
        for _ in range(8):
            if not router.drain_step(8):
                break
        self.assertEqual(router.finish_drain(), ("east", "west"))
        self.assertEqual(
            dict(router.snapshot_page(token, None, 64)),
            {"k-00": b"v0", "k-01": b"w0"})
        # 切换后的新提交按新拓扑写入，并出现在封存增量里
        revision = router.put("k-00", b"v1")
        self.assertEqual(revision, "east")
        seal = router.seal_mirror(token)
        self.assertEqual(
            router.changes_page(token, base, 64),
            [(2, {"k-00": b"v1"})])
        # 移走旧盘后封存镜像仍完整可读
        self.nodes["drain"].rename(self.nodes["drain"].with_suffix(".off"))
        reopened = self.router()
        self.assertEqual(
            dict(reopened.snapshot_page(token, None, 64)),
            {"k-00": b"v0", "k-01": b"w0"})
        self.assertEqual(reopened.changes_page(token, base, 64),
                         [(2, {"k-00": b"v1"})])
        self.assertEqual(seal, 2)

    def test_snapshot_paging_boundaries_and_token_validation(self):
        router = self.router()
        for index in range(5):
            router.put(f"k{index}", b"v")
        token, _ = router.begin_mirror(128)
        # 满页、续页、读尽
        self.assertEqual(len(router.snapshot_page(token, None, 3)), 3)
        middle = router.snapshot_page(token, "k2", 3)
        self.assertEqual([k for k, _ in middle], ["k3", "k4"])
        self.assertEqual(router.snapshot_page(token, "k4", 3), [])
        # 无效 token / 非字符串 token
        with self.assertRaises(ValueError):
            router.snapshot_page("not-a-token", None, 1)
        with self.assertRaises(ValueError):
            router.snapshot_page(None, None, 1)
        with self.assertRaises(ValueError):
            router.seal_mirror("")
        # 同一盘组只能保留一个镜像
        with self.assertRaises(ValueError):
            router.begin_mirror(1)
        router.close_mirror(token)
        # 关闭后再用即无效，名额释放后可重开
        with self.assertRaises(ValueError):
            router.snapshot_page(token, None, 1)
        token2, _ = router.begin_mirror(1)
        router.close_mirror(token2)

    def test_distinct_key_cap_is_enforced_and_backfilled_for_legacy_state(self):
        import shard_map
        original_cap = shard_map.MAX_BUSINESS_KEYS
        shard_map.MAX_BUSINESS_KEYS = 4
        try:
            router = self.router()
            for index in range(4):
                router.put(f"k{index}", b"v")
            with self.assertRaises(ValueError):
                router.put("k4", b"v")
            # 达到上限后改写仍允许；批量新增被整体拒绝
            router.put("k0", b"new")
            with self.assertRaises(ValueError):
                router.put_batch({}, {"new1": b"a", "new2": b"b"})
            self.assertIsNone(router.get("new1"))
            # 重开实例后计数仍生效
            with self.assertRaises(ValueError):
                self.router().put("k5", b"v")
        finally:
            shard_map.MAX_BUSINESS_KEYS = original_cap

        # 旧版状态（无 key_count 列）原地升级并回填既有键数
        legacy_root = self.root / "legacy"
        legacy_root.mkdir()
        legacy_nodes = build_group(legacy_root)
        legacy_path = legacy_root / "legacy-cap.db"
        with closing(sqlite3.connect(legacy_path)) as db:
            db.execute("CREATE TABLE meta (slot INTEGER PRIMARY KEY CHECK(slot = 1), "
                       "phase TEXT NOT NULL, draining_node TEXT, "
                       "scanned INTEGER NOT NULL DEFAULT 0, cursor INTEGER NOT NULL DEFAULT 0)")
            db.execute("CREATE TABLE config_nodes (name TEXT PRIMARY KEY, path TEXT NOT NULL)")
            db.execute("CREATE TABLE migration (key TEXT PRIMARY KEY, "
                       "ver INTEGER NOT NULL, copied_ver INTEGER NOT NULL)")
            db.executemany("INSERT INTO config_nodes(name, path) VALUES (?, ?)",
                           ((name, str(path)) for name, path in legacy_nodes.items()))
            db.execute("INSERT INTO meta(slot, phase, draining_node, scanned, cursor) "
                       "VALUES (1, 'idle', NULL, 0, 0)")
            db.commit()
        with closing(sqlite3.connect(legacy_nodes["west"])) as db:
            db.execute("INSERT INTO entries VALUES (?, ?)", ("legacy-1", b"v"))
            db.execute("INSERT INTO entries VALUES (?, ?)", ("legacy-2", b"v"))
            db.commit()
        upgraded = ShardMap(legacy_nodes, state_path=legacy_path)
        with closing(sqlite3.connect(legacy_path)) as db:
            self.assertEqual(
                db.execute("SELECT key_count FROM meta WHERE slot = 1").fetchone()[0], 2)
        # 回填后再写一个新键，计数推进到 3
        upgraded.put("fresh", b"v")
        with closing(sqlite3.connect(legacy_path)) as db:
            self.assertEqual(
                db.execute("SELECT key_count FROM meta WHERE slot = 1").fetchone()[0], 3)

    def test_changes_range_endpoints_and_unsealed_rejection(self):
        router = self.router()
        router.put("k-01", b"a")
        router.put("k-01", b"b")
        token, base = router.begin_mirror(2)
        router.put("k-01", b"c")       # rev 2
        # 未封存读增量 -> ValueError（即使未过量）
        with self.assertRaises(ValueError):
            router.changes_page(token, base, 1)
        seal = router.seal_mirror(token)
        self.assertEqual(seal, 2)
        # after_revision 可取区间两端
        self.assertEqual(router.changes_page(token, base, 64),
                         [(2, {"k-01": b"c"})])
        self.assertEqual(router.changes_page(token, seal, 64), [])
        # 越界 / 布尔 / 非整数
        for bad in (base - 1, seal + 1):
            with self.assertRaises(ValueError):
                router.changes_page(token, bad, 1)
        for bad in (True, 1.0, "2"):
            with self.assertRaises(ValueError):
                router.changes_page(token, base, bad)

    def test_legacy_state_and_node_files_open_in_place(self):
        # 先用旧版结构手工建一份受管状态（无 commits/mirrors/next_revision）
        state_path = self.root / "legacy-state.db"
        with closing(sqlite3.connect(state_path)) as db:
            db.execute("CREATE TABLE meta (slot INTEGER PRIMARY KEY CHECK(slot = 1), "
                       "phase TEXT NOT NULL, draining_node TEXT, "
                       "scanned INTEGER NOT NULL DEFAULT 0, cursor INTEGER NOT NULL DEFAULT 0)")
            db.execute("CREATE TABLE config_nodes (name TEXT PRIMARY KEY, path TEXT NOT NULL)")
            db.execute("CREATE TABLE migration (key TEXT PRIMARY KEY, "
                       "ver INTEGER NOT NULL, copied_ver INTEGER NOT NULL)")
            db.executemany("INSERT INTO config_nodes(name, path) VALUES (?, ?)",
                           ((name, str(path)) for name, path in self.nodes.items()))
            db.execute("INSERT INTO meta(slot, phase, draining_node, scanned, cursor) "
                       "VALUES (1, 'idle', NULL, 0, 0)")
            db.commit()
        # 旧节点库里的既有数据直接进入基线
        with closing(sqlite3.connect(self.nodes["west"])) as db:
            db.execute("INSERT INTO entries VALUES (?, ?)", ("legacy-key", b"legacy"))
            db.commit()
        router = ShardMap(self.nodes, state_path=state_path)
        self.assertEqual(router.get("legacy-key"), b"legacy")
        # 旧受管状态第一次支持提交功能，提交号从 0 起
        self.assertEqual(router.put_batch({}, {"k-01": b"first"}), 0)
        token, base = router.begin_mirror(1)
        self.assertEqual(base, 0)
        baseline = dict(router.snapshot_page(token, None, 64))
        self.assertEqual(baseline, {"k-01": b"first", "legacy-key": b"legacy"})
        self.assertEqual(router.seal_mirror(token), 0)


if __name__ == "__main__":
    unittest.main()
