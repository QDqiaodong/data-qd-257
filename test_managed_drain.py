import shutil
import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from shard_map import (
    DrainIncomplete,
    ShardMap,
    ShardUnavailable,
    initialize_node,
)

NAMES = ("drain", "east", "west")


class ManagedDrainTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.nodes = {name: self.root / f"{name}.db" for name in NAMES}
        for name, path in self.nodes.items():
            initialize_node(path, name)
        self.state_path = self.root / "drain-state.db"

    def router(self):
        return ShardMap(self.nodes, state_path=self.state_path)

    def move_away(self, name):
        path = self.nodes[name]
        path.rename(path.with_suffix(".offline"))

    def restore(self, name):
        path = self.nodes[name]
        path.with_suffix(".offline").rename(path)

    def static_remaining(self):
        return ShardMap({name: self.nodes[name] for name in ("east", "west")})

    def test_static_placement_matches_expected_acceptance_layout(self):
        router = self.router()
        self.assertEqual(router.owner("k-00"), "drain")
        self.assertEqual(router.owner("a-11"), "drain")
        self.assertEqual(router.owner("k-02"), "drain")
        self.assertEqual(router.owner("k-01"), "west")
        remaining = self.static_remaining()
        self.assertEqual(remaining.owner("k-00"), "east")
        self.assertEqual(remaining.owner("a-11"), "west")
        self.assertEqual(remaining.owner("k-02"), "west")
        self.assertEqual(remaining.owner("k-01"), "west")

    def test_acceptance_scenario_end_to_end_with_reopens(self):
        business = self.router()
        # 初态：k-00=old 在 drain，k-01=stay 在 west
        self.assertEqual(business.put("k-00", b"old"), "drain")
        self.assertEqual(business.put("k-01", b"stay"), "west")

        # 受管写入校验
        with self.assertRaises(ValueError):
            business.put("", b"x")
        with self.assertRaises(ValueError):
            business.put("k", "not-bytes")
        with self.assertRaises(ValueError):
            business.put("k", b"x" * (64 * 1024 + 1))
        with self.assertRaises(ValueError):
            business.put("k" * 257, b"x")
        business.put("big-value", b"v" * 65536)  # 恰好 64 KiB 合法
        business.put("k" * 64, b"k" * 256)  # 256 字节值合法

        business.begin_drain("drain")
        # 维护操作的顺序/参数校验
        with self.assertRaises(ValueError):
            business.begin_drain("east")
        with self.assertRaises(ValueError):
            business.begin_drain("ghost")
        for bad in (0, 257, True, 1.5):
            with self.assertRaises(ValueError):
                business.drain_step(bad)
        # 重复 begin 是无副作用重试
        self.assertIsNone(business.begin_drain("drain"))

        # 预算 1 的批次：一次只处理一个键，k-00 最终到 east 且静态新拓扑可读
        seen = []
        while True:
            step = business.drain_step(1)
            if not step:
                break
            seen.append(step)
        flat = {key: result for step in seen for key, result in step.items()}
        self.assertEqual(flat["k-00"], "copied")
        self.assertEqual(flat["big-value"], "copied")
        self.assertEqual(self.static_remaining().get("k-00"), b"old")
        # 此时对照运行即可确认摘盘
        reopened = self.router()
        self.assertEqual(reopened.finish_drain(), ("east", "west"))

    def test_blocked_target_overwrite_and_incomplete_finish(self):
        business = self.router()
        other = self.router()  # 另一个早已打开的实例
        business.put("k-00", b"old")
        business.put("k-01", b"stay")
        business.begin_drain("drain")
        self.assertEqual(business.drain_step(1), {"k-00": "copied"})

        # 移开新目标 east，业务仍按旧归属 drain 读写
        self.move_away("east")
        self.assertEqual(business.put("k-00", b"new"), "drain")
        self.assertEqual(other.get("k-00"), b"new")  # 其他实例读到最新字节
        self.assertEqual(other.get("k-01"), b"stay")  # west 仍可访问
        self.assertEqual(other.owner("k-00"), "drain")  # 切换前旧归属不变

        # 目标离线：drain_step 报告 blocked，源不可达才抛 ShardUnavailable
        step = business.drain_step(1)
        self.assertEqual(step, {"k-00": "blocked"})

        # 未推进新批次时确认：DrainIncomplete；east 上仍是旧副本
        with self.assertRaises(DrainIncomplete):
            business.finish_drain()
        self.restore("east")
        self.assertEqual(self.static_remaining().get("k-00"), b"old")
        self.assertEqual(business.get("k-00"), b"new")
        # 路由仍在线（未切换）
        self.assertEqual(business.owner("k-00"), "drain")

        # 再移开 east，新建排在更前面的 a-11（空字节）和 k-02
        self.move_away("east")
        self.assertEqual(business.put("a-11", b""), "drain")
        self.assertEqual(business.put("k-02", b"second"), "drain")
        self.assertEqual(business.get("a-11"), b"")

        # 小批次（limit=2）：west 上的键可独立搬到位，east 的键 blocked，可重试
        # 批内顺序由实现决定，按结果分区断言
        batches = []
        for _ in range(4):
            step = business.drain_step(2)
            if not step:
                break
            batches.append(step)
        flat = {key: result for step in batches for key, result in step.items()}
        self.assertEqual(flat["a-11"], "copied")
        self.assertEqual(flat["k-02"], "copied")
        self.assertEqual(flat["k-00"], "blocked")
        self.assertEqual(self.static_remaining().get("a-11"), b"")
        self.assertEqual(self.static_remaining().get("k-02"), b"second")
        # 目标仍离线时继续重试仍是 blocked
        self.assertEqual(business.drain_step(2), {"k-00": "blocked"})
        # 业务归属仍是 drain
        self.assertEqual(business.owner("a-11"), "drain")
        self.assertEqual(business.owner("k-02"), "drain")

        # 源片不可访问 → ShardUnavailable
        self.move_away("drain")
        with self.assertRaises(ShardUnavailable):
            business.drain_step(1)
        self.restore("drain")

        # 重开进程（新实例）继续搬运
        restarted = self.router()
        self.restore("east")
        collected = {}
        for _ in range(10):
            collected.update(restarted.drain_step(1))
        self.assertEqual(collected.get("k-00"), "copied")
        self.assertEqual(self.static_remaining().get("k-00"), b"new")

        # 数据已齐但 east 不可用 → ShardUnavailable，进度保留
        self.move_away("east")
        with self.assertRaises(ShardUnavailable):
            restarted.finish_drain()
        self.restore("east")
        # 直接确认成功
        self.assertEqual(restarted.finish_drain(), ("east", "west"))

        # 切换后立即按新拓扑路由，旧实例同样生效
        self.assertEqual(business.owner("k-00"), "east")
        self.assertEqual(business.owner("a-11"), "west")
        self.assertEqual(business.owner("k-02"), "west")
        self.assertEqual(business.owner("k-01"), "west")

        # 旧盘还在时拿走 east：不回退读旧副本
        self.move_away("east")
        with self.assertRaises(ShardUnavailable):
            business.get("k-00")
        with self.assertRaises(ShardUnavailable):
            business.put("k-00", b"x")
        self.restore("east")

        # 物理移走 drain，已打开实例与重开实例都能读
        self.move_away("drain")
        for router in (business, restarted, self.router()):
            self.assertEqual(router.get("k-00"), b"new")
            self.assertEqual(router.get("a-11"), b"")
            self.assertEqual(router.get("k-02"), b"second")
            self.assertEqual(router.get("k-01"), b"stay")
            self.assertIsNone(router.get("missing-key"))  # 健康片缺键仍是 None
        # 写入返回新归属，且重开实例可见
        self.assertEqual(business.put("k-02", b"third"), "west")
        self.assertEqual(self.router().get("k-02"), b"third")

        # 重复确认返回同一元组，无需访问旧文件
        self.assertEqual(restarted.finish_drain(), ("east", "west"))

    def test_reopen_requires_identical_configuration(self):
        self.router()  # 建立状态
        wrong = {name: self.nodes[name] for name in NAMES}
        wrong["drain"] = self.root / "other.db"
        initialize_node(wrong["drain"], "drain")
        with self.assertRaises(ValueError):
            ShardMap(wrong, state_path=self.state_path)
        renamed = {("old" if name == "drain" else name): path
                   for name, path in self.nodes.items()}
        with self.assertRaises(ValueError):
            ShardMap(renamed, state_path=self.state_path)
        # 顺序无关可以重开
        ok = ShardMap(dict(reversed(tuple(self.nodes.items()))), state_path=self.state_path)
        self.assertEqual(ok.owner("k-01"), "west")

    def test_maintenance_calls_before_begin_are_rejected(self):
        router = self.router()
        with self.assertRaises(ValueError):
            router.drain_step(1)
        with self.assertRaises(ValueError):
            router.finish_drain()

    def test_finish_without_any_step_is_incomplete(self):
        router = self.router()
        router.put("k-00", b"old")
        router.begin_drain("drain")
        with self.assertRaises(DrainIncomplete):
            router.finish_drain()

    def test_rewrite_after_copy_invalidates_old_copy(self):
        router = self.router()
        router.put("k-00", b"old")
        router.begin_drain("drain")
        self.assertEqual(router.drain_step(1), {"k-00": "copied"})
        # 搬过之后又改写
        self.assertEqual(router.put("k-00", b"fresh"), "drain")
        with self.assertRaises(DrainIncomplete):
            router.finish_drain()
        self.assertEqual(router.drain_step(1), {"k-00": "copied"})
        self.assertEqual(self.static_remaining().get("k-00"), b"fresh")
        self.assertEqual(router.drain_step(1), {})  # 有界存在性确认：源片已扫尽
        self.assertEqual(router.finish_drain(), ("east", "west"))

    def test_identity_mismatch_blocks_node(self):
        router = self.router()
        router.put("k-00", b"old")
        router.begin_drain("drain")
        # 让 east 的身份错误：用 west 的文件顶替
        self.nodes["east"].rename(self.root / "east.real")
        shutil.copy(self.nodes["west"], self.nodes["east"])
        self.assertEqual(router.drain_step(1), {"k-00": "blocked"})
        self.nodes["east"].unlink()
        self.root.joinpath("east.real").rename(self.nodes["east"])
        self.assertEqual(router.drain_step(1), {"k-00": "copied"})
        self.assertEqual(router.drain_step(1), {})  # 源片扫尽的有界确认
        self.assertEqual(router.finish_drain(), ("east", "west"))

    def test_blocked_prefix_cannot_starve_later_keys(self):
        router = self.router()
        # 按顺序写入；zz-001 的新目标是 west，其余键新目标混合 east/west
        keys = ["zz-001", "zz-003", "zz-007", "zz-012", "zz-013"]
        for key in keys:
            self.assertEqual(router.put(key, b"v"), "drain")
        router.begin_drain("drain")
        # 源片 rowid 最靠前的键（zz-001）的新目标是 west，单独让 west 离线
        with closing(sqlite3.connect(self.nodes["drain"])) as db:
            first_key = db.execute(
                "SELECT key FROM entries ORDER BY rowid LIMIT 1").fetchone()[0]
        self.assertEqual(first_key, "zz-001")
        blocked_target = self.static_remaining().owner(first_key)
        self.assertEqual(blocked_target, "west")
        self.move_away(blocked_target)
        # 预算恰好等于待搬键数的小批次（每批 1 个）：5 个键都被尝试，无饿死
        flat = {}
        for _ in keys:
            flat.update(router.drain_step(1))
        self.assertEqual(set(flat), set(keys))
        # 目标 west 离线的两个键 blocked，目标 east 的三个键 copied
        for key in keys:
            if self.static_remaining().owner(key) == "west":
                self.assertEqual(flat[key], "blocked")
            else:
                self.assertEqual(flat[key], "copied")
                self.assertEqual(self.static_remaining().get(key), b"v")
        # 此时不能确认（有 blocked 键）
        with self.assertRaises(DrainIncomplete):
            router.finish_drain()
        self.restore(blocked_target)
        pending = {}
        for _ in range(4):
            pending.update(router.drain_step(1))
        self.assertEqual(set(pending), {"zz-001", "zz-012"})
        self.assertTrue(all(v == "copied" for v in pending.values()))
        self.assertEqual(router.drain_step(1), {})
        self.assertEqual(router.finish_drain(), ("east", "west"))

    def test_empty_drain_completes(self):
        router = self.router()
        router.begin_drain("drain")
        self.assertEqual(router.drain_step(4), {})
        self.assertEqual(router.finish_drain(), ("east", "west"))

    def test_static_mode_remains_unchanged(self):
        router = ShardMap(self.nodes)
        self.assertFalse(hasattr(router, "_state_path"))
        owner = router.put("sample", b"v")
        self.assertEqual(router.get("sample"), b"v")
        with self.assertRaises(ValueError):
            router.begin_drain("drain")
        self.move_away(owner)
        with self.assertRaises(ShardUnavailable):
            router.get("sample")

    def test_switched_batch_is_empty(self):
        router = self.router()
        router.begin_drain("drain")
        router.drain_step(1)
        router.finish_drain()
        self.assertEqual(router.drain_step(1), {})

    def test_only_one_planned_drain_is_supported(self):
        router = self.router()
        router.begin_drain("drain")
        router.drain_step(1)
        router.finish_drain()
        # 切换后不能再对任何节点发起摘盘，重开实例也一样
        for node in ("east", "west"):
            with self.assertRaises(ValueError):
                router.begin_drain(node)
            with self.assertRaises(ValueError):
                self.router().begin_drain(node)
        # 重复确认仍是幂等的
        self.assertEqual(router.finish_drain(), ("east", "west"))


if __name__ == "__main__":
    unittest.main()
