"""条带保护验收：单分片故障恢复、降级发布、双成员故障与安全撤销。"""

import hashlib
import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

import shard_map
from shard_map import (
    BatchConflict,
    ShardMap,
    ShardUnavailable,
    StripeUnrecoverable,
    initialize_node,
)

NAMES = ("east", "west", "north", "south")
STRIPE = "cfg-stripe"
WIDTH = 4096
BUDGET = 2 * WIDTH + 2048

E0 = b"\x11" * WIDTH
W0 = b"\x22" * WIDTH
N0 = b"\x33" * WIDTH
W1 = b"\x44" * WIDTH
W2 = b"\x55" * WIDTH
E_BAD = b"\xee" * WIDTH
U0 = b"u-0000"
U1 = b"u-1111"


def digest(value):
    return hashlib.sha256(value).hexdigest()[:12]


def build_group(root):
    nodes = {name: root / f"{name}.db" for name in NAMES}
    for name, path in nodes.items():
        initialize_node(path, name)
    return nodes


def key_on(router, node, prefix):
    index = 0
    while True:
        key = f"{prefix}-{index}"
        if router.owner(key) == node:
            return key
        index += 1


def stripe_payload(state_path):
    """所有 stripe_ 表列值的 length(CAST(value AS BLOB)) 之和（NULL 计 0）。"""
    total = 0
    with closing(sqlite3.connect(state_path)) as db:
        tables = [row[0] for row in db.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' "
            "AND name LIKE 'stripe_%'")]
        for table in tables:
            columns = [row[1] for row in db.execute(f"PRAGMA table_info({table})")]
            expr = " + ".join(
                f"COALESCE(LENGTH(CAST({column} AS BLOB)), 0)"
                for column in columns)
            total += db.execute(
                f"SELECT COALESCE(SUM({expr}), 0) FROM {table}").fetchone()[0]
    return total


def add_commit_trap(state_path):
    """让状态库拒绝写入新的提交记录。"""
    with closing(sqlite3.connect(state_path)) as db:
        db.execute("CREATE TRIGGER reject_commits BEFORE INSERT ON commits "
                   "BEGIN SELECT RAISE(ABORT, 'injected commit refusal'); END")
        db.commit()


def remove_commit_trap(state_path):
    with closing(sqlite3.connect(state_path)) as db:
        db.execute("DROP TRIGGER IF EXISTS reject_commits")
        db.commit()


def shard_value(path, key):
    with closing(sqlite3.connect(path)) as db:
        row = db.execute("SELECT value FROM entries WHERE key = ?", (key,)).fetchone()
    return None if row is None else row[0]


class StripeCase(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def router(self, nodes, state_path):
        return ShardMap(nodes, state_path=state_path)

    def move_away(self, nodes, name):
        nodes[name].rename(nodes[name].with_suffix(".offline"))

    def restore(self, nodes, name):
        nodes[name].with_suffix(".offline").rename(nodes[name])

    def prime_group(self, root):
        """建一组四节点盘组并登记条带：返回 (nodes, state_path, keys, token, base)。"""
        root.mkdir(parents=True, exist_ok=True)
        nodes = build_group(root)
        state_path = root / "state.db"
        router = self.router(nodes, state_path)
        keys = {
            "e": key_on(router, "east", "cfg-e"),
            "w": key_on(router, "west", "cfg-w"),
            "n": key_on(router, "north", "cfg-n"),
            "u": key_on(router, "north", "plain-u"),
        }
        router.put(keys["e"], E0)       # rev 0
        router.put(keys["w"], W0)       # rev 1
        router.put(keys["n"], N0)       # rev 2
        router.put(keys["u"], U0)       # rev 3（不受保护）
        self.assertIsNone(
            router.protect_stripe(STRIPE, [keys["e"], keys["w"], keys["n"]], WIDTH))
        token, base = router.begin_mirror(1)
        self.assertEqual(base, 3)
        return nodes, state_path, keys, token, base


class StripeAcceptanceTest(StripeCase):
    """本地验收 1+2+3：健康/故障对照、状态库拒绝提交、换片离线与双成员故障。"""

    def test_healthy_and_degraded_publish_contrast(self):
        healthy_nodes, healthy_state, keys, token_h, _ = \
            self.prime_group(self.root / "healthy")
        failed_nodes, failed_state, keys_f, _, _ = \
            self.prime_group(self.root / "failed")
        self.assertEqual(keys, keys_f)  # 相同拓扑键名路由一致
        healthy = self.router(healthy_nodes, healthy_state)
        failed = self.router(failed_nodes, failed_state)

        # 故障组移走 east；两组用同一预期（east 成员原值）只改写 west 成员
        self.move_away(failed_nodes, "east")
        expected = {keys["e"]: E0}
        updates = {keys["w"]: W1}
        rev_healthy = healthy.put_batch(expected, updates)
        rev_failed = failed.put_batch(expected, updates)
        self.assertEqual(rev_healthy, 4)
        self.assertEqual(rev_failed, 4)
        print(f"\n[对照] 健康组提交号={rev_healthy}（来源:原片 east），"
              f"故障组提交号={rev_failed}（预期来源:west+north 恢复）")
        self.assertEqual(stripe_payload(failed_state), stripe_payload(healthy_state))
        self.assertLessEqual(stripe_payload(failed_state), BUDGET)

        # 故障组在 east 仍离线时重开，读回 east 的原值
        reopened = self.router(failed_nodes, failed_state)
        self.assertEqual(reopened.get(keys["e"]), E0)
        print(f"[恢复读] east 离线，get(east 成员) 摘要={digest(E0)} 来源:恢复")

        # 预期改为 None：逻辑值仍在 -> BatchConflict，不产生提交
        with self.assertRaises(BatchConflict):
            reopened.put_batch({keys["e"]: None}, {keys["w"]: W2})
        # 实际更新离线的 east 成员 -> ShardUnavailable，不产生提交
        with self.assertRaises(ShardUnavailable):
            reopened.put_batch({}, {keys["e"]: W2})
        # 错误字节预期（可恢复但值不符）-> BatchConflict
        with self.assertRaises(BatchConflict):
            reopened.put_batch({keys["e"]: W1}, {keys["w"]: W2})
        # 三次拒绝都不消耗提交号：下一次成功提交仍是 rev 5
        self.assertEqual(reopened.put_batch({keys["w"]: W1}, {keys["w"]: W1}), 5)
        print("[拒绝] None 预期/改写离线成员/错误字节 -> "
              "BatchConflict, ShardUnavailable, BatchConflict；提交号未消耗")

        # 健康组镜像名额可正常释放
        healthy.close_mirror(token_h)

    def test_state_refusal_rollback_and_member_failover(self):
        nodes, state_path, keys, token, base = self.prime_group(self.root / "g")
        router = self.router(nodes, state_path)
        self.move_away(nodes, "east")
        rev = router.put_batch({keys["e"]: E0}, {keys["w"]: W1})
        self.assertEqual(rev, 4)

        # 状态库拒绝写入新的提交记录：一批改写 west 成员 + north 非保护键
        add_commit_trap(state_path)
        try:
            with self.assertRaises(ShardUnavailable) as caught:
                router.put_batch({keys["e"]: E0}, {keys["w"]: W2, keys["u"]: U1})
            print(f"\n[状态库拒绝] {type(caught.exception).__name__}: "
                  f"{caught.exception}")
        finally:
            remove_commit_trap(state_path)
        # west 与 north 的原分片值未被替换
        self.assertEqual(shard_value(nodes["west"], keys["w"]), W1)
        self.assertEqual(shard_value(nodes["north"], keys["u"]), U0)
        print(f"[回滚核对] west 成员摘要={digest(W1)}（未被替换），"
              f"north 非保护键={U0!r}")
        # 重开后仍能恢复 east 的原值
        self.assertEqual(self.router(nodes, state_path).get(keys["e"]), E0)
        # 失败调用不消耗镜像预算：封存后只有第一次成功改写作为一个完整增量
        seal = router.seal_mirror(token)
        self.assertEqual(seal, 4)
        self.assertEqual(router.changes_page(token, base, 64), [(4, {keys["w"]: W1})])
        print(f"[镜像封存] seal={seal}，增量=[(4, {{west 成员: 摘要 {digest(W1)}}})]")
        router.close_mirror(token)

        between = stripe_payload(state_path)
        self.assertLessEqual(between, BUDGET)
        # 把原 east 文件移回来，立刻改为让 west 离线，中间不跑任何维护
        self.restore(nodes, "east")
        self.move_away(nodes, "west")
        self.assertEqual(self.router(nodes, state_path).get(keys["w"]), W1)
        print(f"[换片离线] east 恢复、west 离线，get(west 成员) 摘要={digest(W1)} "
              f"来源:恢复；占用={between}B ≤ 预算 {BUDGET}B")
        self.restore(nodes, "west")
        after = stripe_payload(state_path)
        self.assertLessEqual(after, BUDGET)
        self.assertEqual(after, between)
        print(f"[恢复后] 占用={after}B ≤ 预算 {BUDGET}B")

    def test_corruption_double_failure_and_safe_drop(self):
        nodes, state_path, keys, token, base = self.prime_group(self.root / "g")
        router = self.router(nodes, state_path)
        self.move_away(nodes, "east")
        router.put_batch({keys["e"]: E0}, {keys["w"]: W1})
        self.restore(nodes, "east")
        router.close_mirror(token)

        # 用 SQLite 把 east 成员替换成同长度错误值：受管读取仍返回原值
        with closing(sqlite3.connect(nodes["east"])) as db:
            db.execute("UPDATE entries SET value = ? WHERE key = ?",
                       (E_BAD, keys["e"]))
            db.commit()
        self.assertEqual(shard_value(nodes["east"], keys["e"]), E_BAD)
        self.assertEqual(self.router(nodes, state_path).get(keys["e"]), E0)
        print(f"\n[盘上损坏] east 成员被改写为同长度错误值，"
              f"受管读取摘要={digest(E0)} 来源:恢复")
        # 下一份镜像基线也返回 east 成员原值
        token2, _ = router.begin_mirror(1)
        baseline = dict(router.snapshot_page(token2, None, 64))
        self.assertEqual(baseline[keys["e"]], E0)
        self.assertEqual(baseline[keys["w"]], W1)
        router.close_mirror(token2)
        print(f"[镜像基线] east 成员基线摘要={digest(baseline[keys['e']])} 来源:恢复")

        # 再删除 north 成员：双成员故障
        with closing(sqlite3.connect(nodes["north"])) as db:
            db.execute("DELETE FROM entries WHERE key = ?", (keys["n"],))
            db.commit()
        with self.assertRaises(StripeUnrecoverable):
            self.router(nodes, state_path).get(keys["e"])
        with self.assertRaises(StripeUnrecoverable):
            router.put(keys["w"], W2)
        with self.assertRaises(StripeUnrecoverable):
            router.begin_mirror(1)
        # 健康的 west 成员仍读得到先前成功发布的值
        self.assertEqual(router.get(keys["w"]), W1)
        # 此时撤销保护须被拒绝
        with self.assertRaises(ShardUnavailable):
            router.drop_stripe(STRIPE)
        print("[双成员故障] 读 east/写 west/开镜像 -> StripeUnrecoverable；"
              f"get(west) 摘要={digest(W1)}；撤销保护 -> ShardUnavailable")
        # 镜像名额未被不可恢复的打开尝试占用留痕：还原前仍不可开
        with self.assertRaises(StripeUnrecoverable):
            router.begin_mirror(1)

        # 还原正确原值后可打开镜像、撤销保护并再次允许计划内摘盘
        with closing(sqlite3.connect(nodes["east"])) as db:
            db.execute("UPDATE entries SET value = ? WHERE key = ?",
                       (E0, keys["e"]))
            db.commit()
        with closing(sqlite3.connect(nodes["north"])) as db:
            db.execute("INSERT INTO entries VALUES (?, ?)", (keys["n"], N0))
            db.commit()
        token3, _ = self.router(nodes, state_path).begin_mirror(1)
        baseline3 = dict(router.snapshot_page(token3, None, 64))
        self.assertEqual(baseline3[keys["e"]], E0)
        self.assertEqual(baseline3[keys["n"]], N0)
        router.close_mirror(token3)
        self.assertIsNone(router.drop_stripe(STRIPE))
        self.assertEqual(stripe_payload(state_path), 0)
        print(f"[安全撤销] 还原后镜像可开、drop_stripe 成功，占用={stripe_payload(state_path)}B")

        # 条带都撤销后可照常摘盘
        router.begin_drain("south")
        while router.drain_step(64):
            pass
        remaining = router.finish_drain()
        self.assertEqual(remaining, ("east", "north", "west"))
        self.move_away(nodes, "south")
        # 在摘盘完成后的活动拓扑上重新登记（原三键归属不变）
        reopened = self.router(nodes, state_path)
        self.assertIsNone(reopened.protect_stripe(
            STRIPE, [keys["n"], keys["e"], keys["w"]], WIDTH))
        rev = reopened.put_batch({keys["e"]: E0}, {keys["w"]: W2})
        self.assertEqual(reopened.get(keys["w"]), W2)
        print(f"[摘盘后重登记] 活动拓扑 {remaining}，改写提交号={rev}")
        self.assertIsNone(reopened.drop_stripe(STRIPE))


class StripeRegistrationTest(StripeCase):
    """登记/撤销的参数校验、幂等重试、上限与摘盘互斥。"""

    def setUp(self):
        super().setUp()
        self.nodes = build_group(self.root)
        self.state_path = self.root / "state.db"
        self.router = ShardMap(self.nodes, state_path=self.state_path)
        self.ek = key_on(self.router, "east", "cfg-e")
        self.wk = key_on(self.router, "west", "cfg-w")
        self.nk = key_on(self.router, "north", "cfg-n")
        for key, value in ((self.ek, E0), (self.wk, W0), (self.nk, N0)):
            self.router.put(key, value)

    def test_parameter_validation(self):
        good = [self.ek, self.wk, self.nk]
        for bad_id in ("", "x" * 65, 5, None, b"s"):
            with self.assertRaises(ValueError):
                self.router.protect_stripe(bad_id, good, WIDTH)
        for bad_keys in ("abc", {self.ek, self.wk, self.nk},
                         [self.ek, self.wk], [self.ek, self.wk, self.nk, "x"],
                         [self.ek, self.ek, self.nk], [self.ek, self.wk, 5],
                         [self.ek, self.wk, ""], (self.ek, self.wk, "k" * 257)):
            with self.assertRaises(ValueError):
                self.router.protect_stripe("s", bad_keys, WIDTH)
        for bad_width in (0, 65537, True, 1.0, "4096", None):
            with self.assertRaises(ValueError):
                self.router.protect_stripe("s", good, bad_width)
        # 成员不在三个不同的活动节点
        other_east = key_on(self.router, "east", "cfg-e2")
        self.router.put(other_east, E0)
        with self.assertRaises(ValueError):
            self.router.protect_stripe("s", [self.ek, other_east, self.nk], WIDTH)
        # 健康分片缺成员键
        with self.assertRaises(ValueError):
            self.router.protect_stripe("s", [self.ek, self.wk, "missing"], WIDTH)
        # 原值超过 width
        big = key_on(self.router, "south", "big")
        self.router.put(big, b"x" * (WIDTH + 1))
        with self.assertRaises(ValueError):
            self.router.protect_stripe("s", [self.ek, self.wk, big], WIDTH)
        # 静态实例
        static = ShardMap(self.nodes)
        with self.assertRaises(ValueError):
            static.protect_stripe("s", good, WIDTH)
        with self.assertRaises(ValueError):
            static.drop_stripe("s")
        # drop 的非法 ID
        for bad_id in ("", "x" * 65, 5, None):
            with self.assertRaises(ValueError):
                self.router.drop_stripe(bad_id)

    def test_retry_overlap_limit_and_offline_registration(self):
        keys = [self.ek, self.wk, self.nk]
        other = key_on(self.router, "south", "cfg-s")
        ek2 = key_on(self.router, "east", "cfg-e2")
        wk2 = key_on(self.router, "west", "cfg-w2")
        self.router.put(other, b"s")
        self.router.put(ek2, E0)
        self.router.put(wk2, W0)
        self.assertIsNone(self.router.protect_stripe("s", keys, WIDTH))
        # 同 ID 同定义重试：顺序无关、无副作用，且不再访问分片
        self.move_away(self.nodes, "east")
        self.assertIsNone(self.router.protect_stripe("s", [self.nk, self.ek, self.wk], WIDTH))
        # 同 ID 不同定义
        with self.assertRaises(ValueError):
            self.router.protect_stripe("s", keys, WIDTH // 2)
        with self.assertRaises(ValueError):
            self.router.protect_stripe("s", [self.ek, self.wk, other], WIDTH)
        # 成员重叠（不同 ID 复用已登记键）
        with self.assertRaises(ValueError):
            self.router.protect_stripe("s2", [self.ek, self.wk, other], WIDTH)
        # 登记时分片读不了 -> ShardUnavailable，且不留任何成员关系
        with self.assertRaises(ShardUnavailable):
            self.router.protect_stripe("s3", [ek2, wk2, other], WIDTH)
        with closing(sqlite3.connect(self.state_path)) as db:
            ids = [row[0] for row in db.execute("SELECT stripe_id FROM stripe_meta")]
        self.assertEqual(ids, ["s"])  # 失败未留下任何成员关系或占位
        self.restore(self.nodes, "east")
        # 分片恢复后同一登记成功
        self.assertIsNone(self.router.protect_stripe("s3", [ek2, wk2, other], WIDTH))
        self.assertLessEqual(stripe_payload(self.state_path), 2 * BUDGET)

    def test_stripe_count_limit(self):
        original = shard_map.MAX_STRIPES
        shard_map.MAX_STRIPES = 1
        try:
            self.router.protect_stripe("s1", [self.ek, self.wk, self.nk], WIDTH)
            extra = key_on(self.router, "south", "cfg-s")
            self.router.put(extra, b"s")
            with self.assertRaises(ValueError):
                self.router.protect_stripe("s2", [self.ek, self.wk, extra], WIDTH)
            # 已达上限时同定义重试仍是幂等成功
            self.assertIsNone(
                self.router.protect_stripe("s1", [self.ek, self.wk, self.nk], WIDTH))
        finally:
            shard_map.MAX_STRIPES = original

    def test_drain_exclusion(self):
        self.router.protect_stripe("s", [self.ek, self.wk, self.nk], WIDTH)
        # 存在保护条带时不能开始摘盘
        with self.assertRaises(ValueError):
            self.router.begin_drain("south")
        self.router.drop_stripe("s")
        # 撤销后可以摘盘；摘盘进行中不能登记
        self.router.begin_drain("south")
        with self.assertRaises(ValueError):
            self.router.protect_stripe("s", [self.ek, self.wk, self.nk], WIDTH)
        while self.router.drain_step(64):
            pass
        self.assertEqual(self.router.finish_drain(), ("east", "north", "west"))

    def test_drop_unknown_and_unverifiable(self):
        self.assertIsNone(self.router.drop_stripe("never-registered"))
        self.router.protect_stripe("s", [self.ek, self.wk, self.nk], WIDTH)
        self.move_away(self.nodes, "west")
        with self.assertRaises(ShardUnavailable):
            self.router.drop_stripe("s")
        # 保护保留：仍占用、仍拒绝摘盘
        self.assertGreater(stripe_payload(self.state_path), 0)
        with self.assertRaises(ValueError):
            self.router.begin_drain("south")
        self.restore(self.nodes, "west")
        self.assertIsNone(self.router.drop_stripe("s"))
        self.assertEqual(stripe_payload(self.state_path), 0)


class StripeReadWriteTest(StripeCase):
    """受保护键的读写路径：宽度上限、空值、同批多成员、双坏成员。"""

    def setUp(self):
        super().setUp()
        self.nodes = build_group(self.root)
        self.state_path = self.root / "state.db"
        self.router = ShardMap(self.nodes, state_path=self.state_path)
        self.ek = key_on(self.router, "east", "cfg-e")
        self.wk = key_on(self.router, "west", "cfg-w")
        self.nk = key_on(self.router, "north", "cfg-n")
        for key, value in ((self.ek, E0), (self.wk, W0), (self.nk, N0)):
            self.router.put(key, value)
        self.router.protect_stripe("s", [self.ek, self.wk, self.nk], WIDTH)

    def test_width_limit_and_empty_value(self):
        with self.assertRaises(ValueError):
            self.router.put(self.wk, b"x" * (WIDTH + 1))
        with self.assertRaises(ValueError):
            self.router.put_batch({}, {self.nk: b"y" * (WIDTH + 1)})
        # 空字节是合法成员值，且恢复路径同样成立
        self.router.put(self.wk, b"")
        self.assertEqual(self.router.get(self.wk), b"")
        self.move_away(self.nodes, "west")
        self.assertEqual(self.router.get(self.wk), b"")
        self.restore(self.nodes, "west")
        # 恰好等于 width 的值合法
        self.router.put(self.wk, W1)
        self.assertEqual(self.router.get(self.wk), W1)

    def test_batch_updates_two_members_and_failover(self):
        rev = self.router.put_batch(
            {self.ek: E0, self.wk: W0}, {self.wk: W1, self.nk: W2})
        self.assertEqual(rev, 3)
        self.assertEqual(self.router.get(self.nk), W2)
        # 任一片离线都能恢复出最新提交
        self.move_away(self.nodes, "north")
        self.assertEqual(self.router.get(self.nk), W2)
        self.restore(self.nodes, "north")
        self.move_away(self.nodes, "west")
        self.assertEqual(self.router.get(self.wk), W1)
        self.restore(self.nodes, "west")

    def test_two_broken_members_block_writes_but_not_healthy_reads(self):
        # 一个可恢复的坏成员允许条件发布
        with closing(sqlite3.connect(self.nodes["east"])) as db:
            db.execute("UPDATE entries SET value = ? WHERE key = ?", (E_BAD, self.ek))
            db.commit()
        rev = self.router.put_batch({self.ek: E0}, {self.wk: W1})
        self.assertEqual(rev, 3)
        # 再坏一个成员：写入被写入条带抛 StripeUnrecoverable（不得掩盖第二个坏成员）
        with closing(sqlite3.connect(self.nodes["north"])) as db:
            db.execute("DELETE FROM entries WHERE key = ?", (self.nk,))
            db.commit()
        with self.assertRaises(StripeUnrecoverable):
            self.router.put_batch({self.wk: W1}, {self.wk: W2})
        with self.assertRaises(StripeUnrecoverable):
            self.router.put(self.wk, W2)
        # 健康成员仍可读；不可恢复的预期键也抛 StripeUnrecoverable
        self.assertEqual(self.router.get(self.wk), W1)
        with self.assertRaises(StripeUnrecoverable):
            self.router.put_batch({self.ek: E0}, {self.wk: W2})
        # 未保护键不受影响
        plain = key_on(self.router, "south", "plain")
        self.router.put(plain, b"p")
        self.assertEqual(self.router.get(plain), b"p")

    def test_unprotected_semantics_unchanged_with_stripes(self):
        plain = key_on(self.router, "south", "plain")
        self.assertIsNone(self.router.get("absent-key"))
        self.router.put(plain, b"p")
        self.assertEqual(self.router.get(plain), b"p")
        self.move_away(self.nodes, "south")
        with self.assertRaises(ShardUnavailable):
            self.router.get(plain)
        with self.assertRaises(ShardUnavailable):
            self.router.put(plain, b"q")
        self.restore(self.nodes, "south")
        # 静态读写不启用保护：静态实例按原语义直接读原片
        static = ShardMap(self.nodes)
        self.assertEqual(static.get(self.ek), E0)
        self.move_away(self.nodes, "east")
        with self.assertRaises(ShardUnavailable):
            static.get(self.ek)
        # 同一时刻受管读取仍可恢复
        self.assertEqual(self.router.get(self.ek), E0)
        self.restore(self.nodes, "east")

    def test_expected_only_stripe_not_written(self):
        # 条带不被写入时：受保护预期键按逻辑值比较，其他成员的故障不阻碍
        plain = key_on(self.router, "south", "plain")
        self.move_away(self.nodes, "east")
        # east 离线：预期 e 的原值可恢复，批次只写无关的非保护键
        rev = self.router.put_batch({self.ek: E0}, {plain: b"p1"})
        self.assertEqual(rev, 3)
        # 同一预期改为 None：逻辑值仍在 -> BatchConflict
        with self.assertRaises(BatchConflict):
            self.router.put_batch({self.ek: None}, {plain: b"p2"})
        # 再移走 west：e 不可恢复 -> StripeUnrecoverable（优先于冲突）
        self.move_away(self.nodes, "west")
        with self.assertRaises(StripeUnrecoverable):
            self.router.put_batch({self.ek: E0}, {plain: b"p3"})
        with self.assertRaises(StripeUnrecoverable):
            self.router.put_batch({self.ek: None}, {plain: b"p3"})
        # 但 e 健康的镜像对照：north 成员自身健康时不受两个坏成员影响
        self.assertEqual(self.router.get(self.nk), N0)
        self.restore(self.nodes, "east")
        self.restore(self.nodes, "west")
        self.assertEqual(self.router.get(plain), b"p1")

    def test_mixed_length_members_and_recovery(self):
        # 成员长度可以不同且可改写到不超过 width 的任意长度
        router = self.router
        router.put(self.wk, b"w-short")
        router.put(self.nk, b"n" * 1000)
        self.assertEqual(router.get(self.wk), b"w-short")
        self.assertEqual(router.get(self.nk), b"n" * 1000)
        # 离线恢复出短值与长值都逐字节一致
        self.move_away(self.nodes, "west")
        self.assertEqual(router.get(self.wk), b"w-short")
        self.restore(self.nodes, "west")
        self.move_away(self.nodes, "north")
        self.assertEqual(router.get(self.nk), b"n" * 1000)
        self.restore(self.nodes, "north")
        # 改写回 4096 字节后另一条带成员离线仍恢复新值
        router.put_batch({self.wk: b"w-short"}, {self.wk: W1})
        self.move_away(self.nodes, "west")
        self.assertEqual(router.get(self.wk), W1)
        self.restore(self.nodes, "west")

    def test_worst_case_payload_fits_budget(self):
        # 64 字节条带 ID、256 字节键、width=65536 的最坏情况
        router = self.router
        big = b"\xab" * 65536
        keys = []
        for node in ("east", "west", "north"):
            index = 0
            while True:
                key = "k" * 250 + f"{index:06d}"  # 恰好 256 个 UTF-8 字节
                if router.owner(key) == node:
                    keys.append(key)
                    break
                index += 1
        for key in keys:
            router.put(key, big)
        stripe_id = "s" * 64
        router.protect_stripe(stripe_id, keys, 65536)
        payload = stripe_payload(self.state_path)
        self.assertLessEqual(payload, 2 * 65536 + 2048)
        self.move_away(self.nodes, "east")
        self.assertEqual(router.get(keys[0]), big)
        self.restore(self.nodes, "east")

    def test_object_pool_coexists_with_stripes(self):
        self.router.enable_objects(1000)
        oid = self.router.put_object(b"payload")
        self.router.set_root("release", oid)
        self.assertEqual(self.router.get_object(oid), (b"payload", ()))
        self.assertEqual(self.router.object_stats(),
                         {"used_bytes": 7, "capacity_bytes": 1000, "objects": 1})
        # 条带读写与对象池互不影响
        self.router.put_batch({self.ek: E0}, {self.wk: W1})
        self.assertEqual(self.router.get(self.wk), W1)
        self.assertEqual(self.router.get_object(oid), (b"payload", ()))
        # 对象池未空且条带存在时都不能摘盘；先清池再撤销条带后放行
        with self.assertRaises(ValueError):
            self.router.begin_drain("south")
        self.router.set_root("release", None)
        self.assertFalse(self.router.reclaim_objects(8)["pending"])
        with self.assertRaises(ValueError):
            self.router.begin_drain("south")  # 条带仍在
        self.router.drop_stripe("s")
        self.router.begin_drain("south")
        while self.router.drain_step(64):
            pass
        self.assertEqual(self.router.finish_drain(), ("east", "north", "west"))


if __name__ == "__main__":
    unittest.main()
