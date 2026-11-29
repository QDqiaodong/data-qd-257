"""条带保护端到端验收脚本（临时库可运行）。

直接运行：python3 stripe_demo.py

覆盖：
  1. 登记条带与健康/故障对照的降级发布（east 离线，用恢复出的原值作预期）；
  2. 状态库拒绝提交记录后的回滚核对、镜像封存增量、换片离线恢复；
  3. 盘上字节损坏与双成员故障（StripeUnrecoverable）、安全撤销与摘盘放行。
"""

import hashlib
import sqlite3
import sys
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))

from shard_map import (  # noqa: E402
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
U0 = b"u-0000"
U1 = b"u-1111"


def digest(value):
    return hashlib.sha256(value).hexdigest()[:12]


def key_on(router, node, prefix):
    index = 0
    while True:
        key = f"{prefix}-{index}"
        if router.owner(key) == node:
            return key
        index += 1


def stripe_payload(state_path):
    total = 0
    with closing(sqlite3.connect(state_path)) as db:
        tables = [row[0] for row in db.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' "
            "AND name LIKE 'stripe_%'")]
        for table in tables:
            columns = [row[1] for row in db.execute(f"PRAGMA table_info({table})")]
            expr = " + ".join(
                f"COALESCE(LENGTH(CAST({column} AS BLOB)), 0)" for column in columns)
            total += db.execute(
                f"SELECT COALESCE(SUM({expr}), 0) FROM {table}").fetchone()[0]
    return total


def shard_value(path, key):
    with closing(sqlite3.connect(path)) as db:
        row = db.execute("SELECT value FROM entries WHERE key = ?", (key,)).fetchone()
    return None if row is None else row[0]


def section(title):
    print(f"\n== {title} ==")


def main():
    with TemporaryDirectory() as directory:
        root = Path(directory)

        # 健康组与故障组使用相同初态
        groups = {}
        for label in ("healthy", "failed"):
            group_root = root / label
            group_root.mkdir()
            nodes = {name: group_root / f"{name}.db" for name in NAMES}
            for name, path in nodes.items():
                initialize_node(path, name)
            state_path = group_root / "state.db"
            router = ShardMap(nodes, state_path=state_path)
            keys = {
                "e": key_on(router, "east", "cfg-e"),
                "w": key_on(router, "west", "cfg-w"),
                "n": key_on(router, "north", "cfg-n"),
                "u": key_on(router, "north", "plain-u"),
            }
            router.put(keys["e"], E0)
            router.put(keys["w"], W0)
            router.put(keys["n"], N0)
            router.put(keys["u"], U0)
            router.protect_stripe(STRIPE, [keys["e"], keys["w"], keys["n"]], WIDTH)
            token, base = router.begin_mirror(1)
            groups[label] = (nodes, state_path, router, keys, token, base)

        nodes, state_path, router, keys, token, base = groups["failed"]
        h_nodes, h_state, h_router, h_keys, h_token, _ = groups["healthy"]

        section("初态：三成员各 4096 字节登记条带，north 另有非保护键，镜像预算 1")
        print(f"成员归属: east={keys['e']!r} west={keys['w']!r} north={keys['n']!r}；"
              f"非保护键 {keys['u']!r} -> north")
        print(f"初值摘要: E0={digest(E0)} W0={digest(W0)} N0={digest(N0)}")
        payload = stripe_payload(state_path)
        print(f"保护记录占用: {payload}B ≤ 预算 {BUDGET}B（2*width+2048）")
        assert payload <= BUDGET

        section("健康/故障对照：移走 east，用 east 成员原值作预期只改写 west 成员")
        nodes["east"].rename(nodes["east"].with_suffix(".offline"))
        rev_h = h_router.put_batch({h_keys["e"]: E0}, {h_keys["w"]: W1})
        rev_f = router.put_batch({keys["e"]: E0}, {keys["w"]: W1})
        print(f"健康组提交号={rev_h}（预期来源:原片 east）；"
              f"故障组提交号={rev_f}（预期来源:west+north 恢复）")
        assert rev_h == rev_f == 4

        section("故障组在 east 仍离线时重开，读回 east 原值；三类拒绝均不产生提交")
        reopened = ShardMap(nodes, state_path=state_path)
        got = reopened.get(keys["e"])
        print(f"get(east 成员) 摘要={digest(got)} 来源:恢复（原片离线）")
        assert got == E0
        for action, label in (
            (lambda: reopened.put_batch({keys["e"]: None}, {keys["w"]: W2}),
             "预期改为 None"),
            (lambda: reopened.put_batch({}, {keys["e"]: W2}),
             "实际更新离线的 east 成员"),
        ):
            try:
                action()
            except (BatchConflict, ShardUnavailable) as error:
                print(f"  {label} -> {type(error).__name__}")
            else:
                raise AssertionError(label)
        with closing(sqlite3.connect(state_path)) as db:
            next_revision = db.execute(
                "SELECT next_revision FROM meta WHERE slot = 1").fetchone()[0]
        print(f"  两次拒绝未消耗提交号：next_revision 仍为 {next_revision}")
        assert next_revision == 5

        section("状态库拒绝写入新的提交记录：一批改写 west 成员与 north 非保护键")
        with closing(sqlite3.connect(state_path)) as db:
            db.execute("CREATE TRIGGER reject_commits BEFORE INSERT ON commits "
                       "BEGIN SELECT RAISE(ABORT, 'injected commit refusal'); END")
            db.commit()
        try:
            router.put_batch({keys["e"]: E0}, {keys["w"]: W2, keys["u"]: U1})
        except ShardUnavailable as error:
            print(f"  拒绝结果: {type(error).__name__}（{error}）")
        finally:
            with closing(sqlite3.connect(state_path)) as db:
                db.execute("DROP TRIGGER IF EXISTS reject_commits")
                db.commit()
        west_now = shard_value(nodes["west"], keys["w"])
        north_now = shard_value(nodes["north"], keys["u"])
        print(f"  回滚核对: west 成员摘要={digest(west_now)}（未被替换），"
              f"north 非保护键={north_now!r}")
        assert west_now == W1 and north_now == U0
        assert ShardMap(nodes, state_path=state_path).get(keys["e"]) == E0
        print(f"  重开后 get(east 成员) 摘要={digest(E0)} 来源:恢复")

        seal = router.seal_mirror(token)
        changes = router.changes_page(token, base, 64)
        print(f"  镜像封存: seal={seal}，增量只有第一次成功改写 "
              f"[(4, {{west 成员: 摘要 {digest(W1)}}})]")
        assert seal == 4 and changes == [(4, {keys["w"]: W1})]
        router.close_mirror(token)
        h_router.close_mirror(h_token)

        section("把原 east 文件移回来，立刻改为让 west 离线（中间不跑任何维护）")
        nodes["east"].with_suffix(".offline").rename(nodes["east"])
        nodes["west"].rename(nodes["west"].with_suffix(".offline"))
        got = ShardMap(nodes, state_path=state_path).get(keys["w"])
        print(f"  get(west 成员) 摘要={digest(got)} 来源:恢复（east+north 异或）")
        assert got == W1
        payload = stripe_payload(state_path)
        print(f"  两次故障之间保护记录占用: {payload}B ≤ {BUDGET}B")
        assert payload <= BUDGET
        nodes["west"].with_suffix(".offline").rename(nodes["west"])
        payload = stripe_payload(state_path)
        print(f"  恢复后保护记录占用: {payload}B ≤ {BUDGET}B")
        assert payload <= BUDGET

        section("盘上字节损坏：east 成员被替换成同长度错误值")
        with closing(sqlite3.connect(nodes["east"])) as db:
            db.execute("UPDATE entries SET value = ? WHERE key = ?",
                       (b"\xee" * WIDTH, keys["e"]))
            db.commit()
        got = router.get(keys["e"])
        print(f"  受管读取 east 成员摘要={digest(got)} 来源:恢复（west+north 异或）")
        assert got == E0
        token2, _ = router.begin_mirror(1)
        baseline = dict(router.snapshot_page(token2, None, 64))
        print(f"  新镜像基线 east 成员摘要={digest(baseline[keys['e']])} 来源:恢复")
        assert baseline[keys["e"]] == E0
        router.close_mirror(token2)

        section("双成员故障：再删除 north 成员")
        with closing(sqlite3.connect(nodes["north"])) as db:
            db.execute("DELETE FROM entries WHERE key = ?", (keys["n"],))
            db.commit()
        for action, label in (
            (lambda: router.get(keys["e"]), "读取损坏的 east 成员"),
            (lambda: router.put(keys["w"], W2), "对健康的 west 成员发起写入"),
            (lambda: router.begin_mirror(1), "打开新的镜像"),
        ):
            try:
                action()
            except StripeUnrecoverable as error:
                print(f"  {label} -> {type(error).__name__}")
            else:
                raise AssertionError(label)
        got = router.get(keys["w"])
        print(f"  健康的 west 成员仍可读: 摘要={digest(got)}")
        assert got == W1
        try:
            router.drop_stripe(STRIPE)
        except ShardUnavailable as error:
            print(f"  此时撤销保护 -> {type(error).__name__}（保护保留）")
        else:
            raise AssertionError("drop_stripe 应被拒绝")

        section("还原正确原值：打开镜像、撤销保护、再次允许计划内摘盘")
        with closing(sqlite3.connect(nodes["east"])) as db:
            db.execute("UPDATE entries SET value = ? WHERE key = ?", (E0, keys["e"]))
            db.commit()
        with closing(sqlite3.connect(nodes["north"])) as db:
            db.execute("INSERT INTO entries VALUES (?, ?)", (keys["n"], N0))
            db.commit()
        token3, _ = ShardMap(nodes, state_path=state_path).begin_mirror(1)
        baseline3 = dict(router.snapshot_page(token3, None, 64))
        assert baseline3[keys["e"]] == E0 and baseline3[keys["n"]] == N0
        router.close_mirror(token3)
        router.drop_stripe(STRIPE)
        print(f"  镜像可开、drop_stripe 成功，保护记录占用={stripe_payload(state_path)}B")
        assert stripe_payload(state_path) == 0
        router.begin_drain("south")
        while router.drain_step(64):
            pass
        remaining = router.finish_drain()
        print(f"  摘盘完成，活动节点: {remaining}")
        assert remaining == ("east", "north", "west")
        # 摘盘完成后的活动拓扑上可重新登记
        nodes["south"].rename(nodes["south"].with_suffix(".offline"))
        fresh = ShardMap(nodes, state_path=state_path)
        fresh.protect_stripe(STRIPE, [keys["n"], keys["e"], keys["w"]], WIDTH)
        rev = fresh.put_batch({keys["e"]: E0}, {keys["w"]: W2})
        print(f"  新拓扑重新登记后改写 west 成员: 提交号={rev}，"
              f"读回摘要={digest(fresh.get(keys['w']))}")
        assert fresh.get(keys["w"]) == W2
        fresh.drop_stripe(STRIPE)

    print("\n全部验收通过。")


if __name__ == "__main__":
    main()
