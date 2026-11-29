"""发布与镜像交接端到端验收脚本（临时库可运行）。

直接运行：python3 mirror_demo.py

覆盖：
  1. 跨片原子发布：预期不符 / SQLite 写入拒绝后，各片实际字节与摘盘进度；
  2. 可续读基线 + 封存 + 增量分页回放，结果等于封存版本完整数据；
  3. 两份盘组的预算对照：恰好达预算可交付，超过预算镜像失效、释放后重开。
"""

import sqlite3
import sys
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))

from shard_map import (  # noqa: E402
    BatchConflict,
    MirrorExpired,
    ShardMap,
    ShardUnavailable,
    initialize_node,
)

NAMES = ("drain", "east", "west")
LATE = "k-00-late"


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


def section(title):
    print(f"\n== {title} ==")


def main():
    with TemporaryDirectory() as directory:
        root = Path(directory)
        nodes = build_group(root)
        state_path = root / "state.db"
        router = ShardMap(nodes, state_path=state_path)

        # ------------------------------------------------ 初态与摘盘搬运
        section("初态：a-11=keep / k-00=old 在 drain，k-01 为空字节在 west")
        router.put("a-11", b"keep")
        router.put("k-00", b"old")
        router.put("k-01", b"")
        router.begin_drain("drain")
        moved = {}
        while "k-00" not in moved:
            moved.update(router.drain_step(1))
        print("摘盘首批:", moved)
        router.put("k-00", b"base")  # 已搬键在旧归属被改写
        for _ in range(16):
            if not router.drain_step(8):
                break

        token, base_revision = router.begin_mirror(2)
        first_baseline = router.snapshot_page(token, None, 64)
        print("镜像首批基线（含改写后的 base，目标副本不重复）:", first_baseline)
        assert dict(first_baseline) == {
            "a-11": b"keep", "k-00": b"base", "k-01": b""}

        # ------------------------------------------------ 失败发布对照
        section("失败发布：先预期不符，再让各归属片 SQLite 拒绝写入")
        updates = {"k-00": b"new", "k-01": b"filled"}
        try:
            router.put_batch({"k-01": None}, updates)
        except BatchConflict as error:
            print("错误预期（k-01 不存在）->", type(error).__name__)

        for trapped_node in ("drain", "west"):
            add_write_trap(nodes[trapped_node])
            try:
                router.put_batch({"k-00": b"base", "k-01": b""}, updates)
            except ShardUnavailable as error:
                print(f"{trapped_node} 片拒绝写入 ->", type(error).__name__)
            finally:
                remove_write_trap(nodes[trapped_node])
            print(f"  失败后实际值: drain.k-00={router.get('k-00')!r}, "
                  f"west.k-01={router.get('k-01')!r}")
            assert (router.get("k-00"), router.get("k-01")) == (b"base", b"")

        with closing(sqlite3.connect(state_path)) as state_db:
            migration = dict(state_db.execute(
                "SELECT key, ver - copied_ver FROM migration").fetchall())
        print("失败发布后摘盘迁移表差额（已搬键未重新进入待搬）:", migration)
        assert migration.get("k-00") == 0

        # ------------------------------------------------ 成功跨片发布
        section("解除拒绝后原子提交同一批")
        revision = router.put_batch(
            {"k-00": b"base", "k-01": b""}, updates)
        print("提交号:", revision, "；k-00 ->", router.get("k-00"),
              "；k-01 ->", router.get("k-01"))
        router.put(LATE, b"late")
        for _ in range(16):
            if not router.drain_step(8):
                break
        remaining = router.finish_drain()
        print("摘盘确认完成，活动节点:", remaining)
        nodes["drain"].rename(nodes["drain"].with_suffix(".offline"))
        print("旧盘已移走；重开实例读取 k-00:",
              ShardMap(nodes, state_path=state_path).get("k-00"))

        # ------------------------------------------------ 基线续读
        section("重开进程后用同一 token 分页续读冻结基线")
        reopened = ShardMap(nodes, state_path=state_path)
        page1 = reopened.snapshot_page(token, None, 2)
        page2 = reopened.snapshot_page(token, "k-00", 2)
        page3 = reopened.snapshot_page(token, "k-01", 2)
        print("已拉取页重读:", page1)
        print("剩余页（仅空字节 k-01）:", page2, "；读尽页:", page3)
        assert page1 == [("a-11", b"keep"), ("k-00", b"base")]
        assert page2 == [("k-01", b"")] and page3 == []

        # ------------------------------------------------ 封存与增量
        section("封存并按每页一个提交拉增量，回放后与封存版本核对")
        seal_revision = reopened.seal_mirror(token)
        reopened.put("k-00", b"after-seal")  # 封存后的线上改写
        print("封存提交号:", seal_revision, "；重复封存仍为:",
              reopened.seal_mirror(token))
        changes = []
        cursor = base_revision
        while True:
            page = reopened.changes_page(token, cursor, 1)
            if not page:
                break
            changes.extend(page)
            cursor = page[-1][0]
        print("增量实际回放结果:")
        for rev, rev_updates in changes:
            print(f"  rev={rev}: {rev_updates}")
        assert changes == [
            (revision, {"k-00": b"new", "k-01": b"filled"}),
            (revision + 1, {LATE: b"late"}),
        ]
        assert reopened.changes_page(token, seal_revision, 1) == []

        mirror_data = {}
        after = None
        while True:
            page = reopened.snapshot_page(token, after, 64)
            if not page:
                break
            mirror_data.update(page)
            after = page[-1][0]
        for _, rev_updates in changes:
            mirror_data.update(rev_updates)
        expected_at_seal = {
            "a-11": b"keep", "k-00": b"new", "k-01": b"filled", LATE: b"late"}
        print("回放完整镜像 == 封存版本完整数据:",
              mirror_data == expected_at_seal)
        assert mirror_data == expected_at_seal
        print("线上后续改写不进交付（线上 k-00）:", reopened.get("k-00"))
        reopened.close_mirror(token)

        # ------------------------------------------------ 两次预算对照
        section("两份相同盘组、预算均为 1 的对照实验")
        dir_a, dir_b = root / "a", root / "b"
        dir_a.mkdir(), dir_b.mkdir()
        nodes_a, nodes_b = build_group(dir_a), build_group(dir_b)
        map_a = ShardMap(nodes_a, state_path=dir_a / "state.db")
        map_b = ShardMap(nodes_b, state_path=dir_b / "state.db")
        key = "k-01"
        map_a.put(key, b"v1")
        map_b.put(key, b"v1")
        token_a, base_a = map_a.begin_mirror(1)
        token_b, base_b = map_b.begin_mirror(1)
        map_a.put(key, b"v2")
        map_b.put(key, b"v2")
        map_a.seal_mirror(token_a)  # A 在预算用满时封存

        try:
            map_a.put_batch({key: b"stale"}, {key: b"v3"})
        except BatchConflict:
            print("A 组错误旧值核对 -> BatchConflict，线上保持:", map_a.get(key))
        map_b.put_batch({key: b"v2"}, {key: b"v3"})  # B 第二次成功 -> 过量
        print("B 组正确核对后线上值:", map_b.get(key))

        delivered_a = map_a.changes_page(token_a, base_a, 64)
        print("A 组交付状态（仍可封存并交付一次完整提交）:", delivered_a)
        assert delivered_a == [(1, {key: b"v2"})]
        for action in (
            lambda: map_b.snapshot_page(token_b, None, 1),
            lambda: map_b.seal_mirror(token_b),
            lambda: map_b.changes_page(token_b, base_b, 1),
        ):
            try:
                action()
            except MirrorExpired:
                pass
            else:
                raise AssertionError("过量镜像应抛 MirrorExpired")
        print("B 组过量镜像：基线/封存/增量均抛 MirrorExpired，业务值仍为",
              map_b.get(key))
        map_a.close_mirror(token_a)
        map_b.close_mirror(token_b)
        new_token, new_base = map_b.begin_mirror(1)
        print("B 组释放后重新开始，新基线读到最新线上值:",
              map_b.snapshot_page(new_token, None, 64),
              "；base_revision =", new_base)

    print("\n全部验收通过。")


if __name__ == "__main__":
    main()
