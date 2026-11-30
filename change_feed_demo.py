"""带容量约束的前缀变更订阅端到端示例（临时库可运行）。

直接运行：python3 change_feed_demo.py

展示：
  1. wide 确认提交 0 如何改变同一次 cfg/c 发布的结果与实际用量，
     以及未封存/已封存镜像实际能交付的键；
  2. 预期冲突、SQLite 拒写两种失败后状态不变，解除拒写并重开实例后，
     原订阅从状态库读到的提交号与确认游标。
"""

import sqlite3
import sys
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))

from shard_map import (  # noqa: E402
    BatchConflict,
    ChangeFeedFull,
    MirrorExpired,
    ShardMap,
    ShardUnavailable,
    initialize_node,
)

NAMES = ("east", "west")
FIRST_BATCH = {"cfg/a": b"AAA", "cfg/b": b"BB", "misc": b"x"}
NEXT_WRITE = {"cfg/c": b"CCCCCCCC"}


def build(root):
    nodes = {name: root / f"{name}.db" for name in NAMES}
    for name, path in nodes.items():
        initialize_node(path, name)
    return nodes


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


def section(title):
    print(f"\n== {title} ==")


def open_group(root, nodes):
    return ShardMap(nodes, state_path=root / "state.db")


def main():
    # -------------------------------------------------------------- 对照实验
    section("同一初态：wide 是否确认提交 0，决定 cfg/c 发布成败与用量")
    for label, ack_wide, seal_first in (
        ("未确认 wide + 未封存镜像", False, False),
        ("已确认 wide + 未封存镜像", True, False),
        ("已确认 wide + 已封存镜像", True, True),
    ):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            nodes = build(root)
            router = open_group(root, nodes)
            router.enable_change_feed(26)
            wide = router.open_change_feed("wide", "cfg/")
            narrow = router.open_change_feed("narrow", "cfg/a")
            mirror, _ = router.begin_mirror(1)
            revision = router.put_batch({}, FIRST_BATCH)
            assert revision == 0
            if ack_wide:
                router.ack_change_feed(wide, 0)
            if seal_first:
                router.seal_mirror(mirror)

            try:
                router.put_batch({}, NEXT_WRITE)
            except ChangeFeedFull:
                outcome = "拒绝 ChangeFeedFull"
            else:
                outcome = "接受，新提交号 1"
            stats = router.change_feed_stats()
            print(f"[{label}] cfg/c 发布：{outcome}；用量={stats['used_bytes']}"
                  f"/{stats['capacity_bytes']} 字节，保留 {stats['entries']} 条")
            if seal_first:
                delivered = router.changes_page(mirror, -1, 64)
                print("  已封存镜像仍可交付提交 0 的键:",
                      sorted(delivered[0][1]))
            elif "拒绝" in outcome:
                router.seal_mirror(mirror)
                delivered = router.changes_page(mirror, -1, 64)
                print("  拒绝后镜像仍可封存并交付提交 0 的键:",
                      sorted(delivered[0][1]))
            else:
                try:
                    router.snapshot_page(mirror, None, 1)
                except MirrorExpired:
                    print("  未封存镜像已过量：MirrorExpired，不再承担交付")

    # -------------------------------------------------- 失败语义与重开续读
    section("冲突与拒写都不改状态；解除并重开后从原订阅读到提交号")
    with TemporaryDirectory() as directory:
        root = Path(directory)
        nodes = build(root)
        state_path = root / "state.db"
        router = open_group(root, nodes)
        router.enable_change_feed(26)
        wide = router.open_change_feed("wide", "cfg/")
        narrow = router.open_change_feed("narrow", "cfg/a")
        mirror, _ = router.begin_mirror(1)
        router.put_batch({}, FIRST_BATCH)  # rev0
        router.ack_change_feed(wide, 0)
        baseline = dict(router.snapshot_page(mirror, None, 64))

        try:
            router.put_batch({"cfg/c": b"surprise"}, NEXT_WRITE)
        except BatchConflict:
            print("错误预期 -> BatchConflict")
        add_write_trap(nodes["east"])  # cfg/c 归属 east
        try:
            router.put_batch({}, NEXT_WRITE)
        except ShardUnavailable:
            print("east SQLite 拒写 -> ShardUnavailable")
        finally:
            remove_write_trap(nodes["east"])
        print("两种拒绝后用量:", router.change_feed_stats()["used_bytes"],
              "字节；narrow 待确认:", router.read_change_feed(narrow, 64))
        assert dict(router.snapshot_page(mirror, None, 64)) == baseline

        revision = router.put_batch({}, NEXT_WRITE)
        print("解除拒写后重试，提交号仍为:", revision)

        # 接入方离线处理：移走归属分片，重开实例只靠状态库续读
        nodes["east"].rename(root / "east.offline")
        reopened = open_group(root, nodes)
        print("移走 east 后重开，narrow 最早未确认提交:",
              reopened.read_change_feed(narrow, 64))
        print("移走 east 后重开，wide 最早未确认提交:",
              reopened.read_change_feed(wide, 64))
        reopened.ack_change_feed(wide, 0)  # 上次确认可安全重试
        print("wide 对提交 0 的旧确认重试无副作用")
        (root / "east.offline").rename(nodes["east"])

        # 接入方处理完一页后按提交号确认，空间随之释放
        page = reopened.read_change_feed(wide, 64)
        for rev, _ in page:
            reopened.ack_change_feed(wide, rev)
        print("wide 确认后剩余用量:",
              reopened.change_feed_stats()["used_bytes"], "字节")

    print("\n全部示例通过。")


if __name__ == "__main__":
    main()
