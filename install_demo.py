"""跨池安装发布最小可运行示例（临时库）。

直接运行：python3 install_demo.py

展示：
  1. live/hold 对照：hold 根占住旧对象时容量不足被拒，撤下后同一安装成功；
  2. 共享正文损坏时从制品库取回可信正文修正，源盘离线则拒绝且不改原态；
  3. SQLite 触发器拒写与子进程中途退出：重开后仍是完整旧发布，可重试。
"""

import json
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))

from shard_map import (  # noqa: E402
    ObjectCapacityExceeded,
    ShardMap,
    ShardUnavailable,
    initialize_node,
)

SOURCE_NAMES = ("source-east", "source-west")
TARGET_NAMES = ("east", "west")

# 子进程：第二个新对象的正文写入语句尚未结束时直接退出（模拟安装进程崩溃）。
CRASH_WORKER = r"""
import json
import os
import sqlite3
import sys

sys.path.insert(0, sys.argv[1])
config = json.loads(sys.argv[2])
real_connect = sqlite3.connect
calls = []


def crash_hook():
    calls.append(1)
    if len(calls) >= 2:
        os._exit(1)


def hooked_connect(*args, **kwargs):
    db = real_connect(*args, **kwargs)
    db.create_function("crash_hook", 0, crash_hook)
    return db


sqlite3.connect = hooked_connect
from shard_map import ShardMap

source = ShardMap(config["source_nodes"], state_path=config["source_state"])
target = ShardMap(config["target_nodes"], state_path=config["target_state"])
target.install_release(source, "release", "live")
print("INSTALL COMPLETED", flush=True)
"""


def build_pool(root, names, capacity):
    root.mkdir(parents=True, exist_ok=True)
    nodes = {name: root / f"{name}.db" for name in names}
    for name, path in nodes.items():
        initialize_node(path, name)
    router = ShardMap(nodes, state_path=root / "state.db")
    router.enable_objects(capacity)
    return nodes, router


def body_with_owner(size, children=(), constraints=(), avoid=()):
    counter = 0
    while True:
        body = bytes([size]) + counter.to_bytes(size - 1, "big")
        counter += 1
        if body in avoid:
            continue
        object_id = ShardMap._object_digest(body, children)
        if all(router._rendezvous(object_id, tuple(router._nodes)) == node
               for router, node in constraints):
            return body


def prime(base):
    """相同初态：源根 release 与目标 live 共享一个 3 字节对象。"""
    source_nodes, source = build_pool(base / "repo", SOURCE_NAMES, 10_000)
    target_nodes, target = build_pool(base / "live", TARGET_NAMES, 16)
    shared = body_with_owner(3, constraints=((source, "source-east"),))
    shared_id = ShardMap._object_digest(shared, ())
    new_child = body_with_owner(
        4, constraints=((source, "source-west"), (target, "east")))
    new_child_id = ShardMap._object_digest(new_child, ())
    new_root = body_with_owner(
        5, (shared_id, new_child_id),
        constraints=((source, "source-west"), (target, "west")))
    old_child = body_with_owner(4, avoid=(new_child,))
    old_child_id = ShardMap._object_digest(old_child, ())
    old_root = body_with_owner(5, (shared_id, old_child_id), avoid=(new_root,))
    outside = body_with_owner(2)

    source.put_object(shared)
    source.put_object(new_child)
    new_root_id = source.put_object(new_root, (shared_id, new_child_id))
    source.set_root("release", new_root_id)
    target.put_object(shared)
    target.put_object(old_child)
    old_root_id = target.put_object(old_root, (shared_id, old_child_id))
    outside_id = target.put_object(outside)
    target.set_root("live", old_root_id)
    target.set_root("keep", shared_id)
    return {
        "source_nodes": source_nodes, "source": source,
        "target_nodes": target_nodes, "target": target,
        "shared": shared, "shared_id": shared_id,
        "new_root_id": new_root_id, "new_child_id": new_child_id,
        "old_root_id": old_root_id, "old_child_id": old_child_id,
        "outside_id": outside_id,
        "target_state": base / "live" / "state.db",
        "source_state": base / "repo" / "state.db",
    }


def offline(nodes, name):
    nodes[name].rename(nodes[name].with_suffix(".offline"))


def online(nodes, name):
    nodes[name].with_suffix(".offline").rename(nodes[name])


def show_stats(label, target):
    stats = target.object_stats()
    live = target.get_root("live")
    print(f"  {label}: live={None if live is None else live[:8]} "
          f"用量={stats['used_bytes']}B 对象={stats['objects']}")


def scenario_hold(root):
    print("== 场景一：live/hold 对照（容量 16B，初态 14B）==")
    env = prime(root / "a")
    target = env["target"]
    show_stats("初态", target)
    target.set_root("hold", env["old_child_id"])
    try:
        target.install_release(env["source"], "release", "live")
    except ObjectCapacityExceeded:
        print("  hold 挂住 4B 旧对象：安装被拒绝"
              "（旧对象独占空间只剩 5B，切换需 18B > 16B）")
    show_stats("拒绝后", target)
    target.set_root("hold", None)
    offline(env["source_nodes"], "source-east")  # 源端共享正文所在盘离线
    root_id = target.install_release(env["source"], "release", "live")
    print(f"  撤下 hold 后同一安装成功（源共享盘离线，共享正文从目标复用），"
          f"根对象 {root_id[:8]}")
    show_stats("安装后", target)
    print("  新发布实际读取:",
          target.get_object(env["new_root_id"])[0],
          target.get_object(env["new_child_id"])[0],
          target.get_object(env["shared_id"])[0])
    assert target.get_object(env["old_root_id"]) is None
    assert target.get_object(env["old_child_id"]) is None
    print("  旧发布两个独占对象已实际删除；keep 与闭包外对象仍在:",
          target.get_root("keep") == env["shared_id"],
          target.get_object(env["outside_id"])[0])
    online(env["source_nodes"], "source-east")


def scenario_corrupt(root):
    print("\n== 场景二：共享正文损坏，从制品库修正 ==")
    env = prime(root / "b")
    target = env["target"]
    corrupt = b"\x00" * 3
    with closing(sqlite3.connect(
            env["target_nodes"][target.owner(env["shared_id"])])) as db:
        db.execute("UPDATE object_bodies SET value = ? WHERE object_id = ?",
                   (corrupt, env["shared_id"]))
        db.commit()
    print("  目标共享正文已被改成等长错误内容:",
          target.get_object(env["shared_id"])[0])
    target.install_release(env["source"], "release", "live")
    print("  安装后从目标实际读到正确共享正文:",
          target.get_object(env["shared_id"])[0])
    show_stats("修正后（与直接复用一致）", target)

    env2 = prime(root / "c")
    target2 = env2["target"]
    with closing(sqlite3.connect(
            env2["target_nodes"][target2.owner(env2["shared_id"])])) as db:
        db.execute("UPDATE object_bodies SET value = ? WHERE object_id = ?",
                   (corrupt, env2["shared_id"]))
        db.commit()
    offline(env2["source_nodes"], "source-east")
    try:
        target2.install_release(env2["source"], "release", "live")
    except ShardUnavailable:
        print("  源共享盘离线且目标正文不可信：ShardUnavailable，"
              "不沿用错误正文")
    show_stats("拒绝后（根与配额不变）", target2)
    online(env2["source_nodes"], "source-east")


def scenario_fault(root):
    print("\n== 场景三：拒写与安装进程退出，重开仍是完整旧发布 ==")
    env = prime(root / "d")
    target = env["target"]
    target_nodes = env["target_nodes"]
    with closing(sqlite3.connect(target_nodes["west"])) as db:
        db.execute("CREATE TRIGGER refuse_install BEFORE INSERT ON object_bodies "
                   f"WHEN NEW.object_id = '{env['new_root_id']}' "
                   "BEGIN SELECT RAISE(ABORT, 'injected install refusal'); END")
        db.commit()
    try:
        target.install_release(env["source"], "release", "live")
    except ShardUnavailable:
        print("  west 片触发器拒写新根正文：ShardUnavailable")
    with closing(sqlite3.connect(target_nodes["west"])) as db:
        db.execute("DROP TRIGGER IF EXISTS refuse_install")
        db.commit()
    show_stats("拒写后重开读到", ShardMap(target_nodes,
                                          state_path=env["target_state"]))

    for name in TARGET_NAMES:
        with closing(sqlite3.connect(target_nodes[name])) as db:
            db.execute("CREATE TRIGGER crash_on_insert AFTER INSERT ON "
                       "object_bodies BEGIN SELECT crash_hook(); END")
            db.commit()
    config = {
        "source_nodes": {n: str(p) for n, p in env["source_nodes"].items()},
        "source_state": str(env["source_state"]),
        "target_nodes": {n: str(p) for n, p in target_nodes.items()},
        "target_state": str(env["target_state"]),
    }
    proc = subprocess.run(
        [sys.executable, "-c", CRASH_WORKER,
         str(Path(__file__).resolve().parent), json.dumps(config)],
        capture_output=True, text=True, timeout=120)
    assert proc.returncode != 0 and "INSTALL COMPLETED" not in proc.stdout
    print(f"  子进程在第二个新对象正文写入中途退出（退出码 {proc.returncode}）")
    for name in TARGET_NAMES:
        with closing(sqlite3.connect(target_nodes[name])) as db:
            db.execute("DROP TRIGGER IF EXISTS crash_on_insert")
            db.commit()
    for name in SOURCE_NAMES:
        offline(env["source_nodes"], name)
    reopened = ShardMap(target_nodes, state_path=env["target_state"])
    show_stats("退出后仅重开目标（源池不可用）读到", reopened)
    print("  旧发布正文实际读取:",
          reopened.get_object(env["old_root_id"])[0],
          reopened.get_object(env["old_child_id"])[0],
          reopened.get_object(env["shared_id"])[0])
    for name in SOURCE_NAMES:
        online(env["source_nodes"], name)
    source = ShardMap(env["source_nodes"], state_path=env["source_state"])
    reopened.install_release(source, "release", "live")
    show_stats("恢复源池后重试成功", reopened)
    print("  新发布实际读取:",
          reopened.get_object(env["new_root_id"])[0],
          reopened.get_object(env["new_child_id"])[0],
          reopened.get_object(env["shared_id"])[0])


def main():
    with TemporaryDirectory() as directory:
        root = Path(directory)
        scenario_hold(root)
        scenario_corrupt(root)
        scenario_fault(root)
    print("\n全部演示通过。")


if __name__ == "__main__":
    main()
