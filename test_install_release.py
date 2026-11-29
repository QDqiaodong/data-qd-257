"""跨池安装发布：制品库 -> 上线环境的原子替换验收。"""

import json
import sqlite3
import subprocess
import sys
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

import shard_map
from shard_map import (
    ObjectCapacityExceeded,
    ShardMap,
    ShardUnavailable,
    initialize_node,
)

SOURCE_NAMES = ("source-east", "source-west")
TARGET_NAMES = ("east", "west")

# 子进程：在第二个新对象的正文写入语句尚未结束时直接退出（模拟安装进程崩溃）。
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
    """找一个长度为 size、对象 ID 归属满足全部 (router, node) 约束的正文。"""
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


def bodies_on(path):
    with closing(sqlite3.connect(path)) as db:
        return dict(db.execute(
            "SELECT object_id, value FROM object_bodies").fetchall())


def refcounts(state_path):
    with closing(sqlite3.connect(state_path)) as db:
        return dict(db.execute("SELECT object_id, refcount FROM objects"))


def add_insert_refusal(path, object_id):
    """让目标分片拒写指定对象正文（读取与身份检查仍正常）。"""
    with closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TRIGGER refuse_install BEFORE INSERT ON object_bodies "
                   f"WHEN NEW.object_id = '{object_id}' "
                   "BEGIN SELECT RAISE(ABORT, 'injected install refusal'); END")
        db.commit()


def remove_insert_refusal(path):
    with closing(sqlite3.connect(path)) as db:
        db.execute("DROP TRIGGER IF EXISTS refuse_install")
        db.commit()


def add_crash_trigger(path):
    """AFTER INSERT 触发器调用连接注册的测试函数，用于子进程中途退出。"""
    with closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TRIGGER crash_on_insert AFTER INSERT ON object_bodies "
                   "BEGIN SELECT crash_hook(); END")
        db.commit()


def remove_crash_trigger(path):
    with closing(sqlite3.connect(path)) as db:
        db.execute("DROP TRIGGER IF EXISTS crash_on_insert")
        db.commit()


class InstallReleaseTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    # ------------------------------------------------------------- helpers

    def move_away(self, nodes, name):
        nodes[name].rename(nodes[name].with_suffix(".offline"))

    def restore(self, nodes, name):
        nodes[name].with_suffix(".offline").rename(nodes[name])

    def prime(self, base, target_names=TARGET_NAMES, capacity=16):
        """相同初态：源根 release 与目标 live 共享一个 3 字节对象。

        源根 release -> 5 字节对象（引用 3 字节共享对象与 4 字节新对象）；
        目标 live -> 另一个 5 字节对象（引用同一共享对象与 4 字节旧对象）；
        另有 2 字节闭包外对象未挂根；目标 keep 也引用共享对象。
        """
        source_nodes, source = build_pool(base / "repo", SOURCE_NAMES, 10_000)
        target_nodes, target = build_pool(base / "live", target_names, capacity)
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
        old_root = body_with_owner(5, (shared_id, old_child_id),
                                   avoid=(new_root,))
        outside = body_with_owner(2)

        self.assertEqual(source.put_object(shared), shared_id)
        self.assertEqual(source.put_object(new_child), new_child_id)
        new_root_id = source.put_object(new_root, (shared_id, new_child_id))
        source.set_root("release", new_root_id)

        self.assertEqual(target.put_object(shared), shared_id)
        self.assertEqual(target.put_object(old_child), old_child_id)
        old_root_id = target.put_object(old_root, (shared_id, old_child_id))
        outside_id = target.put_object(outside)
        target.set_root("live", old_root_id)
        target.set_root("keep", shared_id)
        return {
            "source_nodes": source_nodes, "source": source,
            "target_nodes": target_nodes, "target": target,
            "shared": shared, "shared_id": shared_id,
            "new_child": new_child, "new_child_id": new_child_id,
            "new_root": new_root, "new_root_id": new_root_id,
            "old_child": old_child, "old_child_id": old_child_id,
            "old_root": old_root, "old_root_id": old_root_id,
            "outside": outside, "outside_id": outside_id,
            "target_state": base / "live" / "state.db",
            "source_state": base / "repo" / "state.db",
        }

    def check_new_release(self, env, target=None):
        target = target or env["target"]
        self.assertEqual(target.get_root("live"), env["new_root_id"])
        self.assertEqual(
            target.get_object(env["new_root_id"]),
            (env["new_root"],
             tuple(sorted((env["shared_id"], env["new_child_id"])))))
        self.assertEqual(target.get_object(env["new_child_id"]),
                         (env["new_child"], ()))
        self.assertEqual(target.get_object(env["shared_id"]),
                         (env["shared"], ()))
        self.assertIsNone(target.get_object(env["old_root_id"]))
        self.assertIsNone(target.get_object(env["old_child_id"]))
        self.assertEqual(target.get_root("keep"), env["shared_id"])
        self.assertEqual(target.object_stats(),
                         {"used_bytes": 14, "capacity_bytes": 16, "objects": 4})

    def check_old_release(self, env, target=None):
        target = target or env["target"]
        self.assertEqual(target.get_root("live"), env["old_root_id"])
        self.assertEqual(
            target.get_object(env["old_root_id"]),
            (env["old_root"],
             tuple(sorted((env["shared_id"], env["old_child_id"])))))
        self.assertEqual(target.get_object(env["old_child_id"]),
                         (env["old_child"], ()))
        self.assertEqual(target.get_root("keep"), env["shared_id"])
        self.assertEqual(target.object_stats(),
                         {"used_bytes": 14, "capacity_bytes": 16, "objects": 4})

    # --------------------------------------------------------------- tests

    def test_install_with_shared_reuse_and_offline_source_shard(self):
        env = self.prime(self.root / "a")
        source, target = env["source"], env["target"]
        source_nodes, target_nodes = env["source_nodes"], env["target_nodes"]
        # 新对象和新根正文分属 east、west；源端共享正文在 source-east
        self.assertEqual(target.owner(env["new_child_id"]), "east")
        self.assertEqual(target.owner(env["new_root_id"]), "west")
        self.assertEqual(source.owner(env["shared_id"]), "source-east")
        self.assertEqual(target.object_stats(),
                         {"used_bytes": 14, "capacity_bytes": 16, "objects": 4})

        # 移走 source-east：共享正文从目标复用，不需要读源片
        self.move_away(source_nodes, "source-east")
        result = target.install_release(source, "release", "live")
        self.assertEqual(result, env["new_root_id"])
        self.check_new_release(env)
        self.assertEqual(target.get_object(env["outside_id"]),
                         (env["outside"], ()))

        # 目标两块盘：新正文到位，旧独占正文实际删除，共享与闭包外正文仍在
        after = {name: bodies_on(target_nodes[name]) for name in TARGET_NAMES}
        self.assertEqual(after["west"].get(env["new_root_id"]), env["new_root"])
        self.assertEqual(after["east"].get(env["new_child_id"]),
                         env["new_child"])
        for name in TARGET_NAMES:
            self.assertNotIn(env["old_root_id"], after[name])
            self.assertNotIn(env["old_child_id"], after[name])
        self.assertEqual(after[target.owner(env["shared_id"])]
                         [env["shared_id"]], env["shared"])
        self.assertEqual(after[target.owner(env["outside_id"])]
                         [env["outside_id"]], env["outside"])

        # 源池未被安装改动（根、对象、配额）
        self.assertEqual(source.get_root("release"), env["new_root_id"])
        self.assertEqual(source.object_stats(),
                         {"used_bytes": 12, "capacity_bytes": 10_000,
                          "objects": 3})

        # 源片仍离线时重复安装同一完整发布：不重复登记、不扣配额、不附加引用
        self.assertEqual(target.install_release(source, "release", "live"),
                         env["new_root_id"])
        self.assertEqual(target.object_stats(),
                         {"used_bytes": 14, "capacity_bytes": 16, "objects": 4})
        self.assertEqual(refcounts(env["target_state"]), {
            env["new_root_id"]: 1,   # live
            env["shared_id"]: 2,     # keep + 新根
            env["new_child_id"]: 1,  # 新根
            env["outside_id"]: 0,
        })
        self.restore(source_nodes, "source-east")
        self.assertEqual(source.get_object(env["shared_id"]),
                         (env["shared"], ()))

    def test_hold_root_makes_capacity_insufficient_until_removed(self):
        env = self.prime(self.root / "a")
        target = env["target"]
        # hold 指向 4 字节旧对象：它不再被释放，切换后需要 18 字节
        target.set_root("hold", env["old_child_id"])
        with self.assertRaises(ObjectCapacityExceeded):
            target.install_release(env["source"], "release", "live")
        self.check_old_release(env)
        self.assertEqual(target.get_root("hold"), env["old_child_id"])
        # 撤下 hold 后同一请求成功
        target.set_root("hold", None)
        self.assertEqual(
            target.install_release(env["source"], "release", "live"),
            env["new_root_id"])
        self.check_new_release(env)
        self.assertIsNone(target.get_root("hold"))

    def test_unrooted_outside_reference_does_not_free_capacity(self):
        env = self.prime(self.root / "a")
        target = env["target"]
        # 回收 prime 里无引用的闭包外对象，换成引用旧子对象的闭包外对象
        target.reclaim_objects(8)
        self.assertIsNone(target.get_object(env["outside_id"]))
        outside2 = body_with_owner(2, (env["old_child_id"],),
                                   avoid=(env["outside"],))
        outside2_id = target.put_object(outside2, (env["old_child_id"],))
        self.assertEqual(target.object_stats(),
                         {"used_bytes": 14, "capacity_bytes": 16, "objects": 4})
        # 旧子对象仍被闭包外对象引用：不能当空余容量，切换需 18 字节
        with self.assertRaises(ObjectCapacityExceeded):
            target.install_release(env["source"], "release", "live")
        self.check_old_release(env)
        self.assertEqual(target.get_object(outside2_id),
                         (outside2, (env["old_child_id"],)))
        # 回收闭包外对象后引用消失，同一安装成功
        target.reclaim_objects(8)
        self.assertIsNone(target.get_object(outside2_id))
        self.assertEqual(
            target.install_release(env["source"], "release", "live"),
            env["new_root_id"])
        self.assertEqual(target.object_stats(),
                         {"used_bytes": 12, "capacity_bytes": 16, "objects": 3})

    def test_corrupt_shared_body_is_corrected_from_source(self):
        env = self.prime(self.root / "a")
        target, target_nodes = env["target"], env["target_nodes"]
        # 目标共享对象变为等长错误正文；source-east 保持在线
        corrupt = b"\x00" * 3
        self.assertNotEqual(corrupt, env["shared"])
        with closing(sqlite3.connect(
                target_nodes[target.owner(env["shared_id"])])) as db:
            db.execute("UPDATE object_bodies SET value = ? WHERE object_id = ?",
                       (corrupt, env["shared_id"]))
            db.commit()
        self.assertEqual(target.get_object(env["shared_id"])[0], corrupt)

        self.assertEqual(
            target.install_release(env["source"], "release", "live"),
            env["new_root_id"])
        # 从目标实际读到正确共享正文；用量与对象数与直接复用一致
        self.assertEqual(target.get_object(env["shared_id"]),
                         (env["shared"], ()))
        self.check_new_release(env)

    def test_corrupt_shared_body_with_offline_source_is_refused(self):
        env = self.prime(self.root / "a")
        target = env["target"]
        target_nodes, source_nodes = env["target_nodes"], env["source_nodes"]
        corrupt = b"\x00" * 3
        with closing(sqlite3.connect(
                target_nodes[target.owner(env["shared_id"])])) as db:
            db.execute("UPDATE object_bodies SET value = ? WHERE object_id = ?",
                       (corrupt, env["shared_id"]))
            db.commit()
        # 源端共享正文所在盘离线：拿不到可信正文，不能沿用错误正文
        self.move_away(source_nodes, "source-east")
        with self.assertRaises(ShardUnavailable):
            target.install_release(env["source"], "release", "live")
        # 根、配额与错误正文都保持原样
        self.check_old_release(env)
        self.assertEqual(target.get_object(env["shared_id"])[0], corrupt)
        self.restore(source_nodes, "source-east")

    def test_trigger_refusal_rolls_back_everything_then_retry_succeeds(self):
        env = self.prime(self.root / "a")
        target = env["target"]
        target_nodes = env["target_nodes"]
        before = {name: bodies_on(target_nodes[name]) for name in TARGET_NAMES}
        # 拒写其中一个新对象（新根正文归 west）；另一片的写入一起回滚
        add_insert_refusal(target_nodes["west"], env["new_root_id"])
        try:
            with self.assertRaises(ShardUnavailable):
                target.install_release(env["source"], "release", "live")
        finally:
            remove_insert_refusal(target_nodes["west"])
        # 前后正文、根、配额一致；两块盘的实际对象记录均与初态一致
        self.check_old_release(env)
        for name in TARGET_NAMES:
            self.assertEqual(bodies_on(target_nodes[name]), before[name])
        # 撤去故障后重试成功
        self.assertEqual(
            target.install_release(env["source"], "release", "live"),
            env["new_root_id"])
        self.check_new_release(env)

    def test_subprocess_exit_mid_write_reopens_to_old_state(self):
        env = self.prime(self.root / "a")
        target_nodes = env["target_nodes"]
        source_nodes = env["source_nodes"]
        before = {name: bodies_on(target_nodes[name]) for name in TARGET_NAMES}
        for name in TARGET_NAMES:
            add_crash_trigger(target_nodes[name])
        config = {
            "source_nodes": {name: str(path)
                             for name, path in source_nodes.items()},
            "source_state": str(env["source_state"]),
            "target_nodes": {name: str(path)
                             for name, path in target_nodes.items()},
            "target_state": str(env["target_state"]),
        }
        proc = subprocess.run(
            [sys.executable, "-c", CRASH_WORKER,
             str(Path(shard_map.__file__).resolve().parent),
             json.dumps(config)],
            capture_output=True, text=True, timeout=120)
        # 子进程在第二个新对象的正文写入语句尚未结束时退出
        self.assertNotEqual(proc.returncode, 0)
        self.assertNotIn("INSTALL COMPLETED", proc.stdout)
        for name in TARGET_NAMES:
            remove_crash_trigger(target_nodes[name])

        # 保持源池不可用，仅重开目标：完整的旧发布与原始用量
        for name in SOURCE_NAMES:
            self.move_away(source_nodes, name)
        reopened = ShardMap(target_nodes, state_path=env["target_state"])
        self.check_old_release(env, target=reopened)
        for name in TARGET_NAMES:
            self.assertEqual(bodies_on(target_nodes[name]), before[name])

        # 恢复源池后重试：两个分片的生产读取、keep 与配额
        for name in SOURCE_NAMES:
            self.restore(source_nodes, name)
        source = ShardMap(source_nodes, state_path=env["source_state"])
        self.assertEqual(reopened.install_release(source, "release", "live"),
                         env["new_root_id"])
        self.check_new_release(env, target=reopened)
        self.assertEqual(reopened.get_root("keep"), env["shared_id"])
        after = {name: bodies_on(target_nodes[name]) for name in TARGET_NAMES}
        self.assertEqual(after["west"].get(env["new_root_id"]), env["new_root"])
        self.assertEqual(after["east"].get(env["new_child_id"]),
                         env["new_child"])

    def test_unrelated_target_shard_may_be_offline(self):
        # 三节点目标：闭包涉及的对象都在 east/west，闭包外对象在 north
        source_nodes, source = build_pool(self.root / "b" / "repo",
                                          SOURCE_NAMES, 10_000)
        target_nodes, target = build_pool(self.root / "b" / "live",
                                          ("east", "west", "north"), 16)
        chosen = []

        def pick(size, children=(), node=None):
            while True:
                body = body_with_owner(size, children, avoid=chosen)
                chosen.append(body)
                owner = target._rendezvous(
                    ShardMap._object_digest(body, children),
                    tuple(target._nodes))
                if node is None and owner != "north":
                    return body
                if node is not None and owner == node:
                    return body

        shared = pick(3)
        shared_id = ShardMap._object_digest(shared, ())
        new_child = pick(4)
        new_child_id = ShardMap._object_digest(new_child, ())
        new_root = pick(5, (shared_id, new_child_id))
        old_child = pick(4)
        old_child_id = ShardMap._object_digest(old_child, ())
        old_root = pick(5, (shared_id, old_child_id))
        outside = pick(2, node="north")
        outside_id = ShardMap._object_digest(outside, ())

        source.put_object(shared)
        source.put_object(new_child)
        new_root_id = source.put_object(new_root, (shared_id, new_child_id))
        source.set_root("release", new_root_id)
        target.put_object(shared)
        target.put_object(old_child)
        old_root_id = target.put_object(old_root, (shared_id, old_child_id))
        target.put_object(outside)
        target.set_root("live", old_root_id)
        target.set_root("keep", shared_id)
        self.assertEqual(target.owner(outside_id), "north")

        # 无关分片不可访问不妨碍安装
        self.move_away(target_nodes, "north")
        self.assertEqual(target.install_release(source, "release", "live"),
                         new_root_id)
        self.assertEqual(target.get_root("live"), new_root_id)
        self.assertEqual(target.object_stats(),
                         {"used_bytes": 14, "capacity_bytes": 16, "objects": 4})
        with self.assertRaises(ShardUnavailable):
            target.get_object(outside_id)  # 闭包外对象仍在但暂时读不到
        self.restore(target_nodes, "north")
        self.assertEqual(target.get_object(outside_id), (outside, ()))

    def test_install_into_a_fresh_root_has_no_freed_capacity(self):
        env = self.prime(self.root / "a")
        target = env["target"]
        # 新根没有旧闭包可释放：14 + 9 = 23 > 16；额度核算不访问正文，
        # 源分片全部离线也仍按容量拒绝
        for name in SOURCE_NAMES:
            self.move_away(env["source_nodes"], name)
        with self.assertRaises(ObjectCapacityExceeded):
            target.install_release(env["source"], "release", "staging")
        self.assertIsNone(target.get_root("staging"))
        self.check_old_release(env)

    def test_install_does_not_consume_mirror_budget_or_touch_kv(self):
        env = self.prime(self.root / "a")
        target = env["target"]
        target.put("config", b"v1")  # rev 0
        token, base = target.begin_mirror(1)
        self.assertEqual(base, 0)
        self.assertEqual(
            target.install_release(env["source"], "release", "live"),
            env["new_root_id"])
        # 安装不产生提交：镜像预算与封存边界不变，普通键值照旧
        self.assertEqual(dict(target.snapshot_page(token, None, 64)),
                         {"config": b"v1"})
        self.assertEqual(target.seal_mirror(token), 0)
        self.assertEqual(target.changes_page(token, 0, 64), [])
        self.assertEqual(target.get("config"), b"v1")
        target.close_mirror(token)
        self.check_new_release(env)

    def test_reinstall_repairs_corruption_without_quota_change(self):
        env = self.prime(self.root / "a")
        target = env["target"]
        target.install_release(env["source"], "release", "live")
        self.check_new_release(env)
        # 新发布一个正文被改坏：重复安装按源修正，不新增计费或引用
        corrupt = b"\x00" * 4
        with closing(sqlite3.connect(env["target_nodes"]["east"])) as db:
            db.execute("UPDATE object_bodies SET value = ? WHERE object_id = ?",
                       (corrupt, env["new_child_id"]))
            db.commit()
        self.assertEqual(target.get_object(env["new_child_id"])[0], corrupt)
        self.assertEqual(
            target.install_release(env["source"], "release", "live"),
            env["new_root_id"])
        self.assertEqual(target.get_object(env["new_child_id"]),
                         (env["new_child"], ()))
        self.assertEqual(target.object_stats(),
                         {"used_bytes": 14, "capacity_bytes": 16, "objects": 4})
        self.assertEqual(refcounts(env["target_state"])[env["new_child_id"]], 1)

    def test_rollback_reinstalls_previously_deleted_objects(self):
        env = self.prime(self.root / "a")
        source, target = env["source"], env["target"]
        # 制品库同时携带旧版发布 release-v1（与目标 live 初态同一套对象）
        source.put_object(env["old_child"])
        source.set_root("release-v1", source.put_object(
            env["old_root"], (env["shared_id"], env["old_child_id"])))
        target.install_release(source, "release", "live")
        self.check_new_release(env)
        # 回滚到 release-v1：被删的旧对象重新从源取回，新对象对称删除
        self.assertEqual(
            target.install_release(source, "release-v1", "live"),
            env["old_root_id"])
        self.check_old_release(env)
        self.assertIsNone(target.get_object(env["new_root_id"]))
        self.assertIsNone(target.get_object(env["new_child_id"]))
        # 再次前进到 release：同一发布可反复安装
        self.assertEqual(target.install_release(source, "release", "live"),
                         env["new_root_id"])
        self.check_new_release(env)

    def test_empty_body_objects_install(self):
        source_nodes, source = build_pool(self.root / "e" / "repo",
                                          SOURCE_NAMES, 10_000)
        target_nodes, target = build_pool(self.root / "e" / "live",
                                          TARGET_NAMES, 16)
        empty_id = source.put_object(b"")
        root_id = source.put_object(b"r", (empty_id,))
        source.set_root("release", root_id)
        self.assertEqual(target.install_release(source, "release", "live"),
                         root_id)
        self.assertEqual(target.get_object(empty_id), (b"", ()))
        self.assertEqual(target.get_object(root_id), (b"r", (empty_id,)))
        self.assertEqual(target.object_stats(),
                         {"used_bytes": 1, "capacity_bytes": 16, "objects": 2})

    # ---------------------------------------------------------- validation

    def test_validation(self):
        env = self.prime(self.root / "a")
        source, target = env["source"], env["target"]
        target_nodes = env["target_nodes"]

        # 静态实例、非受管或非 ShardMap 的 source
        static = ShardMap(target_nodes)
        for call in (
            lambda: static.install_release(source, "release", "live"),
            lambda: target.install_release(static, "release", "live"),
            lambda: target.install_release(object(), "release", "live"),
            lambda: target.install_release(None, "release", "live"),
        ):
            with self.assertRaises(ValueError):
                call()
        # 根参数
        for bad in ("", "x" * 65, 5, None):
            with self.assertRaises(ValueError):
                target.install_release(source, bad, "live")
            with self.assertRaises(ValueError):
                target.install_release(source, "release", bad)
        # 不存在的源根
        with self.assertRaises(ValueError):
            target.install_release(source, "missing", "live")
        # 文件路径重合：同一个池
        with self.assertRaises(ValueError):
            target.install_release(target, "release", "live")
        # 文件路径重合：共享一个节点文件
        clash_root = self.root / "clash"
        clash_root.mkdir()
        clash_nodes = {"alpha": target_nodes["east"],
                       "beta": clash_root / "beta.db"}
        initialize_node(clash_nodes["beta"], "beta")
        clash = ShardMap(clash_nodes, state_path=clash_root / "state.db")
        clash.enable_objects(100)
        with self.assertRaises(ValueError):
            target.install_release(clash, "release", "live")

    def test_validation_limits_and_pool_state(self):
        env = self.prime(self.root / "a")
        source, target = env["source"], env["target"]

        # 闭包越限（源侧与目标侧分别核对）
        original_closure = shard_map.MAX_INSTALL_CLOSURE
        shard_map.MAX_INSTALL_CLOSURE = 2
        try:
            with self.assertRaises(ValueError):
                target.install_release(source, "release", "live")  # 源闭包 3
            source.set_root("small", env["shared_id"])  # 源闭包 1，旧闭包 3
            with self.assertRaises(ValueError):
                target.install_release(source, "small", "live")
        finally:
            shard_map.MAX_INSTALL_CLOSURE = original_closure

        # 根数越限：新根被拒，现有根不受限
        original_roots = shard_map.MAX_OBJECT_ROOTS
        shard_map.MAX_OBJECT_ROOTS = 2
        try:
            with self.assertRaises(ValueError):
                target.install_release(source, "release", "staging")
            self.assertEqual(target.install_release(source, "release", "live"),
                             env["new_root_id"])
        finally:
            shard_map.MAX_OBJECT_ROOTS = original_roots

        # 目标活动节点超过 8 个
        many_root = self.root / "many"
        many_names = tuple(f"n{i}" for i in range(9))
        _, many = build_pool(many_root / "live", many_names, 10_000)
        with self.assertRaises(ValueError):
            many.install_release(source, "release", "live")

        # 对象池未启用
        plain_root = self.root / "plain"
        plain_root.mkdir()
        plain_nodes = {name: plain_root / f"{name}.db" for name in TARGET_NAMES}
        for name, path in plain_nodes.items():
            initialize_node(path, name)
        plain = ShardMap(plain_nodes, state_path=plain_root / "state.db")
        with self.assertRaises(ValueError):
            plain.install_release(source, "release", "live")
        with self.assertRaises(ValueError):
            target.install_release(plain, "release", "live")

        # 摘盘进行中（两个方向分别核对）
        empty_root = self.root / "empty"
        _, draining = build_pool(empty_root / "live", TARGET_NAMES, 100)
        draining.begin_drain("east")
        with self.assertRaises(ValueError):
            draining.install_release(source, "release", "live")
        with self.assertRaises(ValueError):
            target.install_release(draining, "release", "live")


if __name__ == "__main__":
    unittest.main()
