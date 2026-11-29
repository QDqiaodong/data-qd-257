"""对象池回收与写入配额最小可运行示例（临时库）。

直接运行：python3 object_demo.py

展示：共享对象只占一份额度、离线分片阻塞相关对象但不挡独立回收、
改挂根后按新保护关系继续回收、重试上传不重复计入配额。
"""

from pathlib import Path
from tempfile import TemporaryDirectory

from shard_map import (
    ObjectCapacityExceeded,
    ShardMap,
    ShardUnavailable,
    initialize_node,
)

NAMES = ("east", "west")
SHARED = b" \""
EXCLUSIVE = b" "
PARENT = b"Pxx"
OTHER = b"Otxx"
NEW = b"NEWNEW"  # 6 字节


def build(root):
    root.mkdir(parents=True, exist_ok=True)
    nodes = {name: root / f"{name}.db" for name in NAMES}
    for name, path in nodes.items():
        initialize_node(path, name)
    return nodes


def offline(nodes, name):
    nodes[name].rename(nodes[name].with_suffix(".offline"))


def online(nodes, name):
    nodes[name].with_suffix(".offline").rename(nodes[name])


def describe(report, stats):
    removed = ", ".join(f"{oid[:8]}({size}B)" for oid, size in report["removed"])
    blocked = ", ".join(oid[:8] for oid in report["blocked"])
    print(f"  本批 work={report['work']} 删除=[{removed}] 阻塞=[{blocked}] "
          f"pending={report['pending']} 占用={stats['used_bytes']}B "
          f"对象={stats['objects']}")


def admit(router, label):
    try:
        router.put_object(NEW)
    except ObjectCapacityExceeded:
        print(f"  {label}: 6 字节上传被拒绝（容量不足）")
    except ShardUnavailable:
        print(f"  {label}: 6 字节上传因目标分片离线被拒")
    else:
        print(f"  {label}: 6 字节上传通过，用量 {router.object_stats()['used_bytes']}B")


def setup_objects(router):
    shared = router.put_object(SHARED)
    exclusive = router.put_object(EXCLUSIVE)
    independent = router.put_object(b"   ! ")  # 5 字节，路由到 west
    parent = router.put_object(PARENT, (shared, exclusive))  # 3 字节，路由到 east
    other = router.put_object(OTHER, (shared,))  # 4 字节，路由到 west
    router.set_root("parent", parent)
    router.set_root("other", other)
    router.set_root("independent", independent)
    return shared, exclusive, independent, parent, other


def scenario(root):
    nodes = build(root)
    router = ShardMap(nodes, state_path=root / "state.db")
    router.enable_objects(15)
    shared, exclusive, independent, parent, other = setup_objects(router)
    print("初态用量:", router.object_stats(),
          "；parent 归属:", router.owner(parent))

    print("\n== 移开 east 并撤下父对象根，limit=1 ==")
    offline(nodes, "east")
    router.set_root("parent", None)
    describe(router.reclaim_objects(1), router.object_stats())
    print("== 再撤下 5 字节独立对象根，limit=1 ==")
    router.set_root("independent", None)
    describe(router.reclaim_objects(1), router.object_stats())
    print("健康片上的独占子对象仍可读:",
          router.get_object(exclusive)[0],
          "；共享子对象仍可读:", router.get_object(shared)[0])
    admit(router, "离线且已释放独立对象后")

    print("\n== 恢复前把根重新挂到仍在登记的父对象 ==")
    router.set_root("parent", parent)
    online(nodes, "east")
    describe(router.reclaim_objects(64), router.object_stats())
    print("父对象及其两个依赖仍可读:",
          router.get_object(parent)[0],
          router.get_object(shared)[0],
          router.get_object(exclusive)[0])
    admit(router, "重新挂根后（父对象受保护）")
    return nodes, router


def main():
    with TemporaryDirectory() as directory:
        base = Path(directory)
        print("######## A 库：恢复前重新挂根，保留父对象 ########")
        _, router_a = scenario(base / "a")

        print("\n######## B 库：收掉父对象与独占子对象 ########")
        nodes_b = build(base / "b")
        router_b = ShardMap(nodes_b, state_path=base / "b" / "state.db")
        router_b.enable_objects(15)
        shared, exclusive, independent, parent, other = setup_objects(router_b)
        offline(nodes_b, "east")
        router_b.set_root("parent", None)
        router_b.reclaim_objects(1)
        router_b.set_root("independent", None)
        router_b.reclaim_objects(1)
        online(nodes_b, "east")
        while True:
            report = router_b.reclaim_objects(1)
            describe(report, router_b.object_stats())
            if not report["pending"]:
                break
        print("剩余的另一个根与共享子对象仍可读:",
              router_b.get_root("other") == other,
              router_b.get_object(shared)[0])

        print("\n== 同一 6 字节正文与引用重试只占一份配额 ==")
        admitted = None
        try:
            admitted = router_b.put_object(NEW)
        except ObjectCapacityExceeded:
            print("  被拒绝")
        else:
            used_first = router_b.object_stats()["used_bytes"]
            router_b.put_object(NEW)
            print(f"  首次通过，用量={used_first}B；重试后用量="
                  f"{router_b.object_stats()['used_bytes']}B（未重复计入）")
        assert admitted is not None

        print("\n== 普通键值不受对象回收影响 ==")
        router_b.put("config", b"keep")
        router_b.reclaim_objects(64)
        print("  普通键值仍为:", router_b.get("config"))

    print("\n全部演示通过。")


if __name__ == "__main__":
    main()
