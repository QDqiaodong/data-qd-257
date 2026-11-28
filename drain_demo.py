"""在线摘盘最小可运行示例：三节点 drain/east/west，业务不中断。

直接运行：python3 drain_demo.py
"""

from pathlib import Path
from tempfile import TemporaryDirectory

from shard_map import (
    DrainIncomplete,
    ShardMap,
    ShardUnavailable,
    initialize_node,
)


def offline(nodes, name):
    nodes[name].rename(nodes[name].with_suffix(".offline"))


def online(nodes, name):
    nodes[name].with_suffix(".offline").rename(nodes[name])


def main():
    with TemporaryDirectory() as directory:
        root = Path(directory)
        nodes = {name: root / f"{name}.db" for name in ("drain", "east", "west")}
        for name, path in nodes.items():
            initialize_node(path, name)
        state_path = root / "drain-state.db"

        business = ShardMap(nodes, state_path=state_path)
        other = ShardMap(nodes, state_path=state_path)  # 另一个早已打开的实例
        remaining = ShardMap({n: nodes[n] for n in ("east", "west")})  # 目标拓扑的静态视图

        print("== 初态：k-00=old 归 drain，k-01=stay 归 west ==")
        business.put("k-00", b"old")
        business.put("k-01", b"stay")

        print("== 维护方开始摘盘 ==")
        business.begin_drain("drain")
        report = business.drain_step(1)
        print("预算 1 的批次:", report, "；east 上的目标副本:", remaining.get("k-00"))

        print("== east 离线期间业务仍按旧归属写 drain ==")
        offline(nodes, "east")
        print("改写返回的归属:", business.put("k-00", b"new"))
        print("另一实例从 drain 读到:", other.get("k-00"), "；k-01:", other.get("k-01"))
        print("目标离线批次结果:", business.drain_step(1))
        try:
            business.finish_drain()
        except DrainIncomplete as error:
            print("未补齐就确认 ->", type(error).__name__)
        online(nodes, "east")
        print("恢复 east 后目标上仍是旧副本:", remaining.get("k-00"),
              "；业务读到新值:", business.get("k-00"))

        print("== 新建 a-11(空字节) 与 k-02，小批次搬迁，west 上的键先到位 ==")
        offline(nodes, "east")
        business.put("a-11", b"")
        business.put("k-02", b"second")
        flat = {}
        while True:
            step = business.drain_step(2)
            flat.update(step)
            if set(flat) >= {"a-11", "k-02", "k-00"}:
                break
        print("各键批次结果:", flat, "；业务归属仍为:", business.owner("a-11"))
        online(nodes, "east")

        print("== 重开进程后继续搬运并确认 ==")
        restarted = ShardMap(nodes, state_path=state_path)
        while restarted.drain_step(8):
            pass
        offline(nodes, "east")
        try:
            restarted.finish_drain()
        except ShardUnavailable as error:
            print("数据已齐但 east 不可用 ->", type(error).__name__)
        online(nodes, "east")
        print("确认成功，切换后节点:", restarted.finish_drain())

        print("== 摘盘后验证：不读旧副本、移走 drain 仍可读写 ==")
        offline(nodes, "east")
        try:
            business.get("k-00")
        except ShardUnavailable as error:
            print("新归属 east 离线 ->", type(error).__name__, "（不回退 drain 旧副本）")
        online(nodes, "east")
        offline(nodes, "drain")
        reopened = ShardMap(nodes, state_path=state_path)
        for key in ("k-00", "a-11", "k-02", "k-01"):
            print(f"{key} ->", reopened.get(key))
        print("健康片缺键:", reopened.get("absent"), "；新写入归属:",
              reopened.put("k-02", b"third"))


if __name__ == "__main__":
    main()
