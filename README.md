# Rendezvous Shard Map

本地存储调用方为每个具名节点准备独立 SQLite 文件，用 `ShardMap` 路由键值读写。`owner(key)` 通过 rendezvous hashing 得出一个节点，映射顺序变化不会改变归属。`put` 只提交到归属分片并返回节点名，`get` 从同一分片读数据。文件内的节点身份须与路由配置一致。

健康分片缺键返回 `None`。归属文件不存在、身份错误或无法读取时抛出 `ShardUnavailable`，也不会隐式建库或换分片。拓扑在运行期间固定，所有调用方须使用一致配置。更换节点集合会影响部分键的归属，基线没有在线迁移、复制或自动故障转移。

## 受管摘盘（在线摘除一个旧节点）

给 `ShardMap` 传入调用方保管的 `state_path`（独立于各分片文件的本地 SQLite 路径）即进入受管模式。多个实例、甚至重开进程，只要使用同一组原始节点名及其规范化路径，就共享同一份摘盘状态；配置不一致会抛 `ValueError`。不带 `state_path` 的静态用法保持不变。

维护方三步操作：

1. `begin_drain(node)`：标记待摘节点。只支持一次摘盘，对同一节点重复调用是无副作用的重试。
2. `drain_step(limit)`：每批最多处理 `limit`（1–256，不接受布尔值）个待搬键，返回 `{key: "copied" | "blocked"}`。目标片离线或身份错误记 `blocked`，保留重试资格；源片不可访问抛 `ShardUnavailable`。候选探测是带 `LIMIT` 的有界查询，不会预取全部键。切换完成后合法批次返回 `{}`。
3. `finish_drain()`：确认全部待搬键已在新拓扑的正确目标上具备最新值，成功后返回切换后排序的节点名元组，并把路由原子切到去掉旧节点的集合。数据未齐抛 `DrainIncomplete`；数据已齐但保留节点不可用抛 `ShardUnavailable`。两种拒绝都不改变在线路由和已有进度；重复确认直接返回同一元组。

切换成功前，`owner`/`get`/`put` 始终按原 rendezvous 归属工作：数据即使已复制到目标，读写仍走旧片；新目标离线期间，对待摘片的成功写入仍返回旧节点名，其他实例与重开进程通过共享状态读到最新字节。切换成功后所有实例（包括早已打开的）立即按新集合路由；新归属片离线即抛 `ShardUnavailable`，不会回退读旧副本。受管模式下键限 256 个 UTF-8 字节、值限 64 KiB，超限抛 `ValueError`。

维护方何时继续推进：每批 `drain_step` 之后都可以安全继续业务；看到 `blocked` 说明目标片暂时不可用，文件恢复后重跑小批次即可。何时可以安全摘盘：只有 `finish_drain()` 成功返回元组之后，旧文件才能移走——在此之前移走会让原归属键报 `ShardUnavailable`。

### 最小用例（临时库可运行）

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from shard_map import ShardMap, DrainIncomplete, ShardUnavailable, initialize_node

with TemporaryDirectory() as directory:
    root = Path(directory)
    nodes = {name: root / f"{name}.db" for name in ("drain", "east", "west")}
    for name, path in nodes.items():
        initialize_node(path, name)

    # state_path 由调用方保管，与分片文件不同
    business = ShardMap(nodes, state_path=root / "drain-state.db")
    business.put("k-00", b"old")          # 原归属 drain

    business.begin_drain("drain")        # 维护方：开始摘盘
    while business.drain_step(64):       # 小批搬运，blocked 的键恢复后重试
        pass
    try:
        remaining = business.finish_drain()   # 安全确认
    except DrainIncomplete:
        ...  # 还有键没到位，继续 drain_step
    print(remaining)                     # ('east', 'west')

    # 确认成功后才能移走旧文件；此后路由不再使用它
    nodes["drain"].rename(root / "drain.offline")
    print(business.owner("k-00"), business.get("k-00"))  # east b'old'
```

完整叙事版（含离线、改写、重开、确认拒绝类型）见 `drain_demo.py`。

Python 3.9+，仅标准库，无需安装依赖。

```sh
python3 -m unittest -v
python3 demo.py
python3 drain_demo.py
```

演示通过新实例读到 `release-6`，移走该键的归属分片后明确报 `ShardUnavailable`。
