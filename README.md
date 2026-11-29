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

## 原子发布与在线镜像交接

受管盘组规模为 2–16 个原始节点、至多 100,000 个不同业务键；单键为非空字符串且不超过 256 个 UTF-8 字节，单值为不超过 64 KiB 的 `bytes`，超限抛 `ValueError`。受管模式下，发布方用 `put_batch(expected, updates)` 按调用开始时的同一活动拓扑，一次核对并提交一组改动（两映射键并集至多 8 个）。`expected` 的值是精确旧 `bytes`，或用 `None` 表示键必须不存在；空字节 `b""` 是合法的已有值。任一预期不符抛 `BatchConflict` 且不写入；所需分片不可读或拒绝写入抛 `ShardUnavailable`，已提交的分片会按提交前镜像回滚，业务值、镜像可见提交和摘盘进度都不会留下半批。非法参数抛 `ValueError`，整数参数不接受布尔值。

每次成功的受管 `put` 或 `put_batch` 形成一个组内连续提交号（从 0 开始，相同值写入也计数）；`put_batch` 返回提交号，`put` 仍返回归属节点名。提交记录保存在 `state_path`，普通 `ShardMap` 按同一活动拓扑可直接读到已提交字节。

镜像侧用四个接口完成“基线 + 增量”的续读交接，同一受管盘组一次只保留一个镜像：

1. `begin_mirror(change_budget)`：预算 1–128，返回不透明 `token` 与 `base_revision`（基线之后第一个提交号的前一编号，全新库为 -1）。基线是打开时全组逻辑键值的冻结副本，按 UTF-8 字节序存入状态库；摘盘期间已搬到目标但未接管的副本不会重复出现，也不会盖掉源值。活动分片不可读或身份不符抛 `ShardUnavailable`，且不占名额。
2. `snapshot_page(token, after_key, limit)`：`limit` 1–64，`after_key=None` 从头读，否则从严格大于该有效键处继续；满页返回满页，读尽返回 `[]`。基线被冻结后，线上再改写未拉取的键或插入新键都不影响分页，重开进程后用同一 token 继续读。
3. `seal_mirror(token)`：返回封存提交号并固定交接边界；封存后的线上写入和重复封存都不会推进它。封存后镜像不再消耗预算。
4. `changes_page(token, after_revision, limit)`：只在封存后可用，按提交号递增返回 `(revision, updates)`，整次提交（含 `put` 的单条）不会被拆到两页；只交付 `base_revision` 之后到封存号之间的记录。未封存读取增量抛 `ValueError`。

未封存时只有成功提交消耗预算：恰好达到预算仍可完整封存；下一次成功提交超过预算时业务写入照常成功，但镜像失去资格，此后用该 token 读基线、封存或读增量都抛 `MirrorExpired`。`close_mirror(token)` 释放名额与该镜像的基线数据（提交历史保留）。无效/已释放 token、名额已占用、静态实例调用新接口均抛 `ValueError`。

### 发布与镜像交接示例（临时库可运行）

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from shard_map import (ShardMap, BatchConflict, MirrorExpired,
                       ShardUnavailable, initialize_node)

with TemporaryDirectory() as directory:
    root = Path(directory)
    nodes = {name: root / f"{name}.db" for name in ("drain", "east", "west")}
    for name, path in nodes.items():
        initialize_node(path, name)
    publisher = ShardMap(nodes, state_path=root / "state.db")

    # 条件发布：expected 描述旧值，None 表示键必须不存在
    publisher.put_batch({}, {"config/manifest": b"v1", "config/payload": b""})
    try:
        publisher.put_batch({"config/payload": None},  # 实际已有空字节
                            {"config/manifest": b"v2"})
    except BatchConflict:
        ...  # 预期不符：整组不写入，提交号也不增加
    revision = publisher.put_batch(
        {"config/manifest": b"v1", "config/payload": b""},
        {"config/manifest": b"v2", "config/payload": b"data"})

    # 另一进程打开镜像：预算 2，分页拉冻结基线
    token, base_revision = ShardMap(
        nodes, state_path=root / "state.db").begin_mirror(2)
    baseline, after_key = {}, None
    while True:
        page = publisher.snapshot_page(token, after_key, 64)
        if not page:
            break
        baseline.update(page)
        after_key = page[-1][0]

    seal_revision = publisher.seal_mirror(token)
    # 按每页一个提交拉增量并回放到镜像库
    mirror = dict(baseline)
    cursor = base_revision
    while True:
        page = publisher.changes_page(token, cursor, 1)
        if not page:
            break
        for rev, updates in page:
            mirror.update(updates)       # 镜像侧按原始整批重放
        cursor = page[-1][0]
    assert seal_revision == revision
```

> 镜像过量的处理：未封存镜像在第 `budget + 1` 次成功提交后，业务写入仍然成功，但该 token 的任何读取/封存调用都抛 `MirrorExpired`；调用 `close_mirror(token)` 释放名额后重新 `begin_mirror`，新基线即包含最新线上值。分片不可用时 `put_batch` 抛 `ShardUnavailable` 并自动回滚已提交分片，调用方修复分片后用相同参数重试即可。完整端到端叙事（含 SQLite 写入拒绝、摘盘协同、重开续读、两份盘组预算对照）见 `mirror_demo.py`。

Python 3.9+，仅标准库，无需安装依赖。

```sh
python3 -m unittest -v
python3 demo.py
python3 drain_demo.py
python3 mirror_demo.py
```

演示通过新实例读到 `release-6`，移走该键的归属分片后明确报 `ShardUnavailable`。
