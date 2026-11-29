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

## 对象池：共享对象回收与写入配额

受管盘组另外提供一套与普通键值分开的对象命名空间，用来承载多版本配置产物：一套产物由不可变对象组成，多个版本可引用同一份正文，对象只存一份。对象正文放在按对象 ID 用同一 rendezvous 规则选出的活动归属片内，每对象一份；根、引用计数与回收元数据放在受管状态库。对象和键值互不影响：`put`/`get`/`put_batch`、提交号、镜像基线与增量仍只处理普通键值，已有库无需搬迁。

- `enable_objects(capacity_bytes)`：启用对象池并返回 `None`。容量是 1–6,553,600,000 字节的整数（不接受布尔值），相同容量重复启用无副作用，容量不同抛 `ValueError`。配额按当前库内全部对象正文的字节总和计，包含尚未挂根、正在回收和暂时读不到的对象；共享对象只占一份。
- `put_object(value, children=())`：登记至多 64 KiB 的 `bytes` 正文和它引用的 0–4 个已有对象，返回小写 SHA-256 对象 ID（`\x00\x00` + 4 字节大端长度 + 正文 + 1 字节引用数 + 按 ID 排序后各 32 字节引用）。引用用列表或元组传入，元素互不重复、次序无关。相同对象仍在库时重试返回原 ID，不重写正文、不再扣额度。超出字节或 100,000 个对象上限抛 `ObjectCapacityExceeded` 且不登记；目标片不可写抛 `ShardUnavailable` 且不消耗额度。仅引用一时离线的已有对象仍可登记。
- `set_root(name, object_id)` / `get_root(name)`：发布或改挂 1–64 个 UTF-8 字节的具名根（每组至多 256 个），`object_id=None` 撤根（本来没有也成功）。挂根目标必须是库内现有对象；发布只更新引用计数，不扫描全部对象或遍历依赖链。
- `get_object(object_id)`：返回 `(value, children)`，`children` 按 ID 排序；未登记的合法 ID 返回 `None`；已登记对象的归属片不可读、身份不符或缺正文抛 `ShardUnavailable`（不得把暂时读不到当成已回收）。
- `object_stats()`：返回 `{"used_bytes", "capacity_bytes", "objects"}`。上传准入用实际释放的额度，而不是回收计划里的字节。

分批回收 `reclaim_objects(limit)`（`limit` 为 1–64 的整数，不接受布尔值）返回 `{"work": n, "removed": [(object_id, size), ...], "blocked": [object_id, ...], "pending": bool}`。一个工作单位只取一个对象的元数据并做至多 4 个直接出边检查加有界索引查询，读取根目标也从对象计一个单位；每批至多 `limit` 个单位，绝不先全量扫描再截短。每个调用结束时，每个具名根的目标与每个仍登记对象引用的子对象都仍登记；只删除当前根不可达的对象。归属片暂时不可写时把对象记入 `blocked`，其正文仍占额度、其引用的子对象也不会被提前删除；一次失败不挡住无关联对象。只有真正删掉正文并撤销登记后，才在 `removed` 报告 ID 与释放字节，且不重复释放。

给正预算并持续调用时，健康片上可独立回收的对象最终都能删掉，即使另一个分片仍离线；阻塞片恢复后剩余回收继续，直至 `pending=False`。两批之间重新把根挂到仍登记的对象，下一批按新根保护它及依赖，即使此前报告其阻塞。上传、撤根、重新挂根也均只用有界操作，不代替回收做全量扫描。

摘盘与对象池互斥：对象池仍登记任何对象时 `begin_drain` 抛 `ValueError`；摘盘进行中启用或使用对象池（含 `enable_objects`）也抛 `ValueError`。空池不妨碍摘盘，摘盘完成后对象池可继续使用。静态实例（无 `state_path`）调用全部对象接口抛 `ValueError`。所有受管调用串行运行，可在调用之间换实例、重开进程或移走并恢复同一分片文件；结果与配额在重开后仍有效。

### 对象池示例（临时库可运行）

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from shard_map import (ObjectCapacityExceeded, ShardMap,
                       ShardUnavailable, initialize_node)

with TemporaryDirectory() as directory:
    root = Path(directory)
    nodes = {name: root / f"{name}.db" for name in ("east", "west")}
    for name, path in nodes.items():
        initialize_node(path, name)
    router = ShardMap(nodes, state_path=root / "state.db")
    router.enable_objects(30)                  # 总配额 30 字节

    shared = router.put_object(b"shared")      # 共享 6 字节
    child = router.put_object(b"leaf")         # 独占 4 字节
    parent = router.put_object(b"parent", (shared, child))  # 引用两个子对象
    router.set_root("release", parent)         # 发布一套产物

    try:
        router.put_object(b"x" * 20)           # 16 + 20 > 30，超配额
    except ObjectCapacityExceeded:
        pass                                   # 不登记、不扣额度

    # 下线并回收：先撤根，再小批处理
    router.set_root("release", None)
    while True:
        report = router.reclaim_objects(1)     # 每批至多 1 个工作单位
        if not report["pending"]:
            break
        # report["blocked"] 里的对象在分片恢复后重试
    print(router.object_stats())               # {'used_bytes': 0, ...}

    # 重试上传：相同正文与引用只占一份配额
    body = b"config-v2"
    first = router.put_object(body)
    assert router.put_object(body) == first

    # 分片离线：读取该片上的对象抛 ShardUnavailable，恢复后按原参数重试即可
    owner = router.owner(first)
    nodes[owner].rename(root / f"{owner}.offline")
    try:
        router.get_object(first)
    except ShardUnavailable:
        pass
    (root / f"{owner}.offline").rename(nodes[owner])
    assert router.get_object(first) == (body, ())
```

完整叙事版（离线时实际删除/阻塞/占用字节、改挂根前后的准入对照、两份盘组）见 `object_demo.py`。

Python 3.9+，仅标准库，无需安装依赖。

```sh
python3 -m unittest -v
python3 demo.py
python3 drain_demo.py
python3 mirror_demo.py
python3 object_demo.py
```

演示通过新实例读到 `release-6`，移走该键的归属分片后明确报 `ShardUnavailable`。
