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

## 跨池安装发布（制品库 → 上线环境）

制品库和上线环境各是一组已启用对象池的受管盘组，状态库与节点文件互不重合。`target.install_release(source, source_root, target_root)` 把 `source` 里 `source_root` 指向的整套发布原子替换到上线环境的 `target_root`（现有根或可新建的根名），成功返回安装后的根对象 ID。两池都未在摘盘，沿用各自的活动拓扑；目标活动节点须为 2–8 个，目标状态库与参与写入的分片使用 SQLite 磁盘回滚日志。新发布与被替换的旧发布各最多涉及 4,096 个不同对象。

- 确定范围：沿源根递归纳入全部引用对象（同一 ID 只纳入一次），只按受影响的根与引用判断影响范围，不扫描两个池的全部正文，无关分片不可访问不妨碍安装。根参数、调用模式、文件路径重合、不存在的源根、根数越限或闭包越限均抛 `ValueError`。
- 正文复用与校验：目标已登记且归属片实际正文与源对象的长度及内容 ID（原正文加排序后的直接子 ID 计算，空正文有效）相符时直接复用，不再读取源片；目标未登记、缺正文或内容不符时，从源归属片取正文并用同样规则校验，再在目标归属片写入或修正。拿不到可信正文、必须访问的节点不可用、身份不符或 SQLite 拒绝写入均抛 `ShardUnavailable`。修正已登记对象不新增计费、不重复计算引用；安装不改变任何源根、源对象和源配额。
- 容量与切换：只释放被替换的旧 `target_root` 闭包中不在新闭包里、且随撤根失去最后引用的对象；其他具名根和仍登记对象的直接引用都保留（即使引用者未挂根），闭包外对象不能用来腾空间。按应删除对象与实际新增对象的登记大小和数量核算切换后用量，参数和闭包有效后任一额度不够即抛 `ObjectCapacityExceeded`（无须访问正文）；应释放的目标分片无法删除按 `ShardUnavailable` 拒绝，不提前兑现这部分容量。
- 原子性：切换后的根、新对象及其正文、旧对象的删除、其他根的可读性、引用计数和配额在一个跨状态库与参与分片的 SQLite 事务中一起成立。普通失败返回时前后一致；安装进程意外退出后，目标文件恢复可读写时仅重开目标就能使用完整的旧发布或完整的新发布（恢复不依赖源池），并能重新安装；不残留未登记的新正文，已登记对象不失去原可读正文。重复安装同一个仍完整的发布不重复登记、不扣配额、不附加引用。普通键值、提交编号、已有镜像和条带保护不参与对象发布，原接口行为照旧。

### 最小安装示例（临时库可运行）

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from shard_map import (ObjectCapacityExceeded, ShardMap,
                       ShardUnavailable, initialize_node)

with TemporaryDirectory() as directory:
    root = Path(directory)
    (root / "repo").mkdir()
    (root / "live").mkdir()
    repo_nodes = {name: root / "repo" / f"{name}.db"
                  for name in ("source-east", "source-west")}
    live_nodes = {name: root / "live" / f"{name}.db" for name in ("east", "west")}
    for name, path in {**repo_nodes, **live_nodes}.items():
        initialize_node(path, name)
    repo = ShardMap(repo_nodes, state_path=root / "repo" / "state.db")
    live = ShardMap(live_nodes, state_path=root / "live" / "state.db")
    repo.enable_objects(1_000_000)
    live.enable_objects(64)                    # 上线环境只剩少量容量

    payload = repo.put_object(b"payload-v2")
    manifest = repo.put_object(b"manifest-v2", (payload,))
    repo.set_root("release", manifest)

    try:
        root_id = live.install_release(repo, "release", "live")
    except ObjectCapacityExceeded:
        ...  # 容量不足：旧根独占空间不够腾，撤下不再需要的根后重试同一调用
    except ShardUnavailable:
        ...  # 分片不可用或拿不到可信正文：修复后用同一调用重试，前后状态一致
    print(live.get_object(live.get_root("live")))
```

容量不足：`ObjectCapacityExceeded` 在访问任何正文之前抛出，两个池都不变；撤下不再需要的根（或回收闭包外可回收对象）释放额度后重试同一调用即可。分片不可用：`ShardUnavailable` 表示需要的节点离线、身份不符、拿不到可信正文或写入被拒，修复分片后重试。安装进程重启或崩溃：重开目标（不需要源池）即见完整旧发布或完整新发布，直接重试同一调用；重复安装同一个仍完整的发布是无副作用的重试。完整叙事版（live/hold 对照、共享正文损坏修正、触发器拒写与子进程中途退出后的重开核对）见 `install_demo.py`。

## 单分片故障保护（条带）

受管盘组可以把恰好三个普通键登记为一个保护条带：三个键必须已经存在、分别归属三个不同的活动节点。登记后业务字节仍只存于原归属片，受管状态库的 `stripe_` 前缀新表额外保存一份逐字节异或校验和与各成员的长度、SHA-256 摘要；任一分片暂时离线或盘上字节损坏时，读取方仍能用另外两片已验证原值恢复出最后一次成功提交的确切字节。登记与撤销都不是业务提交，不产生提交号。

- `protect_stripe(stripe_id, keys, width)`：登记条带并返回 `None`。`stripe_id` 为 1–64 个 UTF-8 字节的非空字符串；`keys` 用列表或元组传入恰好三个不同的普通键（顺序无关，各不超 256 个 UTF-8 字节）；`width` 为 1–65,536 的整数（不接受布尔值），是每个成员以后可写入的最大字节长度，空字节有效。登记时各归属片须可读且身份正确，三个原值都不得超过 `width`。同 ID、同成员集合、同 `width` 的重试无副作用且不再访问分片；同 ID 不同定义、成员重叠（一个键至多属于一个条带）、成员不在三个不同的活动节点、健康分片缺成员键、超过 1,024 个条带上限或参数非法均抛 `ValueError`；登记时分片读不了或身份有误抛 `ShardUnavailable`，失败不留任何成员关系。
- `drop_stripe(stripe_id)`：仅在三个原归属片都能直接读出最后一次提交的正确值时撤销并清理保护记录，返回 `None`；未知的合法 ID 返回 `None`；片不可读、身份不符、键缺失或值不正确抛 `ShardUnavailable` 且保护保留。静态实例调用这两个接口抛 `ValueError`。
- 空间核算：所有 `stripe_` 记录列值大小（`length(CAST(value AS BLOB))`，NULL 计 0）之和在每次调用结束时不超过 `sum(2 * width + 2048)`（对当前已登记条带求和）；SQLite 页开销与事务临时文件不计。
- 读取：受管 `get` 对受保护键只交付可验证为最后一次成功提交的字节；原片正确直接返回，原片不可读、身份有误、键缺失或字节不正确时用另外两片加校验和恢复（复核长度与摘要，不改变提交号，重开进程或换一片离线同样成立）；无法给出可信结果时抛 `StripeUnrecoverable`（`ShardUnavailable` 的子类）。健康的受保护键在另外两个成员都坏时仍可读；未保护键语义不变。
- 发布：`put`/`put_batch` 沿用原签名、返回值与提交规则。受保护预期键按同一逻辑值比较——原片暂时读不到不等于不存在，可恢复就能作条件；待更新键的原归属片必须可写、身份正确，离线成员即使能恢复也不能改写到别处。被写入条带在改动前已有两个或三个无法验证的成员、或任一受保护预期键不可恢复时抛 `StripeUnrecoverable`（禁止用一次成功写入掩盖第二个坏成员）；已有一个可恢复的坏成员且更新目标可写时允许条件发布。受保护键的新值超过 `width` 抛 `ValueError`。每次成功提交的原分片字节、保护记录与镜像可见提交在同一状态库事务中推进；任何一片或提交记录被拒绝都抛 `ShardUnavailable` 并整体回到失败前状态。
- 镜像：开始镜像仍要求所有活动分片可读且身份正确；分片可访问但受保护成员缺失或字节损坏时，新基线写入恢复出的正确值；有成员不可恢复时拒绝打开且不占名额。已打开的镜像仍按原基础版本与成功提交交付。
- 摘盘互斥：摘盘进行中不能登记条带，存在保护条带时不能开始摘盘（均抛 `ValueError`）；条带全部撤销后可照常摘盘，也可以在摘盘完成后的活动拓扑上重新登记。

### 条带保护最小用例（临时库可运行）

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from shard_map import (BatchConflict, ShardMap, ShardUnavailable,
                       StripeUnrecoverable, initialize_node)

def key_on(router, node):
    index = 0
    while True:
        key = f"cfg/{node}/{index}"
        if router.owner(key) == node:
            return key
        index += 1

with TemporaryDirectory() as directory:
    root = Path(directory)
    nodes = {name: root / f"{name}.db" for name in ("east", "west", "north")}
    for name, path in nodes.items():
        initialize_node(path, name)
    router = ShardMap(nodes, state_path=root / "state.db")

    # 三个成员键分别落在三个活动节点上，各写 4096 字节初值并登记条带
    keys = {name: key_on(router, name) for name in nodes}
    initial = {name: (name.encode() * 4096)[:4096] for name in nodes}
    for name, key in keys.items():
        router.put(key, initial[name])             # 各 4096 字节
    router.protect_stripe("cfg", list(keys.values()), 4096)

    # 降级发布：east 离线，仍可用恢复出的原值作预期，改写健康的 west 成员
    nodes["east"].rename(root / "east.offline")
    east_key, west_key, north_key = keys["east"], keys["west"], keys["north"]
    rev = router.put_batch({east_key: initial["east"]}, {west_key: b"w2" * 2048})
    assert router.get(east_key) == initial["east"]  # 从 west/north 恢复
    try:
        router.put_batch({east_key: None}, {west_key: b"x"})
    except BatchConflict:
        ...  # 逻辑值仍在：暂时读不到原文件不等于不存在

    # 双成员故障：west 也离线后，坏成员读取与条带写入都抛 StripeUnrecoverable，
    # 但健康的 north 成员仍可读
    nodes["west"].rename(root / "west.offline")
    for call in (lambda: router.get(east_key), lambda: router.put(north_key, b"n2")):
        try:
            call()
        except StripeUnrecoverable:
            pass
    assert router.get(north_key) == initial["north"]

    # 安全撤销：先恢复分片文件，三片都能直接读出正确值后才允许 drop
    (root / "east.offline").rename(nodes["east"])
    (root / "west.offline").rename(nodes["west"])
    router.drop_stripe("cfg")
    router.begin_drain("north")                    # 撤销后恢复计划内摘盘能力
    while router.drain_step(64):
        pass
    print(router.finish_drain())                   # ('east', 'west')
```

完整叙事版（健康/故障对照、状态库拒绝提交、换片离线、双成员故障与占用核算）见 `stripe_demo.py`。

## 带容量约束的前缀变更订阅（change feed）

受管盘组可以为待交付的变更开启一份保留容量：发布方给每次成功提交中每个键的新值计 `1 + len(key.encode("utf-8")) + len(value)` 字节（空值也有开销），只保留仍有具名订阅或在组镜像需要的 `(revision, key)` 载荷；同一提交内一个键即使被多个订阅或镜像需要也只存一份、只计一次。接入方按 UTF-8 原始字节前缀订阅，离线处理后重开仍能读到未确认的整批相关更新，确认后空间立即释放。未启用本功能的实例行为与原来完全一致，普通 `put`/`put_batch`、摘盘、条带保护与对象池的接口语义不变。

- `enable_change_feed(capacity_bytes)`：在受管实例上启用，容量为 1–16,777,216 的整数（不接受布尔值），返回 `None`。第一次启用前必须先关闭仍占名额的旧镜像，启用后可再正常打开镜像。相同容量重复启用无副作用，更换容量抛 `ValueError`。已有盘组可原地启用，原键值、配置身份和下一提交号保留；启用前的提交不再交付、不占额度，也不会作为持久历史载荷留在 `commits` 表中。
- `open_change_feed(name, prefix)`：登记具名订阅并返回不透明 token。`name` 为 1–64 个 UTF-8 字节的非空字符串，`prefix` 为至多 256 个 UTF-8 字节的字符串，按原始 UTF-8 前缀匹配，空前缀匹配全部键。同组至多 8 个同时有效的订阅；同名同前缀重试返回原 token 并保留全部确认进度，同名换前缀抛 `ValueError`。新订阅只接收登记之后的成功提交，即使别的订阅仍保留更旧的匹配更新。
- `read_change_feed(token, limit)`：从该订阅最早未确认的匹配提交起，按提交号递增返回 `[(revision, updates), ...]`，`limit` 为 1–64 的整数（不接受布尔值）。每条 `updates` 是该次提交中匹配前缀的全部键值，可跨分片但只出现在同一条记录；预期键、无匹配提交和失败提交不交付，无匹配提交不占 `limit`。读取不确认，未确认内容可重复读取，且只读状态库、不需要访问原分片。
- `ack_change_feed(token, revision)`：确认该订阅最早尚未确认的匹配提交，返回 `None`。`revision` 为非负整数（不接受布尔值）。重试该订阅最后一次成功确认无副作用；不能越过仍待确认的匹配提交，也不能确认只属于其他订阅的提交，提交号有缺口时可直接确认下一条匹配提交。
- `close_change_feed(token)`：关闭订阅、撤销其尚有的交付要求并释放名额，返回 `None`。旧 token 立即失效；重新登记同名订阅得到新 token 和新的起点。
- `change_feed_stats()`：返回 `{"used_bytes", "capacity_bytes", "entries"}`，其中 `entries` 是实际保留的不同 `(revision, key)` 数量。

容量与发布：写入通过原有的参数、预期与业务上限检查后，才按“若本次成功结束”的精确需求计算保留量——包括同一提交会使其过量的未封存镜像（它的交付要求随之撤销、占用释放），但已封存镜像的要求不能被过量规则撤销。结果超过容量时抛 `ChangeFeedFull`（从 `shard_map.py` 导出）并拒绝整次写入；容量拒绝、预期冲突与 SQLite 写入失败都不改变业务字节、提交号、待投递记录、镜像资格或摘盘/条带状态。没有任何交付要求的变更即时释放，不会留在 `commits` 或其他存储里。镜像仍按原契约接收全组增量（含不匹配任何订阅的键）；`close_mirror` 只释放该镜像自己的要求，订阅欠的载荷继续保留。分页、确认与发布都只走有界索引查询，受影响范围限于本次提交的键或相关订阅/镜像，不逐条扫描他人的待确认历史。静态实例、未启用实例、非法参数、无效或已关闭 token、非法确认均抛 `ValueError`。

### 订阅读取/确认与容量拒绝示例（临时库可运行）

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from shard_map import ShardMap, ChangeFeedFull, initialize_node

with TemporaryDirectory() as directory:
    root = Path(directory)
    nodes = {name: root / f"{name}.db" for name in ("east", "west")}
    for name, path in nodes.items():
        initialize_node(path, name)
    publisher = ShardMap(nodes, state_path=root / "state.db")
    publisher.enable_change_feed(26)          # 全组保留容量 26 字节

    # 两个接入方按前缀登记：wide 收 cfg/ 全部，narrow 只收 cfg/a
    wide = publisher.open_change_feed("wide", "cfg/")
    narrow = publisher.open_change_feed("narrow", "cfg/a")
    mirror, _ = publisher.begin_mirror(1)     # 运维侧仍可保留全组镜像
    publisher.put_batch({}, {"cfg/a": b"AAA", "cfg/b": b"BB", "misc": b"x"})
    publisher.seal_mirror(mirror)             # 封存后镜像必须完整保留提交 0

    # 接入方离线重开后，从状态库分页读取自己负责的前缀，读取不需要原分片
    subscriber = ShardMap(nodes, state_path=root / "state.db")
    while True:
        page = subscriber.read_change_feed(wide, 64)
        if not page:
            break
        for revision, updates in page:
            for key, value in updates.items():
                ...  # 接入方处理这批匹配前缀的更新
            subscriber.ack_change_feed(wide, revision)  # 处理完逐提交确认

    # 发布方处理容量拒绝：封存镜像与 narrow 仍需要旧载荷，整次写入被拒且业务
    # 数据不改动；镜像交接完成后 close_mirror 释放其要求，重试同一调用即可成功
    try:
        publisher.put_batch({}, {"cfg/c": b"CCCCCCCC"})  # 需再留 14 字节
    except ChangeFeedFull:
        publisher.close_mirror(mirror)
        publisher.put_batch({}, {"cfg/c": b"CCCCCCCC"})
    print(publisher.change_feed_stats())
```

完整叙事版（wide 确认如何改变同一次发布的成败与用量、封存/未封存镜像实际交付的键、冲突与拒写后重开续读）见 `change_feed_demo.py`。

Python 3.9+，仅标准库，无需安装依赖。

```sh
python3 -m unittest -v
python3 demo.py
python3 drain_demo.py
python3 mirror_demo.py
python3 object_demo.py
python3 install_demo.py
python3 stripe_demo.py
python3 change_feed_demo.py
```

演示通过新实例读到 `release-6`，移走该键的归属分片后明确报 `ShardUnavailable`。
