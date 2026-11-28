# Rendezvous Shard Map

本地存储调用方为每个具名节点准备独立 SQLite 文件，用 `ShardMap` 路由键值读写。`owner(key)` 通过 rendezvous hashing 得出一个节点，映射顺序变化不会改变归属。`put` 只提交到归属分片并返回节点名，`get` 从同一分片读数据。文件内的节点身份须与路由配置一致。

健康分片缺键返回 `None`。归属文件不存在、身份错误或无法读取时抛出 `ShardUnavailable`，也不会隐式建库或换分片。拓扑在运行期间固定，所有调用方须使用一致配置。更换节点集合会影响部分键的归属，基线没有在线迁移、复制或自动故障转移。

Python 3.9+，仅标准库，无需安装依赖。示例使用自制键值和临时数据库。

```sh
python3 -m unittest -v
python3 demo.py
```

演示通过新实例读到 `release-6`，移走该键的归属分片后明确报 `ShardUnavailable`。
