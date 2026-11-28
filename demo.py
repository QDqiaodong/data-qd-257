from pathlib import Path
from tempfile import TemporaryDirectory

from shard_map import ShardMap, ShardUnavailable, initialize_node


def main():
    with TemporaryDirectory() as directory:
        nodes = {name: Path(directory) / f"{name}.db" for name in ("east", "west")}
        for name, path in nodes.items():
            initialize_node(path, name)
        router = ShardMap(nodes)
        owner = router.put("manifest", b"release-6")
        reopened = ShardMap(dict(reversed(tuple(nodes.items()))))
        result = reopened.get("manifest")
        assert result == b"release-6" and owner == reopened.owner("manifest")
        print(f"manifest → 分片 {owner}；新实例读到 {result.decode()}")
        nodes[owner].rename(nodes[owner].with_suffix(".offline"))
        try:
            reopened.get("manifest")
        except ShardUnavailable as error:
            assert owner in str(error)
            print(f"归属分片 {owner} 移走后 → {type(error).__name__}")
        else:
            raise AssertionError("missing owner was treated as a missing key")


if __name__ == "__main__":
    main()
