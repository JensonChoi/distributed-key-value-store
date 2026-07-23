from __future__ import annotations

import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True, slots=True)
class TimingConfig:
    heartbeat_ms: int = 100
    election_min_ms: int = 500
    election_max_ms: int = 900
    rpc_timeout_ms: int = 300
    operation_timeout_ms: int = 5_000

    def validate(self) -> None:
        if not 0 < self.heartbeat_ms < self.election_min_ms < self.election_max_ms:
            raise ValueError("timings must satisfy heartbeat < election_min < election_max")


@dataclass(frozen=True, slots=True)
class StorageConfig:
    root: Path
    snapshot_entries: int = 10_000
    snapshot_bytes: int = 64 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class NodeAddress:
    node_id: str
    url: str


@dataclass(frozen=True, slots=True)
class ClusterConfig:
    cluster_id: str
    node_id: str
    listen_host: str
    listen_port: int
    nodes: dict[str, str]
    shards: dict[int, tuple[str, ...]]
    storage: StorageConfig
    timing: TimingConfig
    test_mode: bool = False

    @property
    def shard_count(self) -> int:
        return len(self.shards)

    def validate(self) -> None:
        if not self.cluster_id or not self.node_id:
            raise ValueError("cluster_id and node_id are required")
        if self.node_id not in self.nodes:
            raise ValueError(f"node {self.node_id!r} is not in [nodes]")
        if sorted(self.shards) != list(range(len(self.shards))):
            raise ValueError("shard ids must be contiguous and start at zero")
        for shard_id, voters in self.shards.items():
            if not voters:
                raise ValueError(f"shard {shard_id} has no voters")
            unknown = set(voters) - self.nodes.keys()
            if unknown:
                raise ValueError(f"shard {shard_id} contains unknown nodes: {sorted(unknown)}")
        self.timing.validate()


def _table(raw: dict[str, Any], key: str) -> dict[str, Any]:
    value = raw.get(key, {})
    if not isinstance(value, dict):
        raise ValueError(f"[{key}] must be a TOML table")
    return value


def load_config(path: Path, node_id: str | None = None) -> ClusterConfig:
    with path.open("rb") as handle:
        raw = tomllib.load(handle)

    cluster = _table(raw, "cluster")
    node_table = _table(raw, "node")
    storage = _table(raw, "storage")
    timing = _table(raw, "timing")
    nodes_raw = _table(raw, "nodes")
    shards_raw = _table(raw, "shards")

    selected_node = node_id or str(node_table.get("id", ""))
    url = str(nodes_raw.get(selected_node, ""))
    if not url:
        raise ValueError(f"missing URL for node {selected_node!r}")
    from urllib.parse import urlparse

    parsed = urlparse(url)
    config = ClusterConfig(
        cluster_id=str(cluster.get("id", "")),
        node_id=selected_node,
        listen_host=str(node_table.get("listen_host", parsed.hostname or "127.0.0.1")),
        listen_port=int(node_table.get("listen_port", parsed.port or 8000)),
        nodes={str(k): str(v).rstrip("/") for k, v in nodes_raw.items()},
        shards={
            int(k): tuple(str(member) for member in value)
            for k, value in shards_raw.items()
            if isinstance(value, list)
        },
        storage=StorageConfig(
            root=Path(str(storage.get("root", "data"))) / selected_node,
            snapshot_entries=int(storage.get("snapshot_entries", 10_000)),
            snapshot_bytes=int(storage.get("snapshot_bytes", 64 * 1024 * 1024)),
        ),
        timing=TimingConfig(
            heartbeat_ms=int(timing.get("heartbeat_ms", 100)),
            election_min_ms=int(timing.get("election_min_ms", 500)),
            election_max_ms=int(timing.get("election_max_ms", 900)),
            rpc_timeout_ms=int(timing.get("rpc_timeout_ms", 300)),
            operation_timeout_ms=int(timing.get("operation_timeout_ms", 5_000)),
        ),
        test_mode=bool(node_table.get("test_mode", False)),
    )
    config.validate()
    return config
