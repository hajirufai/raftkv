"""Configuration for RaftKV nodes."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


@dataclass
class RaftConfig:
    """Raft consensus configuration."""

    node_id: str = "node-1"
    host: str = "0.0.0.0"
    port: int = 8001
    peers: list[str] = field(default_factory=list)  # ["host:port", ...]

    # Election timeouts (ms)
    election_timeout_min: int = 1500
    election_timeout_max: int = 3000

    # Heartbeat interval (ms)
    heartbeat_interval: int = 500

    # RPC timeout (seconds)
    rpc_timeout: float = 2.0

    # Persistence
    data_dir: str = "./data"
    wal_enabled: bool = True
    snapshot_interval: int = 100  # Snapshot after this many committed entries

    # Logging
    log_level: str = "INFO"

    @classmethod
    def from_env(cls) -> "RaftConfig":
        """Create config from environment variables."""
        peers_str = os.environ.get("RAFTKV_PEERS", "")
        peers = [p.strip() for p in peers_str.split(",") if p.strip()]
        return cls(
            node_id=os.environ.get("RAFTKV_NODE_ID", "node-1"),
            host=os.environ.get("RAFTKV_HOST", "0.0.0.0"),
            port=int(os.environ.get("RAFTKV_PORT", "8001")),
            peers=peers,
            data_dir=os.environ.get("RAFTKV_DATA_DIR", "./data"),
        )

    @property
    def address(self) -> str:
        return f"{self.host}:{self.port}"

    @property
    def peer_addresses(self) -> list[str]:
        return list(self.peers)

    @property
    def cluster_size(self) -> int:
        return len(self.peers) + 1

    @property
    def majority(self) -> int:
        return (self.cluster_size // 2) + 1
