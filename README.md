# 🗳️ RaftKV — Distributed Key-Value Store with Raft Consensus

[![CI](https://github.com/hajirufai/raftkv/actions/workflows/ci.yml/badge.svg)](https://github.com/hajirufai/raftkv/actions)
[![Python 3.11+](https://img.shields.io/badge/python-3.11+-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

> 🌐 **Live Demo:** [https://hajirufai.github.io/raftkv/](https://hajirufai.github.io/raftkv/)

A production-quality distributed key-value store built from scratch in Python, using the **Raft consensus algorithm** for strong consistency across a cluster of nodes. Think "mini etcd" — leader election, log replication, and a fault-tolerant replicated state machine, all without external dependencies like ZooKeeper.

## ✨ Features

- **Raft Consensus** — Term-based leader election with randomized timeouts
- **Log Replication** — Append-only log with conflict detection and resolution
- **Strong Consistency** — Linearizable reads and writes through the leader
- **Write-Ahead Log** — Durable persistence with crash recovery
- **State Snapshots** — Log compaction to prevent unbounded growth
- **HTTP API** — RESTful client API + Raft RPC endpoints
- **Rich CLI** — Interactive terminal interface with status tables and benchmarks
- **Python Client** — Async client library with automatic leader discovery
- **Docker Support** — One-command 3-node cluster with docker-compose
- **157+ Tests** — Comprehensive unit, integration, and multi-node cluster tests

## 🏗️ Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                        Client Request                        │
│                   PUT /kv/name {"value":"Raft"}              │
└──────────────────────┬───────────────────────────────────────┘
                       │
                       ▼
┌──────────────────────────────────────────────────────────────┐
│                    LEADER (Node 1)                            │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐    │
│  │  HTTP     │→ │  Raft    │→ │  Log     │→ │  State   │    │
│  │  Server   │  │  Engine  │  │  (WAL)   │  │  Machine │    │
│  └──────────┘  └────┬─────┘  └──────────┘  │  (KV)    │    │
│                     │                        └──────────┘    │
└─────────────────────┼────────────────────────────────────────┘
                      │ AppendEntries RPC
          ┌───────────┼───────────┐
          ▼                       ▼
┌─────────────────┐   ┌─────────────────┐
│  FOLLOWER       │   │  FOLLOWER       │
│  (Node 2)       │   │  (Node 3)       │
│  Replicate log  │   │  Replicate log  │
│  Apply to KV    │   │  Apply to KV    │
└─────────────────┘   └─────────────────┘
```

### Raft State Machine

```
                    ┌─────────────────────┐
                    │                     │
   election         ▼     wins election   │  discovers
   timeout   ┌──────────┐  (majority)     │  higher term
     ┌──────→│ CANDIDATE ├───────────┐    │
     │       └─────┬────┘           │    │
     │             │                 ▼    │
┌────┴─────┐       │          ┌──────────┐│
│ FOLLOWER │◄──────┘          │  LEADER  ├┘
│          │◄─────────────────┤          │
└──────────┘  discovers       └──────────┘
              higher term
```

## 🚀 Quick Start

### Installation

```bash
git clone https://github.com/hajirufai/raftkv.git
cd raftkv
pip install -e .
```

### Single Node

```bash
raftkv start --node-id node-1 --port 8001
```

### 3-Node Cluster

**Terminal 1:**
```bash
raftkv start --node-id node-1 --port 8001 --peers "localhost:8002,localhost:8003"
```

**Terminal 2:**
```bash
raftkv start --node-id node-2 --port 8002 --peers "localhost:8001,localhost:8003"
```

**Terminal 3:**
```bash
raftkv start --node-id node-3 --port 8003 --peers "localhost:8001,localhost:8002"
```

### Docker Compose

```bash
docker-compose up --build
```

This starts a 3-node cluster on ports 8001, 8002, and 8003.

## 💻 Usage

### CLI

```bash
# Store a value
raftkv put name "RaftKV" --node http://localhost:8001

# Read a value
raftkv get name --node http://localhost:8001

# Delete a key
raftkv delete name --node http://localhost:8001

# List all keys
raftkv list --node http://localhost:8001

# Check node status
raftkv status --node http://localhost:8001

# View cluster info
raftkv cluster --node http://localhost:8001

# Run benchmark
raftkv bench --node http://localhost:8001 --ops 100
```

### HTTP API

```bash
# Store a value
curl -X PUT http://localhost:8001/kv/name -H 'Content-Type: application/json' \
     -d '{"value": "RaftKV"}'

# Read a value
curl http://localhost:8001/kv/name

# Delete a key
curl -X DELETE http://localhost:8001/kv/name

# List all keys
curl http://localhost:8001/kv

# Check cluster status
curl http://localhost:8001/cluster/status

# Health check
curl http://localhost:8001/health
```

### Python Client

```python
import asyncio
from raftkv.client import RaftKVClient

async def main():
    async with RaftKVClient(["localhost:8001", "localhost:8002"]) as client:
        # Write
        await client.put("config.db_host", "postgres.internal")
        await client.put("config.db_port", "5432")

        # Read
        host = await client.get("config.db_host")
        print(f"DB Host: {host}")

        # List
        keys = await client.list_keys()
        print(f"Keys: {keys}")

        # Delete
        await client.delete("config.db_port")

        # Cluster status
        status = await client.status()
        print(f"Leader: {status['leader_id']}")

asyncio.run(main())
```

## 🧪 Testing

```bash
pip install -r requirements.txt
pytest tests/ -v
```

### Test Coverage

| Module | Tests | Description |
|--------|-------|-------------|
| `test_log.py` | 17 | Log operations, append, truncate, serialization |
| `test_store.py` | 16 | KV state machine, apply, snapshot, restore |
| `test_wal.py` | 11 | Write-ahead log, persistence, compaction |
| `test_consensus.py` | 16 | Leader election, voting, append entries |
| `test_rpc.py` | 10 | HTTP endpoint handlers |
| `test_integration.py` | 7 | Multi-node cluster operations |

## 📁 Project Structure

```
raftkv/
├── raftkv/
│   ├── __init__.py       # Package version
│   ├── config.py         # Node configuration
│   ├── log.py            # Raft log (append-only, entries)
│   ├── wal.py            # Write-ahead log persistence
│   ├── store.py          # KV state machine
│   ├── consensus.py      # Core Raft engine (election + replication)
│   ├── server.py         # HTTP server (API + RPC)
│   ├── client.py         # Python client library
│   └── cli.py            # Rich CLI
├── tests/                # 77+ tests
├── examples/             # Cluster demo, client usage
├── docker-compose.yml    # 3-node cluster setup
└── Dockerfile            # Container support
```

## 🔧 How It Works

### 1. Leader Election (Raft §5.2)
- Nodes start as **followers** with random election timeouts (1.5–3s)
- If a follower doesn't hear from a leader, it becomes a **candidate**
- Candidates request votes from peers; a majority wins the election
- The leader sends periodic heartbeats to maintain authority

### 2. Log Replication (Raft §5.3)
- All client writes go through the **leader**
- The leader appends the entry to its log and replicates via `AppendEntries` RPC
- Once a **majority** of nodes have the entry, it's **committed**
- Committed entries are applied to the key-value state machine

### 3. Safety (Raft §5.4)
- Only candidates with up-to-date logs can win elections
- Leaders only commit entries from their current term
- Term numbers prevent split-brain scenarios

### 4. Persistence
- **Write-ahead log**: Entries are persisted before acknowledging
- **State snapshots**: Periodic snapshots prevent unbounded log growth
- **Crash recovery**: Nodes restore state from WAL + snapshot on restart

## 🐳 Docker

### Build and run a single node:
```bash
docker build -t raftkv .
docker run -p 8001:8001 raftkv --node-id node-1 --port 8001
```

### Run a 3-node cluster:
```bash
docker-compose up --build
```

## 📊 API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/health` | Health check |
| `GET` | `/kv/{key}` | Read a value |
| `PUT` | `/kv/{key}` | Set a value |
| `DELETE` | `/kv/{key}` | Delete a key |
| `GET` | `/kv` | List all keys and values |
| `GET` | `/cluster/status` | Full cluster status |
| `GET` | `/cluster/leader` | Current leader info |
| `POST` | `/raft/vote` | RequestVote RPC (internal) |
| `POST` | `/raft/append` | AppendEntries RPC (internal) |
| `GET` | `/raft/status` | Node Raft state |

## 📚 References

- [Raft Paper](https://raft.github.io/raft.pdf) — *In Search of an Understandable Consensus Algorithm* (Ongaro & Ousterhout, 2014)
- [Raft Visualization](https://raft.github.io/) — Interactive Raft demonstration
- [etcd](https://etcd.io/) — Production Raft-based KV store that inspired this project

## 📄 License

MIT License — see [LICENSE](LICENSE) for details.

## 👤 Author

**Haji Rufai** — [GitHub](https://github.com/hajirufai) · [LinkedIn](https://www.linkedin.com/in/hajirufai/) · [dev.to](https://dev.to/hajirufai)
