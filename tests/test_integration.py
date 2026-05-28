"""Integration tests — multi-node cluster operations."""

import asyncio
import pytest
from aiohttp import web

from raftkv.config import RaftConfig
from raftkv.consensus import RaftNode, NodeState
from raftkv.server import create_app


async def start_node_server(node: RaftNode, port: int) -> tuple[web.AppRunner, RaftNode]:
    """Start a node's HTTP server in the background."""
    app = create_app(node)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", port)
    await site.start()
    return runner, node


@pytest.fixture
async def three_node_cluster(tmp_dir):
    """Start a 3-node cluster and yield the nodes."""
    configs = []
    for i in range(1, 4):
        peers = [f"127.0.0.1:{7900 + j}" for j in range(1, 4) if j != i]
        config = RaftConfig(
            node_id=f"node-{i}",
            host="127.0.0.1",
            port=7900 + i,
            peers=peers,
            data_dir=f"{tmp_dir}/node-{i}",
            election_timeout_min=500,
            election_timeout_max=1500,
            heartbeat_interval=200,
        )
        configs.append(config)

    nodes = [RaftNode(c) for c in configs]
    runners = []

    for node in nodes:
        runner, _ = await start_node_server(node, node.config.port)
        runners.append(runner)

    yield nodes

    # Cleanup
    for node in nodes:
        await node.stop()
    for runner in runners:
        await runner.cleanup()


class TestClusterElection:
    @pytest.mark.asyncio
    async def test_leader_elected(self, three_node_cluster):
        """A 3-node cluster should elect a leader."""
        nodes = three_node_cluster

        # Wait for election (up to 10 seconds)
        leader = None
        for _ in range(100):
            for node in nodes:
                if node.state == NodeState.LEADER:
                    leader = node
                    break
            if leader:
                break
            await asyncio.sleep(0.1)

        assert leader is not None, "No leader elected within timeout"
        assert leader.current_term >= 1

    @pytest.mark.asyncio
    async def test_single_leader(self, three_node_cluster):
        """Only one node should be leader at a time."""
        nodes = three_node_cluster

        # Wait for stable leader
        for _ in range(100):
            leaders = [n for n in nodes if n.state == NodeState.LEADER]
            if len(leaders) == 1:
                break
            await asyncio.sleep(0.1)

        leaders = [n for n in nodes if n.state == NodeState.LEADER]
        assert len(leaders) == 1

    @pytest.mark.asyncio
    async def test_followers_know_leader(self, three_node_cluster):
        """Followers should know who the leader is."""
        nodes = three_node_cluster

        # Wait for stable state
        leader = None
        for _ in range(100):
            leaders = [n for n in nodes if n.state == NodeState.LEADER]
            if len(leaders) == 1:
                leader = leaders[0]
                break
            await asyncio.sleep(0.1)

        assert leader is not None
        # Give heartbeats time to propagate
        await asyncio.sleep(1.0)

        for node in nodes:
            if node.state != NodeState.LEADER:
                assert node.leader_id == leader.node_id


class TestClusterReplication:
    @pytest.mark.asyncio
    async def test_write_and_read(self, three_node_cluster):
        """Data written to leader should be readable."""
        nodes = three_node_cluster

        # Find leader
        leader = None
        for _ in range(100):
            for node in nodes:
                if node.state == NodeState.LEADER:
                    leader = node
                    break
            if leader:
                break
            await asyncio.sleep(0.1)

        assert leader is not None

        # Write
        success, msg = await leader.propose({"op": "put", "key": "test", "value": "hello"})
        assert success is True

        # Wait for apply
        await asyncio.sleep(0.5)

        # Read from leader
        value, is_leader = leader.read("test")
        assert is_leader is True
        assert value == "hello"

    @pytest.mark.asyncio
    async def test_data_replicated_to_followers(self, three_node_cluster):
        """Data should be replicated to followers."""
        nodes = three_node_cluster

        # Find leader
        leader = None
        for _ in range(100):
            for node in nodes:
                if node.state == NodeState.LEADER:
                    leader = node
                    break
            if leader:
                break
            await asyncio.sleep(0.1)

        assert leader is not None

        # Write
        await leader.propose({"op": "put", "key": "replicated", "value": "yes"})
        await asyncio.sleep(1.0)  # Allow replication + apply

        # All nodes should have the data in their store
        for node in nodes:
            assert node.store.get("replicated") == "yes", \
                f"Node {node.node_id} missing replicated data"

    @pytest.mark.asyncio
    async def test_multiple_writes(self, three_node_cluster):
        """Multiple writes should all be committed."""
        nodes = three_node_cluster

        leader = None
        for _ in range(100):
            for node in nodes:
                if node.state == NodeState.LEADER:
                    leader = node
                    break
            if leader:
                break
            await asyncio.sleep(0.1)

        assert leader is not None

        # Write 5 entries
        for i in range(5):
            success, _ = await leader.propose(
                {"op": "put", "key": f"multi-{i}", "value": f"val-{i}"}
            )
            assert success is True

        await asyncio.sleep(1.0)

        # Verify on leader
        assert leader.store.size >= 5
        for i in range(5):
            assert leader.store.get(f"multi-{i}") == f"val-{i}"

    @pytest.mark.asyncio
    async def test_not_leader_propose_rejected(self, three_node_cluster):
        """Proposing to a follower should fail."""
        nodes = three_node_cluster

        # Wait for leader to be elected
        for _ in range(100):
            if any(n.state == NodeState.LEADER for n in nodes):
                break
            await asyncio.sleep(0.1)

        # Find a follower
        follower = None
        for node in nodes:
            if node.state == NodeState.FOLLOWER:
                follower = node
                break

        assert follower is not None

        success, msg = await follower.propose({"op": "put", "key": "x", "value": "1"})
        assert success is False
        assert "Not leader" in msg or "No leader" in msg
