"""Tests for HTTP RPC handlers."""

import pytest
from aiohttp import web
from aiohttp.test_utils import AioHTTPTestCase, TestClient

from raftkv.config import RaftConfig
from raftkv.consensus import RaftNode, NodeState
from raftkv.server import create_app


@pytest.fixture
def single_node_config(tmp_dir):
    return RaftConfig(
        node_id="test-node",
        port=0,  # Will be assigned by test client
        peers=[],
        data_dir=tmp_dir,
        election_timeout_min=200,
        election_timeout_max=400,
        heartbeat_interval=100,
    )


@pytest.fixture
def node(single_node_config):
    return RaftNode(single_node_config)


@pytest.fixture
def app(node):
    return create_app(node)


@pytest.fixture
async def client(aiohttp_client, app):
    return await aiohttp_client(app)


class TestHealthEndpoint:
    @pytest.mark.asyncio
    async def test_health(self, client):
        resp = await client.get("/health")
        assert resp.status == 200
        data = await resp.json()
        assert data["status"] == "healthy"
        assert "node_id" in data


class TestRaftRPC:
    @pytest.mark.asyncio
    async def test_vote_request(self, client):
        resp = await client.post("/raft/vote", json={
            "term": 1,
            "candidate_id": "node-2",
            "last_log_index": 0,
            "last_log_term": 0,
        })
        assert resp.status == 200
        data = await resp.json()
        assert "vote_granted" in data
        assert "term" in data

    @pytest.mark.asyncio
    async def test_append_entries_heartbeat(self, client):
        resp = await client.post("/raft/append", json={
            "term": 1,
            "leader_id": "node-2",
            "prev_log_index": 0,
            "prev_log_term": 0,
            "entries": [],
            "leader_commit": 0,
        })
        assert resp.status == 200
        data = await resp.json()
        assert data["success"] is True

    @pytest.mark.asyncio
    async def test_raft_status(self, client):
        resp = await client.get("/raft/status")
        assert resp.status == 200
        data = await resp.json()
        assert "node_id" in data
        assert "state" in data
        assert "current_term" in data


class TestClusterEndpoints:
    @pytest.mark.asyncio
    async def test_cluster_status(self, client):
        resp = await client.get("/cluster/status")
        assert resp.status == 200
        data = await resp.json()
        assert "node_id" in data

    @pytest.mark.asyncio
    async def test_cluster_leader(self, client):
        resp = await client.get("/cluster/leader")
        assert resp.status == 200
        data = await resp.json()
        assert "leader_id" in data
        assert "is_leader" in data
        assert "current_term" in data


class TestKVEndpointsNotLeader:
    """Test KV endpoints when node is not leader."""

    @pytest.mark.asyncio
    async def test_get_not_leader(self, client):
        resp = await client.get("/kv/test-key")
        assert resp.status in (307, 503)

    @pytest.mark.asyncio
    async def test_list_not_leader(self, client):
        resp = await client.get("/kv")
        assert resp.status == 307


class TestKVEndpointsAsLeader:
    """Test KV endpoints when node is leader."""

    @pytest.mark.asyncio
    async def test_put_and_get(self, client, node):
        # Make node the leader
        node.state = NodeState.LEADER
        node.leader_id = node.node_id
        node.current_term = 1

        # PUT
        resp = await client.put("/kv/test-key", json={"value": "hello"})
        assert resp.status == 200
        data = await resp.json()
        assert data["status"] == "committed"
        assert data["key"] == "test-key"
        assert data["value"] == "hello"

        # Wait for apply
        import asyncio
        await asyncio.sleep(0.2)

        # GET
        resp = await client.get("/kv/test-key")
        assert resp.status == 200
        data = await resp.json()
        assert data["value"] == "hello"

    @pytest.mark.asyncio
    async def test_delete(self, client, node):
        node.state = NodeState.LEADER
        node.leader_id = node.node_id
        node.current_term = 1

        await client.put("/kv/del-key", json={"value": "temp"})
        import asyncio
        await asyncio.sleep(0.1)

        resp = await client.delete("/kv/del-key")
        assert resp.status == 200
        data = await resp.json()
        assert data["status"] == "deleted"

    @pytest.mark.asyncio
    async def test_get_not_found(self, client, node):
        node.state = NodeState.LEADER
        node.leader_id = node.node_id

        resp = await client.get("/kv/nonexistent")
        assert resp.status == 404

    @pytest.mark.asyncio
    async def test_list_keys(self, client, node):
        node.state = NodeState.LEADER
        node.leader_id = node.node_id
        node.current_term = 1

        await client.put("/kv/key1", json={"value": "v1"})
        await client.put("/kv/key2", json={"value": "v2"})
        import asyncio
        await asyncio.sleep(0.2)

        resp = await client.get("/kv")
        assert resp.status == 200
        data = await resp.json()
        assert "keys" in data
        assert "count" in data
