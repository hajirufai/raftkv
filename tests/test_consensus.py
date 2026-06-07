"""Tests for Raft consensus engine."""

import asyncio
import pytest
from unittest.mock import AsyncMock, patch, MagicMock

from raftkv.config import RaftConfig
from raftkv.consensus import RaftNode, NodeState
from raftkv.log import LogEntry, EntryType


@pytest.fixture
def single_node(tmp_dir):
    """Single-node cluster (no peers)."""
    config = RaftConfig(
        node_id="node-1",
        port=9001,
        peers=[],
        data_dir=tmp_dir,
        election_timeout_min=200,
        election_timeout_max=400,
        heartbeat_interval=100,
    )
    return RaftNode(config)


@pytest.fixture
def three_node_configs(tmp_dir):
    """Configs for a 3-node cluster."""
    configs = []
    for i in range(1, 4):
        peers = [f"127.0.0.1:{9000 + j}" for j in range(1, 4) if j != i]
        config = RaftConfig(
            node_id=f"node-{i}",
            port=9000 + i,
            peers=peers,
            data_dir=f"{tmp_dir}/node-{i}",
            election_timeout_min=200,
            election_timeout_max=400,
            heartbeat_interval=100,
        )
        configs.append(config)
    return configs


class TestNodeInitialization:
    def test_initial_state(self, single_node):
        assert single_node.state == NodeState.FOLLOWER
        assert single_node.current_term == 0
        assert single_node.voted_for is None
        assert single_node.commit_index == 0
        assert single_node.leader_id is None

    def test_config(self, single_node):
        assert single_node.node_id == "node-1"
        assert single_node.config.cluster_size == 1
        assert single_node.config.majority == 1

    def test_three_node_config(self, three_node_configs):
        for config in three_node_configs:
            assert config.cluster_size == 3
            assert config.majority == 2
            assert len(config.peer_addresses) == 2


class TestVoteHandling:
    def test_grant_vote_higher_term(self, single_node):
        result = single_node.handle_vote_request(
            term=1, candidate_id="node-2",
            last_log_index=0, last_log_term=0,
        )
        assert result["vote_granted"] is True
        assert single_node.voted_for == "node-2"
        assert single_node.current_term == 1

    def test_reject_vote_lower_term(self, single_node):
        single_node.current_term = 5
        result = single_node.handle_vote_request(
            term=3, candidate_id="node-2",
            last_log_index=0, last_log_term=0,
        )
        assert result["vote_granted"] is False
        assert result["term"] == 5

    def test_reject_vote_already_voted(self, single_node):
        single_node.current_term = 1
        single_node.voted_for = "node-3"
        result = single_node.handle_vote_request(
            term=1, candidate_id="node-2",
            last_log_index=0, last_log_term=0,
        )
        assert result["vote_granted"] is False

    def test_grant_vote_same_candidate(self, single_node):
        single_node.current_term = 1
        single_node.voted_for = "node-2"
        result = single_node.handle_vote_request(
            term=1, candidate_id="node-2",
            last_log_index=0, last_log_term=0,
        )
        assert result["vote_granted"] is True

    def test_reject_vote_stale_log(self, single_node):
        # Our log has an entry at term 5
        single_node.log.create_entry(term=5, command={"op": "put", "key": "x", "value": "1"})
        result = single_node.handle_vote_request(
            term=6, candidate_id="node-2",
            last_log_index=0, last_log_term=3,  # Candidate's log is behind
        )
        assert result["vote_granted"] is False

    def test_step_down_on_higher_term(self, single_node):
        single_node.current_term = 1
        single_node.state = NodeState.LEADER
        result = single_node.handle_vote_request(
            term=5, candidate_id="node-2",
            last_log_index=0, last_log_term=0,
        )
        assert single_node.state == NodeState.FOLLOWER
        assert single_node.current_term == 5


class TestAppendEntries:
    def test_heartbeat(self, single_node):
        result = single_node.handle_append_entries(
            term=1, leader_id="node-2",
            prev_log_index=0, prev_log_term=0,
            entries=[], leader_commit=0,
        )
        assert result["success"] is True
        assert single_node.leader_id == "node-2"
        assert single_node.current_term == 1

    def test_reject_old_term(self, single_node):
        single_node.current_term = 5
        result = single_node.handle_append_entries(
            term=3, leader_id="node-2",
            prev_log_index=0, prev_log_term=0,
            entries=[], leader_commit=0,
        )
        assert result["success"] is False
        assert result["term"] == 5

    def test_append_new_entries(self, single_node):
        entries = [
            {"term": 1, "index": 1, "entry_type": "command",
             "command": {"op": "put", "key": "x", "value": "1"}},
            {"term": 1, "index": 2, "entry_type": "command",
             "command": {"op": "put", "key": "y", "value": "2"}},
        ]
        result = single_node.handle_append_entries(
            term=1, leader_id="node-2",
            prev_log_index=0, prev_log_term=0,
            entries=entries, leader_commit=0,
        )
        assert result["success"] is True
        assert single_node.log.length == 2

    def test_update_commit_index(self, single_node):
        entries = [
            {"term": 1, "index": 1, "entry_type": "command",
             "command": {"op": "put", "key": "x", "value": "1"}},
        ]
        single_node.handle_append_entries(
            term=1, leader_id="node-2",
            prev_log_index=0, prev_log_term=0,
            entries=entries, leader_commit=1,
        )
        assert single_node.commit_index == 1

    def test_commit_index_bounded_by_log(self, single_node):
        entries = [
            {"term": 1, "index": 1, "entry_type": "command",
             "command": {"op": "put", "key": "x", "value": "1"}},
        ]
        single_node.handle_append_entries(
            term=1, leader_id="node-2",
            prev_log_index=0, prev_log_term=0,
            entries=entries, leader_commit=100,  # Far ahead
        )
        assert single_node.commit_index == 1  # Bounded by our log

    def test_candidate_steps_down(self, single_node):
        single_node.state = NodeState.CANDIDATE
        single_node.current_term = 1
        result = single_node.handle_append_entries(
            term=1, leader_id="node-2",
            prev_log_index=0, prev_log_term=0,
            entries=[], leader_commit=0,
        )
        assert single_node.state == NodeState.FOLLOWER


class TestSingleNodeElection:
    @pytest.mark.asyncio
    async def test_single_node_becomes_leader(self, single_node):
        """A single-node cluster should elect itself leader."""
        await single_node.start()
        try:
            # Wait for election
            for _ in range(50):
                if single_node.state == NodeState.LEADER:
                    break
                await asyncio.sleep(0.1)
            assert single_node.state == NodeState.LEADER
            assert single_node.leader_id == "node-1"
        finally:
            await single_node.stop()


class TestSingleNodeOperations:
    @pytest.mark.asyncio
    async def test_put_and_read(self, single_node):
        await single_node.start()
        try:
            # Wait for leader
            for _ in range(50):
                if single_node.state == NodeState.LEADER:
                    break
                await asyncio.sleep(0.1)

            success, msg = await single_node.propose({"op": "put", "key": "x", "value": "42"})
            assert success is True

            # Wait for apply
            await asyncio.sleep(0.2)

            value, is_leader = single_node.read("x")
            assert is_leader is True
            assert value == "42"
        finally:
            await single_node.stop()

    @pytest.mark.asyncio
    async def test_delete(self, single_node):
        await single_node.start()
        try:
            for _ in range(50):
                if single_node.state == NodeState.LEADER:
                    break
                await asyncio.sleep(0.1)

            await single_node.propose({"op": "put", "key": "x", "value": "42"})
            await asyncio.sleep(0.1)

            success, _ = await single_node.propose({"op": "delete", "key": "x"})
            assert success is True

            await asyncio.sleep(0.1)
            value, _ = single_node.read("x")
            assert value is None
        finally:
            await single_node.stop()

    @pytest.mark.asyncio
    async def test_multiple_operations(self, single_node):
        await single_node.start()
        try:
            for _ in range(50):
                if single_node.state == NodeState.LEADER:
                    break
                await asyncio.sleep(0.1)

            for i in range(10):
                success, _ = await single_node.propose(
                    {"op": "put", "key": f"key-{i}", "value": f"val-{i}"}
                )
                assert success is True

            await asyncio.sleep(0.3)
            assert single_node.store.size == 10
        finally:
            await single_node.stop()


class TestNodeStatus:
    def test_status_format(self, single_node):
        status = single_node.get_status()
        assert "node_id" in status
        assert "state" in status
        assert "current_term" in status
        assert "commit_index" in status
        assert "log_length" in status
        assert "kv_size" in status
        assert "cluster_size" in status
        assert "majority" in status
        assert status["node_id"] == "node-1"
        assert status["state"] == "follower"

    def test_read_not_leader(self, single_node):
        value, is_leader = single_node.read("anything")
        assert is_leader is False
        assert value is None
