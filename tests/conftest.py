"""Shared test fixtures for RaftKV."""

import asyncio
import os
import shutil
import tempfile

import pytest

from raftkv.config import RaftConfig
from raftkv.log import RaftLog, LogEntry, EntryType
from raftkv.store import KVStore
from raftkv.wal import WriteAheadLog
from raftkv.consensus import RaftNode


@pytest.fixture
def tmp_dir():
    """Create a temporary directory for test data."""
    d = tempfile.mkdtemp(prefix="raftkv_test_")
    yield d
    shutil.rmtree(d, ignore_errors=True)


@pytest.fixture
def config(tmp_dir):
    """Create a test config."""
    return RaftConfig(
        node_id="test-node",
        host="127.0.0.1",
        port=9999,
        peers=[],
        data_dir=tmp_dir,
        election_timeout_min=500,
        election_timeout_max=1000,
        heartbeat_interval=200,
    )


@pytest.fixture
def raft_log():
    """Create an empty Raft log."""
    return RaftLog()


@pytest.fixture
def kv_store():
    """Create an empty KV store."""
    return KVStore()


@pytest.fixture
def wal(tmp_dir):
    """Create a WAL instance."""
    return WriteAheadLog(tmp_dir, "test-node")


@pytest.fixture
def raft_node(config):
    """Create a Raft node (single-node cluster)."""
    return RaftNode(config)
