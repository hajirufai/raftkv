"""Core Raft consensus engine — leader election, log replication, commit."""

from __future__ import annotations

import asyncio
import logging
import random
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable

import aiohttp

from .config import RaftConfig
from .log import RaftLog, LogEntry, EntryType
from .store import KVStore
from .wal import WriteAheadLog

logger = logging.getLogger(__name__)


class NodeState(str, Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass
class PeerState:
    """Track replication state for each peer."""
    next_index: int = 1
    match_index: int = 0
    last_rpc_time: float = 0.0
    rpc_failures: int = 0


class RaftNode:
    """Core Raft consensus engine."""

    def __init__(self, config: RaftConfig) -> None:
        self.config = config
        self.node_id = config.node_id

        # Persistent state
        self.current_term = 0
        self.voted_for: str | None = None
        self.log = RaftLog()

        # Volatile state
        self.state = NodeState.FOLLOWER
        self.commit_index = 0
        self.leader_id: str | None = None

        # State machine
        self.store = KVStore()

        # Peer tracking
        self.peers: dict[str, PeerState] = {}
        for peer in config.peer_addresses:
            self.peers[peer] = PeerState()

        # Persistence
        self.wal: WriteAheadLog | None = None
        if config.wal_enabled:
            self.wal = WriteAheadLog(config.data_dir, config.node_id)

        # Timing
        self._election_deadline = 0.0
        self._reset_election_timer()

        # Metrics
        self.elections_started = 0
        self.entries_committed = 0
        self.heartbeats_sent = 0
        self.heartbeats_received = 0

        # Tasks
        self._tasks: list[asyncio.Task] = []
        self._running = False
        self._pending_commands: dict[int, asyncio.Future] = {}

        # Callbacks
        self._on_leader_change: Callable | None = None

    # ---------- Lifecycle ----------

    async def start(self) -> None:
        """Start the Raft node background tasks."""
        self._running = True
        self._restore_state()
        self._reset_election_timer()
        self._tasks.append(asyncio.create_task(self._election_loop()))
        self._tasks.append(asyncio.create_task(self._apply_loop()))
        logger.info(f"Node {self.node_id} started as {self.state.value}")

    async def stop(self) -> None:
        """Stop the Raft node."""
        self._running = False
        for fut in self._pending_commands.values():
            if not fut.done():
                fut.set_exception(RuntimeError("Node shutting down"))
        self._pending_commands.clear()
        for task in self._tasks:
            task.cancel()
        self._tasks.clear()
        self._persist_state()
        logger.info(f"Node {self.node_id} stopped")

    # ---------- State management ----------

    def _restore_state(self) -> None:
        """Restore state from WAL on startup."""
        if not self.wal:
            return
        # Load snapshot first
        snapshot = self.wal.load_snapshot()
        if snapshot:
            self.store.load_snapshot(snapshot["data"], snapshot["last_index"])
            self.commit_index = snapshot["last_index"]

        # Load persisted state
        saved = self.wal.load_state()
        self.current_term = saved.get("current_term", 0)
        self.voted_for = saved.get("voted_for")

        # Replay WAL entries
        entries = self.wal.read_entries()
        for entry in entries:
            if entry.index > self.log.last_index:
                self.log.entries.append(entry)

        # Apply uncommitted-but-logged entries up to saved commit
        saved_commit = saved.get("commit_index", 0)
        if saved_commit > self.commit_index:
            self.commit_index = saved_commit
        logger.info(
            f"Restored: term={self.current_term}, log={self.log.length} entries, "
            f"commit={self.commit_index}, kv_size={self.store.size}"
        )

    def _persist_state(self) -> None:
        """Persist current term, vote, and commit index."""
        if self.wal:
            self.wal.save_state(self.current_term, self.voted_for, self.commit_index)

    def _step_down(self, new_term: int) -> None:
        """Step down to follower when discovering a higher term."""
        if new_term > self.current_term:
            logger.info(
                f"Stepping down: term {self.current_term} → {new_term}"
            )
            self.current_term = new_term
            self.voted_for = None
            self.state = NodeState.FOLLOWER
            self.leader_id = None
            self._persist_state()
            self._reset_election_timer()

    def _become_leader(self) -> None:
        """Transition to leader state."""
        self.state = NodeState.LEADER
        self.leader_id = self.node_id
        logger.info(f"🎉 Node {self.node_id} became LEADER for term {self.current_term}")

        # Initialize peer state
        for peer_state in self.peers.values():
            peer_state.next_index = self.log.last_index + 1
            peer_state.match_index = 0

        # Append a no-op entry to commit entries from previous terms
        self.log.create_entry(self.current_term, entry_type=EntryType.NOOP)
        if self.wal:
            entry = self.log.get(self.log.last_index)
            if entry:
                self.wal.append_entry(entry)

        # Start heartbeat task
        self._tasks.append(asyncio.create_task(self._heartbeat_loop()))

        if self._on_leader_change:
            self._on_leader_change(self.node_id)

    # ---------- Election ----------

    def _reset_election_timer(self) -> None:
        timeout_ms = random.randint(
            self.config.election_timeout_min,
            self.config.election_timeout_max,
        )
        self._election_deadline = time.monotonic() + timeout_ms / 1000.0

    async def _election_loop(self) -> None:
        """Check election timer and start elections when needed."""
        while self._running:
            await asyncio.sleep(0.1)
            if self.state == NodeState.LEADER:
                continue
            if time.monotonic() >= self._election_deadline:
                await self._start_election()

    async def _start_election(self) -> None:
        """Start a leader election."""
        self.current_term += 1
        self.state = NodeState.CANDIDATE
        self.voted_for = self.node_id
        self.leader_id = None
        self.elections_started += 1
        self._persist_state()
        self._reset_election_timer()

        term = self.current_term
        logger.info(f"Starting election for term {term}")

        if not self.peers:
            # Single node cluster — become leader immediately
            self._become_leader()
            return

        votes_received = 1  # Vote for self
        votes_needed = self.config.majority

        # Request votes from all peers concurrently
        vote_tasks = []
        for peer_addr in self.peers:
            vote_tasks.append(self._request_vote(peer_addr, term))

        results = await asyncio.gather(*vote_tasks, return_exceptions=True)

        for result in results:
            if self.state != NodeState.CANDIDATE or self.current_term != term:
                return  # State changed while waiting
            if isinstance(result, Exception):
                continue
            if result is True:
                votes_received += 1

        if votes_received >= votes_needed and self.state == NodeState.CANDIDATE:
            self._become_leader()
        else:
            logger.info(f"Election failed: {votes_received}/{votes_needed} votes")

    async def _request_vote(self, peer_addr: str, term: int) -> bool:
        """Send RequestVote RPC to a peer."""
        payload = {
            "term": term,
            "candidate_id": self.node_id,
            "last_log_index": self.log.last_index,
            "last_log_term": self.log.last_term,
        }
        try:
            async with aiohttp.ClientSession() as session:
                url = f"http://{peer_addr}/raft/vote"
                async with session.post(
                    url, json=payload, timeout=aiohttp.ClientTimeout(total=self.config.rpc_timeout)
                ) as resp:
                    data = await resp.json()
                    if data.get("term", 0) > self.current_term:
                        self._step_down(data["term"])
                        return False
                    return data.get("vote_granted", False)
        except Exception as e:
            logger.debug(f"Vote request to {peer_addr} failed: {e}")
            return False

    def handle_vote_request(self, term: int, candidate_id: str,
                            last_log_index: int, last_log_term: int) -> dict:
        """Handle an incoming RequestVote RPC."""
        if term > self.current_term:
            self._step_down(term)

        vote_granted = False
        if term >= self.current_term:
            if self.voted_for is None or self.voted_for == candidate_id:
                if self.log.is_up_to_date(last_log_index, last_log_term):
                    self.voted_for = candidate_id
                    vote_granted = True
                    self._reset_election_timer()
                    self._persist_state()
                    logger.info(f"Voted for {candidate_id} in term {term}")

        return {"term": self.current_term, "vote_granted": vote_granted}

    # ---------- Log Replication ----------

    async def _heartbeat_loop(self) -> None:
        """Send periodic heartbeats / log replication to all peers."""
        while self._running and self.state == NodeState.LEADER:
            await self._replicate_to_all()
            await asyncio.sleep(self.config.heartbeat_interval / 1000.0)

    async def _replicate_to_all(self) -> None:
        """Send AppendEntries to all peers."""
        if self.state != NodeState.LEADER:
            return
        tasks = []
        for peer_addr in self.peers:
            tasks.append(self._replicate_to_peer(peer_addr))
        await asyncio.gather(*tasks, return_exceptions=True)
        self._advance_commit_index()

    async def _replicate_to_peer(self, peer_addr: str) -> None:
        """Send AppendEntries RPC to a single peer."""
        peer = self.peers[peer_addr]
        prev_index = peer.next_index - 1
        prev_term = self.log.get_term(prev_index)
        entries = self.log.get_entries_from(peer.next_index)

        payload = {
            "term": self.current_term,
            "leader_id": self.node_id,
            "prev_log_index": prev_index,
            "prev_log_term": prev_term,
            "entries": [e.to_dict() for e in entries],
            "leader_commit": self.commit_index,
        }

        try:
            async with aiohttp.ClientSession() as session:
                url = f"http://{peer_addr}/raft/append"
                async with session.post(
                    url, json=payload, timeout=aiohttp.ClientTimeout(total=self.config.rpc_timeout)
                ) as resp:
                    data = await resp.json()
                    self.heartbeats_sent += 1

                    if data.get("term", 0) > self.current_term:
                        self._step_down(data["term"])
                        return

                    if data.get("success"):
                        if entries:
                            peer.next_index = entries[-1].index + 1
                            peer.match_index = entries[-1].index
                        peer.rpc_failures = 0
                    else:
                        # Decrement nextIndex and retry
                        peer.next_index = max(1, peer.next_index - 1)
                        peer.rpc_failures += 1
        except Exception as e:
            peer.rpc_failures += 1
            logger.debug(f"Replication to {peer_addr} failed: {e}")

    def handle_append_entries(self, term: int, leader_id: str,
                              prev_log_index: int, prev_log_term: int,
                              entries: list[dict], leader_commit: int) -> dict:
        """Handle an incoming AppendEntries RPC."""
        self.heartbeats_received += 1

        if term < self.current_term:
            return {"term": self.current_term, "success": False}

        if term > self.current_term:
            self._step_down(term)
        elif self.state == NodeState.CANDIDATE:
            self.state = NodeState.FOLLOWER

        self.leader_id = leader_id
        self._reset_election_timer()

        # Parse entries
        log_entries = [LogEntry.from_dict(e) for e in entries]

        # Append entries
        success = self.log.append_entries(prev_log_index, prev_log_term, log_entries)

        if success:
            # Persist new entries
            if self.wal and log_entries:
                self.wal.append_entries(log_entries)

            # Update commit index
            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, self.log.last_index)
                self._persist_state()

        return {"term": self.current_term, "success": success}

    def _advance_commit_index(self) -> None:
        """Leader: advance commit index based on majority replication."""
        if self.state != NodeState.LEADER:
            return

        for n in range(self.commit_index + 1, self.log.last_index + 1):
            entry = self.log.get(n)
            if entry is None or entry.term != self.current_term:
                continue

            # Count replications (including self)
            replicated = 1  # Leader has the entry
            for peer in self.peers.values():
                if peer.match_index >= n:
                    replicated += 1

            if replicated >= self.config.majority:
                self.commit_index = n
                self.entries_committed += 1
                self._persist_state()

        # Resolve pending commands
        self._resolve_pending()

    def _resolve_pending(self) -> None:
        """Resolve futures for committed commands."""
        resolved = []
        for index, future in self._pending_commands.items():
            if index <= self.commit_index and not future.done():
                future.set_result(True)
                resolved.append(index)
        for idx in resolved:
            del self._pending_commands[idx]

    # ---------- Apply Loop ----------

    async def _apply_loop(self) -> None:
        """Continuously apply committed entries to the state machine."""
        while self._running:
            await asyncio.sleep(0.05)
            while self.store.last_applied < self.commit_index:
                next_index = self.store.last_applied + 1
                entry = self.log.get(next_index)
                if entry is None:
                    break
                result = self.store.apply(entry)
                logger.debug(f"Applied entry {next_index}: {result}")

    # ---------- Client Operations ----------

    async def propose(self, command: dict[str, Any]) -> tuple[bool, str]:
        """Propose a command to the cluster (leader only).
        Returns (success, message)."""
        if self.state != NodeState.LEADER:
            if self.leader_id:
                return False, f"Not leader. Leader is {self.leader_id}"
            return False, "No leader elected"

        # Create log entry
        entry = self.log.create_entry(self.current_term, command=command)
        if self.wal:
            self.wal.append_entry(entry)

        # Create a future for this entry
        future: asyncio.Future[bool] = asyncio.get_event_loop().create_future()
        self._pending_commands[entry.index] = future

        # For single-node cluster, commit immediately
        if not self.peers:
            self.commit_index = entry.index
            self._persist_state()
            self._resolve_pending()

        try:
            await asyncio.wait_for(future, timeout=5.0)
            return True, f"Committed at index {entry.index}"
        except asyncio.TimeoutError:
            self._pending_commands.pop(entry.index, None)
            return False, "Commit timed out"

    def read(self, key: str) -> tuple[str | None, bool]:
        """Read a value (leader only for strong consistency).
        Returns (value, is_leader)."""
        if self.state != NodeState.LEADER:
            return None, False
        return self.store.get(key), True

    # ---------- Status ----------

    def get_status(self) -> dict[str, Any]:
        """Get node status."""
        return {
            "node_id": self.node_id,
            "state": self.state.value,
            "current_term": self.current_term,
            "leader_id": self.leader_id,
            "commit_index": self.commit_index,
            "last_applied": self.store.last_applied,
            "log_length": self.log.length,
            "last_log_index": self.log.last_index,
            "last_log_term": self.log.last_term,
            "kv_size": self.store.size,
            "peers": list(self.peers.keys()),
            "cluster_size": self.config.cluster_size,
            "majority": self.config.majority,
            "voted_for": self.voted_for,
            "elections_started": self.elections_started,
            "entries_committed": self.entries_committed,
            "heartbeats_sent": self.heartbeats_sent,
            "heartbeats_received": self.heartbeats_received,
        }
