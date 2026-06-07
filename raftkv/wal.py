"""Write-Ahead Log — durable persistence for Raft log entries."""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any

from .log import LogEntry

logger = logging.getLogger(__name__)


class WriteAheadLog:
    """Append-only WAL file for durability."""

    def __init__(self, data_dir: str, node_id: str) -> None:
        self.data_dir = Path(data_dir)
        self.node_id = node_id
        self.wal_path = self.data_dir / f"{node_id}_wal.jsonl"
        self.state_path = self.data_dir / f"{node_id}_state.json"
        self.snapshot_path = self.data_dir / f"{node_id}_snapshot.json"
        self._ensure_dir()

    def _ensure_dir(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)

    def append_entry(self, entry: LogEntry) -> None:
        """Append a log entry to the WAL."""
        try:
            self._ensure_dir()
            with open(self.wal_path, "a") as f:
                f.write(json.dumps(entry.to_dict()) + "\n")
        except OSError as e:
            logger.warning(f"Failed to append WAL entry: {e}")

    def append_entries(self, entries: list[LogEntry]) -> None:
        """Append multiple entries to the WAL."""
        if not entries:
            return
        try:
            self._ensure_dir()
            with open(self.wal_path, "a") as f:
                for entry in entries:
                    f.write(json.dumps(entry.to_dict()) + "\n")
        except OSError as e:
            logger.warning(f"Failed to append WAL entries: {e}")

    def read_entries(self) -> list[LogEntry]:
        """Read all entries from the WAL."""
        entries: list[LogEntry] = []
        if not self.wal_path.exists():
            return entries
        with open(self.wal_path) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    data = json.loads(line)
                    entries.append(LogEntry.from_dict(data))
                except (json.JSONDecodeError, KeyError) as e:
                    logger.warning(f"Skipping corrupt WAL entry: {e}")
        return entries

    def truncate_from(self, index: int) -> None:
        """Rewrite WAL keeping only entries before index."""
        entries = self.read_entries()
        kept = [e for e in entries if e.index < index]
        with open(self.wal_path, "w") as f:
            for entry in kept:
                f.write(json.dumps(entry.to_dict()) + "\n")

    def save_state(self, current_term: int, voted_for: str | None,
                   commit_index: int) -> None:
        """Persist Raft node state (term, vote, commit)."""
        state = {
            "current_term": current_term,
            "voted_for": voted_for,
            "commit_index": commit_index,
        }
        try:
            self._ensure_dir()
            tmp = self.state_path.with_suffix(".tmp")
            with open(tmp, "w") as f:
                json.dump(state, f)
            tmp.rename(self.state_path)
        except OSError as e:
            logger.warning(f"Failed to save state: {e}")

    def load_state(self) -> dict[str, Any]:
        """Load persisted Raft state."""
        if not self.state_path.exists():
            return {"current_term": 0, "voted_for": None, "commit_index": 0}
        try:
            with open(self.state_path) as f:
                return json.load(f)
        except (json.JSONDecodeError, OSError) as e:
            logger.warning(f"Failed to load state: {e}")
            return {"current_term": 0, "voted_for": None, "commit_index": 0}

    def save_snapshot(self, data: dict[str, str], last_index: int,
                      last_term: int) -> None:
        """Save a state machine snapshot."""
        snapshot = {
            "data": data,
            "last_index": last_index,
            "last_term": last_term,
        }
        try:
            self._ensure_dir()
            tmp = self.snapshot_path.with_suffix(".tmp")
            with open(tmp, "w") as f:
                json.dump(snapshot, f)
            tmp.rename(self.snapshot_path)
            logger.info(f"Snapshot saved at index {last_index}")
        except OSError as e:
            logger.warning(f"Failed to save snapshot: {e}")

    def load_snapshot(self) -> dict[str, Any] | None:
        """Load the latest snapshot."""
        if not self.snapshot_path.exists():
            return None
        try:
            with open(self.snapshot_path) as f:
                return json.load(f)
        except (json.JSONDecodeError, OSError) as e:
            logger.warning(f"Failed to load snapshot: {e}")
            return None

    def compact_wal(self, through_index: int) -> None:
        """Remove WAL entries up through the given index (after snapshot)."""
        entries = self.read_entries()
        kept = [e for e in entries if e.index > through_index]
        with open(self.wal_path, "w") as f:
            for entry in kept:
                f.write(json.dumps(entry.to_dict()) + "\n")
        logger.info(f"WAL compacted through index {through_index}")

    def clear(self) -> None:
        """Remove all WAL data (for testing)."""
        for path in [self.wal_path, self.state_path, self.snapshot_path]:
            if path.exists():
                path.unlink()
