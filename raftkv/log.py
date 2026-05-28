"""Raft log — append-only replicated log with entries."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field, asdict
from enum import Enum
from typing import Any

logger = logging.getLogger(__name__)


class EntryType(str, Enum):
    """Types of log entries."""
    COMMAND = "command"      # KV operation
    CONFIG = "config"        # Configuration change
    NOOP = "noop"            # No-op (leader assertion)


@dataclass
class LogEntry:
    """A single entry in the Raft log."""
    term: int
    index: int
    entry_type: str = EntryType.COMMAND
    command: dict[str, Any] | None = None  # {"op": "put", "key": "x", "value": "1"}

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> "LogEntry":
        return cls(
            term=data["term"],
            index=data["index"],
            entry_type=data.get("entry_type", EntryType.COMMAND),
            command=data.get("command"),
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, LogEntry):
            return NotImplemented
        return self.term == other.term and self.index == other.index

    def __repr__(self) -> str:
        return f"LogEntry(term={self.term}, index={self.index}, type={self.entry_type})"


@dataclass
class RaftLog:
    """Append-only Raft log."""

    entries: list[LogEntry] = field(default_factory=list)
    _start_index: int = 1  # First valid index (after compaction)

    @property
    def last_index(self) -> int:
        """Index of the last entry (0 if empty)."""
        if not self.entries:
            return self._start_index - 1
        return self.entries[-1].index

    @property
    def last_term(self) -> int:
        """Term of the last entry (0 if empty)."""
        if not self.entries:
            return 0
        return self.entries[-1].term

    @property
    def length(self) -> int:
        return len(self.entries)

    def _offset(self, index: int) -> int | None:
        """Convert a log index to a list offset."""
        if not self.entries:
            return None
        offset = index - self._start_index
        if 0 <= offset < len(self.entries):
            return offset
        return None

    def get(self, index: int) -> LogEntry | None:
        """Get entry at a specific index."""
        off = self._offset(index)
        if off is not None:
            return self.entries[off]
        return None

    def get_term(self, index: int) -> int:
        """Get the term of entry at index (0 if not found)."""
        entry = self.get(index)
        return entry.term if entry else 0

    def append(self, entry: LogEntry) -> None:
        """Append an entry to the log."""
        if entry.index != self.last_index + 1:
            raise ValueError(
                f"Gap in log: expected index {self.last_index + 1}, got {entry.index}"
            )
        self.entries.append(entry)

    def append_entries(self, prev_index: int, prev_term: int, entries: list[LogEntry]) -> bool:
        """
        Append entries from a leader (AppendEntries RPC).
        Returns True if the entries were successfully appended.
        """
        # Check prev entry consistency
        if prev_index > 0:
            prev_entry = self.get(prev_index)
            if prev_entry is None:
                logger.debug(f"Log missing entry at index {prev_index}")
                return False
            if prev_entry.term != prev_term:
                logger.debug(
                    f"Term mismatch at index {prev_index}: "
                    f"have {prev_entry.term}, expected {prev_term}"
                )
                return False

        # Append/overwrite entries
        for entry in entries:
            existing = self.get(entry.index)
            if existing is not None:
                if existing.term != entry.term:
                    # Conflict: truncate from here
                    self._truncate_from(entry.index)
                    self.entries.append(entry)
                # else: already have this entry, skip
            else:
                self.entries.append(entry)

        return True

    def _truncate_from(self, index: int) -> None:
        """Remove all entries from index onward."""
        off = self._offset(index)
        if off is not None:
            removed = len(self.entries) - off
            self.entries = self.entries[:off]
            logger.info(f"Truncated {removed} entries from index {index}")

    def get_entries_from(self, start_index: int) -> list[LogEntry]:
        """Get all entries starting from start_index."""
        if not self.entries or start_index > self.last_index:
            return []
        off = self._offset(start_index)
        if off is None:
            # start_index is before our log — return all
            if start_index < self._start_index:
                return list(self.entries)
            return []
        return list(self.entries[off:])

    def is_up_to_date(self, last_log_index: int, last_log_term: int) -> bool:
        """Check if another log is at least as up-to-date as ours (for voting)."""
        if last_log_term > self.last_term:
            return True
        if last_log_term == self.last_term and last_log_index >= self.last_index:
            return True
        return False

    def create_entry(self, term: int, command: dict[str, Any] | None = None,
                     entry_type: str = EntryType.COMMAND) -> LogEntry:
        """Create a new entry with the next index."""
        entry = LogEntry(
            term=term,
            index=self.last_index + 1,
            entry_type=entry_type,
            command=command,
        )
        self.append(entry)
        return entry

    def to_list(self) -> list[dict]:
        """Serialize log to list of dicts."""
        return [e.to_dict() for e in self.entries]

    @classmethod
    def from_list(cls, data: list[dict]) -> "RaftLog":
        """Deserialize log from list of dicts."""
        log = cls()
        for item in data:
            entry = LogEntry.from_dict(item)
            log.entries.append(entry)
        if log.entries:
            log._start_index = log.entries[0].index
        return log

    def compact(self, through_index: int) -> list[LogEntry]:
        """Remove entries up through the given index (for snapshotting).
        Returns the removed entries."""
        if not self.entries:
            return []
        removed = []
        new_entries = []
        for entry in self.entries:
            if entry.index <= through_index:
                removed.append(entry)
            else:
                new_entries.append(entry)
        self.entries = new_entries
        if self.entries:
            self._start_index = self.entries[0].index
        else:
            self._start_index = through_index + 1
        return removed
