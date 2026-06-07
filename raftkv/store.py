"""Key-Value store — the replicated state machine."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

from .log import LogEntry, EntryType

logger = logging.getLogger(__name__)


@dataclass
class KVStore:
    """In-memory key-value store that applies committed Raft log entries."""

    _data: dict[str, str] = field(default_factory=dict)
    _last_applied: int = 0
    _apply_count: int = 0

    @property
    def last_applied(self) -> int:
        return self._last_applied

    @property
    def size(self) -> int:
        return len(self._data)

    @property
    def apply_count(self) -> int:
        return self._apply_count

    def get(self, key: str) -> str | None:
        """Get a value by key."""
        return self._data.get(key)

    def get_all(self) -> dict[str, str]:
        """Get all key-value pairs."""
        return dict(self._data)

    def keys(self) -> list[str]:
        """Get all keys."""
        return list(self._data.keys())

    def contains(self, key: str) -> bool:
        """Check if a key exists."""
        return key in self._data

    def apply(self, entry: LogEntry) -> dict[str, Any]:
        """Apply a committed log entry to the state machine.
        Returns a result dict with the operation outcome."""
        if entry.index <= self._last_applied:
            return {"status": "already_applied", "index": entry.index}

        result: dict[str, Any] = {"index": entry.index, "term": entry.term}

        if entry.entry_type == EntryType.NOOP:
            result["status"] = "ok"
            result["op"] = "noop"
        elif entry.command is not None:
            op = entry.command.get("op", "")
            key = entry.command.get("key", "")

            if op == "put":
                value = entry.command.get("value", "")
                old_value = self._data.get(key)
                self._data[key] = str(value)
                result.update({
                    "status": "ok",
                    "op": "put",
                    "key": key,
                    "value": str(value),
                    "previous": old_value,
                })
            elif op == "delete":
                old_value = self._data.pop(key, None)
                result.update({
                    "status": "ok",
                    "op": "delete",
                    "key": key,
                    "existed": old_value is not None,
                    "previous": old_value,
                })
            else:
                result.update({"status": "error", "message": f"Unknown op: {op}"})
        else:
            result.update({"status": "ok", "op": "empty"})

        self._last_applied = entry.index
        self._apply_count += 1
        return result

    def apply_entries(self, entries: list[LogEntry]) -> list[dict[str, Any]]:
        """Apply multiple committed entries in order."""
        results = []
        for entry in entries:
            results.append(self.apply(entry))
        return results

    def load_snapshot(self, data: dict[str, str], last_index: int) -> None:
        """Restore state from a snapshot."""
        self._data = dict(data)
        self._last_applied = last_index
        logger.info(f"Loaded snapshot with {len(data)} keys at index {last_index}")

    def snapshot(self) -> tuple[dict[str, str], int]:
        """Create a snapshot of current state.
        Returns (data_copy, last_applied_index)."""
        return dict(self._data), self._last_applied

    def clear(self) -> None:
        """Clear all data (for testing)."""
        self._data.clear()
        self._last_applied = 0
        self._apply_count = 0
