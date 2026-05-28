"""Tests for Raft log operations."""

import pytest
from raftkv.log import RaftLog, LogEntry, EntryType


class TestLogEntry:
    def test_create_entry(self):
        entry = LogEntry(term=1, index=1, command={"op": "put", "key": "x", "value": "1"})
        assert entry.term == 1
        assert entry.index == 1
        assert entry.command["key"] == "x"

    def test_entry_serialization(self):
        entry = LogEntry(term=2, index=5, entry_type=EntryType.COMMAND,
                         command={"op": "delete", "key": "y"})
        d = entry.to_dict()
        restored = LogEntry.from_dict(d)
        assert restored.term == 2
        assert restored.index == 5
        assert restored.command["op"] == "delete"

    def test_noop_entry(self):
        entry = LogEntry(term=1, index=1, entry_type=EntryType.NOOP)
        assert entry.entry_type == EntryType.NOOP
        assert entry.command is None

    def test_entry_equality(self):
        e1 = LogEntry(term=1, index=1)
        e2 = LogEntry(term=1, index=1)
        e3 = LogEntry(term=1, index=2)
        assert e1 == e2
        assert e1 != e3


class TestRaftLog:
    def test_empty_log(self, raft_log):
        assert raft_log.last_index == 0
        assert raft_log.last_term == 0
        assert raft_log.length == 0

    def test_append_entry(self, raft_log):
        entry = LogEntry(term=1, index=1, command={"op": "put", "key": "a", "value": "1"})
        raft_log.append(entry)
        assert raft_log.last_index == 1
        assert raft_log.last_term == 1
        assert raft_log.length == 1

    def test_append_multiple(self, raft_log):
        for i in range(1, 6):
            raft_log.append(LogEntry(term=1, index=i))
        assert raft_log.length == 5
        assert raft_log.last_index == 5

    def test_get_entry(self, raft_log):
        raft_log.append(LogEntry(term=1, index=1, command={"op": "put", "key": "x", "value": "1"}))
        raft_log.append(LogEntry(term=1, index=2, command={"op": "put", "key": "y", "value": "2"}))
        entry = raft_log.get(1)
        assert entry is not None
        assert entry.command["key"] == "x"

    def test_get_nonexistent(self, raft_log):
        assert raft_log.get(999) is None

    def test_get_term(self, raft_log):
        raft_log.append(LogEntry(term=3, index=1))
        assert raft_log.get_term(1) == 3
        assert raft_log.get_term(999) == 0

    def test_create_entry(self, raft_log):
        entry = raft_log.create_entry(term=2, command={"op": "put", "key": "a", "value": "b"})
        assert entry.index == 1
        assert entry.term == 2
        assert raft_log.length == 1

    def test_append_entries_success(self, raft_log):
        # Pre-populate
        raft_log.append(LogEntry(term=1, index=1))
        raft_log.append(LogEntry(term=1, index=2))

        # Append new entries after index 2
        new_entries = [LogEntry(term=2, index=3), LogEntry(term=2, index=4)]
        result = raft_log.append_entries(prev_index=2, prev_term=1, entries=new_entries)

        assert result is True
        assert raft_log.length == 4
        assert raft_log.last_index == 4

    def test_append_entries_missing_prev(self, raft_log):
        # Empty log, prev_index=5 doesn't exist
        result = raft_log.append_entries(prev_index=5, prev_term=1, entries=[])
        assert result is False

    def test_append_entries_term_mismatch(self, raft_log):
        raft_log.append(LogEntry(term=1, index=1))
        # Prev term doesn't match
        result = raft_log.append_entries(prev_index=1, prev_term=99, entries=[])
        assert result is False

    def test_append_entries_conflict_truncation(self, raft_log):
        raft_log.append(LogEntry(term=1, index=1))
        raft_log.append(LogEntry(term=1, index=2))
        raft_log.append(LogEntry(term=1, index=3))

        # Leader says index 2 should be term 2 (conflict)
        new_entries = [LogEntry(term=2, index=2), LogEntry(term=2, index=3)]
        result = raft_log.append_entries(prev_index=1, prev_term=1, entries=new_entries)

        assert result is True
        assert raft_log.length == 3
        assert raft_log.get(2).term == 2
        assert raft_log.get(3).term == 2

    def test_append_entries_initial(self, raft_log):
        """AppendEntries with prev_index=0 (first entries)."""
        entries = [LogEntry(term=1, index=1), LogEntry(term=1, index=2)]
        result = raft_log.append_entries(prev_index=0, prev_term=0, entries=entries)
        assert result is True
        assert raft_log.length == 2

    def test_get_entries_from(self, raft_log):
        for i in range(1, 6):
            raft_log.append(LogEntry(term=1, index=i))
        entries = raft_log.get_entries_from(3)
        assert len(entries) == 3
        assert entries[0].index == 3

    def test_is_up_to_date(self, raft_log):
        raft_log.append(LogEntry(term=2, index=1))
        raft_log.append(LogEntry(term=3, index=2))

        # Higher term is more up-to-date
        assert raft_log.is_up_to_date(1, 4) is True
        # Same term, higher index is more up-to-date
        assert raft_log.is_up_to_date(3, 3) is True
        # Same term, same index is ok
        assert raft_log.is_up_to_date(2, 3) is True
        # Lower term is less up-to-date
        assert raft_log.is_up_to_date(10, 2) is False

    def test_serialization(self, raft_log):
        for i in range(1, 4):
            raft_log.append(LogEntry(term=1, index=i, command={"op": "put", "key": f"k{i}", "value": str(i)}))

        data = raft_log.to_list()
        restored = RaftLog.from_list(data)
        assert restored.length == 3
        assert restored.last_index == 3

    def test_compact(self, raft_log):
        for i in range(1, 6):
            raft_log.append(LogEntry(term=1, index=i))

        removed = raft_log.compact(through_index=3)
        assert len(removed) == 3
        assert raft_log.length == 2
        assert raft_log.get(4) is not None
        assert raft_log.get(3) is None

    def test_gap_detection(self, raft_log):
        raft_log.append(LogEntry(term=1, index=1))
        with pytest.raises(ValueError, match="Gap in log"):
            raft_log.append(LogEntry(term=1, index=3))  # Missing index 2
