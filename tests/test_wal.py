"""Tests for Write-Ahead Log."""

import json
import pytest
from raftkv.wal import WriteAheadLog
from raftkv.log import LogEntry, EntryType


class TestWriteAheadLog:
    def test_append_and_read(self, wal):
        entry = LogEntry(term=1, index=1, command={"op": "put", "key": "x", "value": "1"})
        wal.append_entry(entry)

        entries = wal.read_entries()
        assert len(entries) == 1
        assert entries[0].term == 1
        assert entries[0].index == 1

    def test_append_multiple(self, wal):
        entries = [
            LogEntry(term=1, index=1, command={"op": "put", "key": "a", "value": "1"}),
            LogEntry(term=1, index=2, command={"op": "put", "key": "b", "value": "2"}),
            LogEntry(term=2, index=3, command={"op": "put", "key": "c", "value": "3"}),
        ]
        wal.append_entries(entries)

        read = wal.read_entries()
        assert len(read) == 3
        assert read[2].term == 2

    def test_empty_read(self, wal):
        entries = wal.read_entries()
        assert entries == []

    def test_save_and_load_state(self, wal):
        wal.save_state(current_term=5, voted_for="node-2", commit_index=10)
        state = wal.load_state()
        assert state["current_term"] == 5
        assert state["voted_for"] == "node-2"
        assert state["commit_index"] == 10

    def test_load_default_state(self, wal):
        state = wal.load_state()
        assert state["current_term"] == 0
        assert state["voted_for"] is None
        assert state["commit_index"] == 0

    def test_save_and_load_snapshot(self, wal):
        data = {"key1": "val1", "key2": "val2"}
        wal.save_snapshot(data, last_index=10, last_term=3)

        snapshot = wal.load_snapshot()
        assert snapshot is not None
        assert snapshot["data"] == data
        assert snapshot["last_index"] == 10
        assert snapshot["last_term"] == 3

    def test_load_no_snapshot(self, wal):
        assert wal.load_snapshot() is None

    def test_truncate_from(self, wal):
        entries = [
            LogEntry(term=1, index=1),
            LogEntry(term=1, index=2),
            LogEntry(term=1, index=3),
            LogEntry(term=2, index=4),
        ]
        wal.append_entries(entries)
        wal.truncate_from(3)

        read = wal.read_entries()
        assert len(read) == 2
        assert read[-1].index == 2

    def test_compact_wal(self, wal):
        entries = [LogEntry(term=1, index=i) for i in range(1, 6)]
        wal.append_entries(entries)
        wal.compact_wal(through_index=3)

        read = wal.read_entries()
        assert len(read) == 2
        assert read[0].index == 4

    def test_clear(self, wal):
        wal.append_entry(LogEntry(term=1, index=1))
        wal.save_state(1, None, 0)
        wal.save_snapshot({"a": "1"}, 1, 1)
        wal.clear()

        assert wal.read_entries() == []
        assert wal.load_snapshot() is None
        state = wal.load_state()
        assert state["current_term"] == 0

    def test_corrupt_wal_entry_skipped(self, wal):
        wal.append_entry(LogEntry(term=1, index=1))
        # Append corrupt line
        with open(wal.wal_path, "a") as f:
            f.write("not valid json\n")
        wal.append_entry(LogEntry(term=1, index=2))

        entries = wal.read_entries()
        assert len(entries) == 2  # corrupt line skipped

    def test_append_empty_list(self, wal):
        wal.append_entries([])
        assert wal.read_entries() == []
