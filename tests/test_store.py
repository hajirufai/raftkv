"""Tests for KV store state machine."""

import pytest
from raftkv.store import KVStore
from raftkv.log import LogEntry, EntryType


class TestKVStore:
    def test_empty_store(self, kv_store):
        assert kv_store.size == 0
        assert kv_store.last_applied == 0
        assert kv_store.get("any") is None

    def test_apply_put(self, kv_store):
        entry = LogEntry(term=1, index=1, command={"op": "put", "key": "x", "value": "42"})
        result = kv_store.apply(entry)
        assert result["status"] == "ok"
        assert result["op"] == "put"
        assert kv_store.get("x") == "42"
        assert kv_store.last_applied == 1

    def test_apply_put_overwrite(self, kv_store):
        kv_store.apply(LogEntry(term=1, index=1, command={"op": "put", "key": "x", "value": "old"}))
        result = kv_store.apply(LogEntry(term=1, index=2, command={"op": "put", "key": "x", "value": "new"}))
        assert result["previous"] == "old"
        assert kv_store.get("x") == "new"

    def test_apply_delete(self, kv_store):
        kv_store.apply(LogEntry(term=1, index=1, command={"op": "put", "key": "x", "value": "42"}))
        result = kv_store.apply(LogEntry(term=1, index=2, command={"op": "delete", "key": "x"}))
        assert result["status"] == "ok"
        assert result["existed"] is True
        assert result["previous"] == "42"
        assert kv_store.get("x") is None

    def test_apply_delete_nonexistent(self, kv_store):
        result = kv_store.apply(LogEntry(term=1, index=1, command={"op": "delete", "key": "missing"}))
        assert result["status"] == "ok"
        assert result["existed"] is False

    def test_apply_noop(self, kv_store):
        entry = LogEntry(term=1, index=1, entry_type=EntryType.NOOP)
        result = kv_store.apply(entry)
        assert result["status"] == "ok"
        assert result["op"] == "noop"
        assert kv_store.size == 0

    def test_apply_unknown_op(self, kv_store):
        entry = LogEntry(term=1, index=1, command={"op": "invalid"})
        result = kv_store.apply(entry)
        assert result["status"] == "error"

    def test_apply_already_applied(self, kv_store):
        kv_store.apply(LogEntry(term=1, index=1, command={"op": "put", "key": "x", "value": "1"}))
        result = kv_store.apply(LogEntry(term=1, index=1, command={"op": "put", "key": "x", "value": "2"}))
        assert result["status"] == "already_applied"
        assert kv_store.get("x") == "1"  # Not overwritten

    def test_apply_entries(self, kv_store):
        entries = [
            LogEntry(term=1, index=1, command={"op": "put", "key": "a", "value": "1"}),
            LogEntry(term=1, index=2, command={"op": "put", "key": "b", "value": "2"}),
            LogEntry(term=1, index=3, command={"op": "put", "key": "c", "value": "3"}),
        ]
        results = kv_store.apply_entries(entries)
        assert len(results) == 3
        assert all(r["status"] == "ok" for r in results)
        assert kv_store.size == 3
        assert kv_store.last_applied == 3

    def test_get_all(self, kv_store):
        kv_store.apply(LogEntry(term=1, index=1, command={"op": "put", "key": "a", "value": "1"}))
        kv_store.apply(LogEntry(term=1, index=2, command={"op": "put", "key": "b", "value": "2"}))
        data = kv_store.get_all()
        assert data == {"a": "1", "b": "2"}

    def test_keys(self, kv_store):
        kv_store.apply(LogEntry(term=1, index=1, command={"op": "put", "key": "x", "value": "1"}))
        kv_store.apply(LogEntry(term=1, index=2, command={"op": "put", "key": "y", "value": "2"}))
        assert sorted(kv_store.keys()) == ["x", "y"]

    def test_contains(self, kv_store):
        kv_store.apply(LogEntry(term=1, index=1, command={"op": "put", "key": "x", "value": "1"}))
        assert kv_store.contains("x") is True
        assert kv_store.contains("y") is False

    def test_snapshot_and_restore(self, kv_store):
        kv_store.apply(LogEntry(term=1, index=1, command={"op": "put", "key": "a", "value": "1"}))
        kv_store.apply(LogEntry(term=1, index=2, command={"op": "put", "key": "b", "value": "2"}))

        data, last_index = kv_store.snapshot()
        assert data == {"a": "1", "b": "2"}
        assert last_index == 2

        new_store = KVStore()
        new_store.load_snapshot(data, last_index)
        assert new_store.get("a") == "1"
        assert new_store.get("b") == "2"
        assert new_store.last_applied == 2

    def test_clear(self, kv_store):
        kv_store.apply(LogEntry(term=1, index=1, command={"op": "put", "key": "x", "value": "1"}))
        kv_store.clear()
        assert kv_store.size == 0
        assert kv_store.last_applied == 0

    def test_apply_count(self, kv_store):
        kv_store.apply(LogEntry(term=1, index=1, command={"op": "put", "key": "a", "value": "1"}))
        kv_store.apply(LogEntry(term=1, index=2, command={"op": "put", "key": "b", "value": "2"}))
        assert kv_store.apply_count == 2

    def test_value_conversion_to_string(self, kv_store):
        kv_store.apply(LogEntry(term=1, index=1, command={"op": "put", "key": "num", "value": 42}))
        assert kv_store.get("num") == "42"
