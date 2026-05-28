#!/usr/bin/env python3
"""
Cluster Demo — Start a 3-node RaftKV cluster and demonstrate operations.

Usage:
    # Terminal 1:
    raftkv start --node-id node-1 --port 8001 --peers "localhost:8002,localhost:8003"

    # Terminal 2:
    raftkv start --node-id node-2 --port 8002 --peers "localhost:8001,localhost:8003"

    # Terminal 3:
    raftkv start --node-id node-3 --port 8003 --peers "localhost:8001,localhost:8002"

    # Terminal 4 (this script):
    python examples/cluster_demo.py
"""

import asyncio
import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from raftkv.client import RaftKVClient


async def main() -> None:
    nodes = ["http://localhost:8001", "http://localhost:8002", "http://localhost:8003"]

    async with RaftKVClient(nodes) as client:
        print("=== RaftKV Cluster Demo ===\n")

        # Check cluster status
        status = await client.status()
        print(f"Leader: {status.get('leader_id', 'unknown')}")
        print(f"Term: {status.get('current_term', 0)}")
        print(f"Cluster size: {status.get('cluster_size', 0)}\n")

        # Write some data
        print("--- Writing data ---")
        test_data = {
            "name": "RaftKV",
            "version": "1.0.0",
            "language": "Python",
            "algorithm": "Raft Consensus",
            "consistency": "Strong (linearizable)",
        }

        for key, value in test_data.items():
            success = await client.put(key, value)
            print(f"  PUT {key}={value} -> {'✓' if success else '✗'}")

        print()

        # Read data back
        print("--- Reading data ---")
        for key in test_data:
            value = await client.get(key)
            print(f"  GET {key} -> {value}")

        print()

        # List all keys
        keys = await client.list_keys()
        print(f"--- All keys ({len(keys)}) ---")
        for key in keys:
            print(f"  {key}")

        print()

        # Delete a key
        print("--- Deleting 'version' ---")
        success = await client.delete("version")
        print(f"  DELETE version -> {'✓' if success else '✗'}")

        # Verify deletion
        value = await client.get("version")
        print(f"  GET version -> {value} (should be None)")

        print("\n=== Demo complete! ===")


if __name__ == "__main__":
    asyncio.run(main())
