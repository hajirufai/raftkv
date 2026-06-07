#!/usr/bin/env python3
"""
Client Example — Basic usage of the RaftKV Python client.

Start at least one node first:
    raftkv start --node-id node-1 --port 8001
"""

import asyncio
import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from raftkv.client import RaftKVClient


async def main() -> None:
    # Connect to one or more nodes
    client = RaftKVClient(["http://localhost:8001"])

    try:
        # Store configuration values
        await client.put("db.host", "postgres.internal")
        await client.put("db.port", "5432")
        await client.put("db.name", "myapp")
        await client.put("cache.ttl", "3600")

        # Read values
        host = await client.get("db.host")
        port = await client.get("db.port")
        print(f"Database: {host}:{port}")

        # List all keys
        keys = await client.list_keys()
        print(f"Keys: {keys}")

        # Get all key-value pairs
        all_data = await client.get_all()
        print(f"All data: {all_data}")

        # Delete a key
        await client.delete("cache.ttl")
        remaining = await client.list_keys()
        print(f"After delete: {remaining}")

        # Check cluster status
        status = await client.status()
        print(f"Node: {status.get('node_id')}, State: {status.get('state')}")

    finally:
        await client.close()


if __name__ == "__main__":
    asyncio.run(main())
