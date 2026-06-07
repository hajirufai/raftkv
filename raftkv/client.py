"""Python client library for RaftKV."""

from __future__ import annotations

import aiohttp
import asyncio
from typing import Any


class RaftKVClient:
    """Async client for the RaftKV cluster."""

    def __init__(self, nodes: list[str]) -> None:
        """Initialize with a list of node addresses (host:port)."""
        self.nodes = [n if n.startswith("http") else f"http://{n}" for n in nodes]
        self._leader_url: str | None = None
        self._session: aiohttp.ClientSession | None = None

    async def __aenter__(self) -> "RaftKVClient":
        self._session = aiohttp.ClientSession()
        return self

    async def __aexit__(self, *args: Any) -> None:
        if self._session:
            await self._session.close()
            self._session = None

    async def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None:
            self._session = aiohttp.ClientSession()
        return self._session

    async def _find_leader(self) -> str | None:
        """Discover the current leader by querying nodes."""
        session = await self._ensure_session()
        for node_url in self.nodes:
            try:
                async with session.get(
                    f"{node_url}/cluster/leader",
                    timeout=aiohttp.ClientTimeout(total=2.0),
                ) as resp:
                    data = await resp.json()
                    if data.get("is_leader"):
                        self._leader_url = node_url
                        return node_url
            except Exception:
                continue
        return None

    async def _request(self, method: str, path: str, **kwargs: Any) -> dict:
        """Make a request, auto-discovering leader if needed."""
        session = await self._ensure_session()

        # Try leader first, then all nodes
        urls_to_try = []
        if self._leader_url:
            urls_to_try.append(self._leader_url)
        urls_to_try.extend(u for u in self.nodes if u != self._leader_url)

        last_error = None
        for url in urls_to_try:
            try:
                async with session.request(
                    method, f"{url}{path}",
                    timeout=aiohttp.ClientTimeout(total=5.0),
                    **kwargs,
                ) as resp:
                    data = await resp.json()
                    if resp.status == 307:
                        # Not leader, try next
                        self._leader_url = None
                        continue
                    if resp.status < 500:
                        self._leader_url = url
                        return data
            except Exception as e:
                last_error = e
                continue

        raise ConnectionError(f"All nodes unavailable: {last_error}")

    async def get(self, key: str) -> str | None:
        """Get a value by key."""
        try:
            data = await self._request("GET", f"/kv/{key}")
            return data.get("value")
        except Exception:
            return None

    async def put(self, key: str, value: str) -> bool:
        """Set a key-value pair."""
        data = await self._request("PUT", f"/kv/{key}", json={"value": value})
        return data.get("status") == "committed"

    async def delete(self, key: str) -> bool:
        """Delete a key."""
        data = await self._request("DELETE", f"/kv/{key}")
        return data.get("status") == "deleted"

    async def list_keys(self) -> list[str]:
        """List all keys."""
        data = await self._request("GET", "/kv")
        return data.get("keys", [])

    async def get_all(self) -> dict[str, str]:
        """Get all key-value pairs."""
        data = await self._request("GET", "/kv")
        return data.get("data", {})

    async def status(self) -> dict:
        """Get cluster status from any reachable node."""
        session = await self._ensure_session()
        for url in self.nodes:
            try:
                async with session.get(
                    f"{url}/cluster/status",
                    timeout=aiohttp.ClientTimeout(total=2.0),
                ) as resp:
                    return await resp.json()
            except Exception:
                continue
        return {"error": "All nodes unreachable"}

    async def close(self) -> None:
        if self._session:
            await self._session.close()
            self._session = None
