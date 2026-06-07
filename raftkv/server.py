"""HTTP server — Client API + Raft RPC endpoints."""

from __future__ import annotations

import json
import logging
from typing import Any

from aiohttp import web

from .config import RaftConfig
from .consensus import RaftNode

logger = logging.getLogger(__name__)


def create_app(node: RaftNode) -> web.Application:
    """Create the aiohttp application with all routes."""
    app = web.Application()
    app["node"] = node

    # RPC routes
    app.router.add_post("/raft/vote", handle_vote)
    app.router.add_post("/raft/append", handle_append)
    app.router.add_get("/raft/status", handle_raft_status)

    # Client KV routes
    app.router.add_get("/kv", handle_list_keys)
    app.router.add_get("/kv/{key}", handle_get)
    app.router.add_put("/kv/{key}", handle_put)
    app.router.add_delete("/kv/{key}", handle_delete)

    # Cluster routes
    app.router.add_get("/cluster/status", handle_cluster_status)
    app.router.add_get("/cluster/leader", handle_leader)

    # Health
    app.router.add_get("/health", handle_health)

    # Lifecycle
    app.on_startup.append(on_startup)
    app.on_shutdown.append(on_shutdown)

    return app


async def on_startup(app: web.Application) -> None:
    node: RaftNode = app["node"]
    await node.start()


async def on_shutdown(app: web.Application) -> None:
    node: RaftNode = app["node"]
    await node.stop()


# ---------- Raft RPC Handlers ----------

async def handle_vote(request: web.Request) -> web.Response:
    """Handle RequestVote RPC."""
    node: RaftNode = request.app["node"]
    data = await request.json()
    result = node.handle_vote_request(
        term=data["term"],
        candidate_id=data["candidate_id"],
        last_log_index=data["last_log_index"],
        last_log_term=data["last_log_term"],
    )
    return web.json_response(result)


async def handle_append(request: web.Request) -> web.Response:
    """Handle AppendEntries RPC."""
    node: RaftNode = request.app["node"]
    data = await request.json()
    result = node.handle_append_entries(
        term=data["term"],
        leader_id=data["leader_id"],
        prev_log_index=data["prev_log_index"],
        prev_log_term=data["prev_log_term"],
        entries=data.get("entries", []),
        leader_commit=data["leader_commit"],
    )
    return web.json_response(result)


async def handle_raft_status(request: web.Request) -> web.Response:
    """Get Raft node status."""
    node: RaftNode = request.app["node"]
    return web.json_response(node.get_status())


# ---------- Client KV Handlers ----------

async def handle_get(request: web.Request) -> web.Response:
    """GET /kv/{key} — Read a value."""
    node: RaftNode = request.app["node"]
    key = request.match_info["key"]

    value, is_leader = node.read(key)
    if not is_leader:
        leader = node.leader_id
        if leader:
            # Find the leader's address
            for peer_addr in node.peers:
                if True:  # We don't know which address maps to which ID easily
                    pass
            return web.json_response(
                {"error": "Not leader", "leader_id": leader},
                status=307,
            )
        return web.json_response({"error": "No leader elected"}, status=503)

    if value is None:
        return web.json_response({"error": f"Key '{key}' not found"}, status=404)

    return web.json_response({"key": key, "value": value})


async def handle_put(request: web.Request) -> web.Response:
    """PUT /kv/{key} — Set a value."""
    node: RaftNode = request.app["node"]
    key = request.match_info["key"]

    try:
        data = await request.json()
        value = data.get("value", "")
    except json.JSONDecodeError:
        body = await request.text()
        value = body

    success, message = await node.propose({"op": "put", "key": key, "value": str(value)})

    if success:
        return web.json_response({"key": key, "value": str(value), "status": "committed"})
    return web.json_response({"error": message}, status=503)


async def handle_delete(request: web.Request) -> web.Response:
    """DELETE /kv/{key} — Delete a key."""
    node: RaftNode = request.app["node"]
    key = request.match_info["key"]

    success, message = await node.propose({"op": "delete", "key": key})

    if success:
        return web.json_response({"key": key, "status": "deleted"})
    return web.json_response({"error": message}, status=503)


async def handle_list_keys(request: web.Request) -> web.Response:
    """GET /kv — List all keys."""
    node: RaftNode = request.app["node"]

    if node.state.value != "leader":
        return web.json_response(
            {"error": "Not leader", "leader_id": node.leader_id},
            status=307,
        )

    data = node.store.get_all()
    return web.json_response({
        "keys": list(data.keys()),
        "count": len(data),
        "data": data,
    })


# ---------- Cluster Handlers ----------

async def handle_cluster_status(request: web.Request) -> web.Response:
    """GET /cluster/status — Cluster health overview."""
    node: RaftNode = request.app["node"]
    status = node.get_status()
    peers_status = {}
    for addr, peer_state in node.peers.items():
        peers_status[addr] = {
            "next_index": peer_state.next_index,
            "match_index": peer_state.match_index,
            "rpc_failures": peer_state.rpc_failures,
        }
    status["peers_detail"] = peers_status
    return web.json_response(status)


async def handle_leader(request: web.Request) -> web.Response:
    """GET /cluster/leader — Current leader info."""
    node: RaftNode = request.app["node"]
    return web.json_response({
        "leader_id": node.leader_id,
        "is_leader": node.state.value == "leader",
        "current_term": node.current_term,
    })


async def handle_health(request: web.Request) -> web.Response:
    """GET /health — Health check."""
    node: RaftNode = request.app["node"]
    return web.json_response({
        "status": "healthy",
        "node_id": node.node_id,
        "state": node.state.value,
        "term": node.current_term,
    })


def run_server(config: RaftConfig) -> None:
    """Run the RaftKV server."""
    node = RaftNode(config)
    app = create_app(node)

    logging.basicConfig(
        level=getattr(logging, config.log_level),
        format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
    )

    logger.info(f"Starting RaftKV node {config.node_id} on port {config.port}")
    logger.info(f"Peers: {config.peer_addresses}")
    web.run_app(app, host=config.host, port=config.port, print=None)
