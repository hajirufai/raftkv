"""CLI for RaftKV — start nodes, query cluster, manage keys."""

from __future__ import annotations

import asyncio
import json
import sys
import time

import click
from rich.console import Console
from rich.table import Table
from rich.panel import Panel

from .config import RaftConfig
from .server import run_server
from .client import RaftKVClient

console = Console()


@click.group()
@click.version_option(version="1.0.0")
def cli() -> None:
    """RaftKV — Distributed Key-Value Store with Raft Consensus."""
    pass


@cli.command()
@click.option("--node-id", default="node-1", help="Unique node identifier")
@click.option("--host", default="0.0.0.0", help="Host to bind to")
@click.option("--port", default=8001, type=int, help="Port to listen on")
@click.option("--peers", default="", help="Comma-separated peer addresses (host:port)")
@click.option("--data-dir", default="./data", help="Data directory for persistence")
@click.option("--log-level", default="INFO", help="Logging level")
def start(node_id: str, host: str, port: int, peers: str, data_dir: str,
          log_level: str) -> None:
    """Start a RaftKV node."""
    peer_list = [p.strip() for p in peers.split(",") if p.strip()]
    config = RaftConfig(
        node_id=node_id,
        host=host,
        port=port,
        peers=peer_list,
        data_dir=data_dir,
        log_level=log_level,
    )

    console.print(Panel.fit(
        f"[bold green]RaftKV Node[/bold green]\n"
        f"ID: {node_id}\n"
        f"Listen: {host}:{port}\n"
        f"Peers: {', '.join(peer_list) or 'none (single node)'}",
        title="🚀 Starting",
    ))

    run_server(config)


@cli.command()
@click.option("--node", default="http://localhost:8001", help="Node address")
def status(node: str) -> None:
    """Show node status."""
    async def _status() -> None:
        async with RaftKVClient([node]) as client:
            data = await client.status()

        if "error" in data:
            console.print(f"[red]Error: {data['error']}[/red]")
            return

        state_colors = {
            "leader": "bold green",
            "follower": "yellow",
            "candidate": "bold magenta",
        }
        state = data.get("state", "unknown")
        color = state_colors.get(state, "white")

        table = Table(title="Node Status", show_header=True)
        table.add_column("Property", style="cyan")
        table.add_column("Value")

        table.add_row("Node ID", data.get("node_id", "?"))
        table.add_row("State", f"[{color}]{state.upper()}[/{color}]")
        table.add_row("Term", str(data.get("current_term", 0)))
        table.add_row("Leader", data.get("leader_id") or "none")
        table.add_row("Commit Index", str(data.get("commit_index", 0)))
        table.add_row("Last Applied", str(data.get("last_applied", 0)))
        table.add_row("Log Length", str(data.get("log_length", 0)))
        table.add_row("KV Size", str(data.get("kv_size", 0)))
        table.add_row("Cluster Size", str(data.get("cluster_size", 1)))
        table.add_row("Elections", str(data.get("elections_started", 0)))
        table.add_row("Commits", str(data.get("entries_committed", 0)))
        table.add_row("Heartbeats Sent", str(data.get("heartbeats_sent", 0)))
        table.add_row("Heartbeats Recv", str(data.get("heartbeats_received", 0)))

        console.print(table)

        peers_detail = data.get("peers_detail", {})
        if peers_detail:
            pt = Table(title="Peer Status", show_header=True)
            pt.add_column("Peer", style="cyan")
            pt.add_column("Next Index")
            pt.add_column("Match Index")
            pt.add_column("RPC Failures")

            for addr, pinfo in peers_detail.items():
                pt.add_row(
                    addr,
                    str(pinfo.get("next_index", 0)),
                    str(pinfo.get("match_index", 0)),
                    str(pinfo.get("rpc_failures", 0)),
                )
            console.print(pt)

    asyncio.run(_status())


@cli.command()
@click.argument("key")
@click.option("--node", default="http://localhost:8001", help="Node address")
def get(key: str, node: str) -> None:
    """Get a value by key."""
    async def _get() -> None:
        async with RaftKVClient([node]) as client:
            value = await client.get(key)
        if value is not None:
            console.print(f"[green]{key}[/green] = {value}")
        else:
            console.print(f"[yellow]Key '{key}' not found[/yellow]")

    asyncio.run(_get())


@cli.command()
@click.argument("key")
@click.argument("value")
@click.option("--node", default="http://localhost:8001", help="Node address")
def put(key: str, value: str, node: str) -> None:
    """Set a key-value pair."""
    async def _put() -> None:
        async with RaftKVClient([node]) as client:
            success = await client.put(key, value)
        if success:
            console.print(f"[green]✓[/green] {key} = {value}")
        else:
            console.print(f"[red]✗ Failed to set {key}[/red]")

    asyncio.run(_put())


@cli.command()
@click.argument("key")
@click.option("--node", default="http://localhost:8001", help="Node address")
def delete(key: str, node: str) -> None:
    """Delete a key."""
    async def _delete() -> None:
        async with RaftKVClient([node]) as client:
            success = await client.delete(key)
        if success:
            console.print(f"[green]✓ Deleted '{key}'[/green]")
        else:
            console.print(f"[red]✗ Failed to delete '{key}'[/red]")

    asyncio.run(_delete())


@cli.command(name="list")
@click.option("--node", default="http://localhost:8001", help="Node address")
def list_keys(node: str) -> None:
    """List all keys."""
    async def _list() -> None:
        async with RaftKVClient([node]) as client:
            data = await client.get_all()

        if not data:
            console.print("[yellow]No keys stored[/yellow]")
            return

        table = Table(title=f"Keys ({len(data)} total)", show_header=True)
        table.add_column("Key", style="cyan")
        table.add_column("Value")

        for k, v in sorted(data.items()):
            display_v = v if len(v) <= 80 else v[:77] + "..."
            table.add_row(k, display_v)

        console.print(table)

    asyncio.run(_list())


@cli.command()
@click.option("--node", default="http://localhost:8001", help="Node address")
def cluster(node: str) -> None:
    """Show cluster status."""
    async def _cluster() -> None:
        async with RaftKVClient([node]) as client:
            data = await client.status()

        console.print(Panel.fit(
            f"Leader: {data.get('leader_id', 'none')}\n"
            f"Term: {data.get('current_term', 0)}\n"
            f"Cluster Size: {data.get('cluster_size', 1)}\n"
            f"Majority: {data.get('majority', 1)}",
            title="Cluster Info",
        ))

    asyncio.run(_cluster())


@cli.command()
@click.option("--node", default="http://localhost:8001", help="Node address")
@click.option("--ops", default=100, type=int, help="Number of operations")
def bench(node: str, ops: int) -> None:
    """Run a simple benchmark."""
    async def _bench() -> None:
        async with RaftKVClient([node]) as client:
            console.print(f"Running {ops} PUT + GET operations...")

            # Write benchmark
            start = time.time()
            success_w = 0
            for i in range(ops):
                ok = await client.put(f"bench-{i}", f"value-{i}")
                if ok:
                    success_w += 1
            write_time = time.time() - start

            # Read benchmark
            start = time.time()
            success_r = 0
            for i in range(ops):
                val = await client.get(f"bench-{i}")
                if val is not None:
                    success_r += 1
            read_time = time.time() - start

            # Cleanup
            for i in range(ops):
                await client.delete(f"bench-{i}")

            table = Table(title="Benchmark Results", show_header=True)
            table.add_column("Metric", style="cyan")
            table.add_column("Value")

            table.add_row("Write Ops", f"{success_w}/{ops}")
            table.add_row("Write Time", f"{write_time:.2f}s")
            table.add_row("Write Throughput", f"{ops / write_time:.0f} ops/sec")
            table.add_row("Read Ops", f"{success_r}/{ops}")
            table.add_row("Read Time", f"{read_time:.2f}s")
            table.add_row("Read Throughput", f"{ops / read_time:.0f} ops/sec")

            console.print(table)

    asyncio.run(_bench())


def main() -> None:
    cli()


if __name__ == "__main__":
    main()
