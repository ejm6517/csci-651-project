"""Command-line entry point for running a P2P file-sharing node."""

from __future__ import annotations

import argparse
import sys
import uuid
from pathlib import Path
from typing import Sequence

from p2p.cli import P2PShell
from p2p.client import P2PClient
from p2p.config import (
    CHUNK_SIZE,
    DEFAULT_BROADCAST_INTERVAL,
    DEFAULT_DISCOVERY_PORT,
    DEFAULT_DOWNLOAD_DIR,
    DEFAULT_MAX_WORKERS,
    DEFAULT_PEER_TTL,
    DEFAULT_SHARED_DIR,
)
from p2p.discovery import (
    UDPDiscoveryService,
)
from p2p.indexer import Indexer
from p2p.peer_store import PeerStore
from p2p.server import TCPServer


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse options that configure one P2P node.

    :param argv: Optional argument sequence. When omitted, command-line
        arguments are read from ``sys.argv``.
    :returns: Namespace containing peer identity, network, directory, and
        worker settings.
    :raises SystemExit: If arguments are invalid or help is requested.
    """
    parser = argparse.ArgumentParser(
        prog="main.py",
        description="Run a peer-to-peer file-sharing node.",
    )
    parser.add_argument(
        "--peer-id",
        default=f"peer-{uuid.uuid4().hex[:8]}",
        help="Unique identifier for this peer (default: generated).",
    )
    parser.add_argument(
        "--host",
        default="0.0.0.0",
        help="Host interface for the TCP server to bind (default: 0.0.0.0).",
    )
    parser.add_argument(
        "--advertise-host",
        default=None,
        help=(
            "IPv4 address peers should connect to. Defaults to the TCP bind address "
            "when specific, otherwise the UDP announcement's source address."
        ),
    )
    parser.add_argument(
        "--tcp-port",
        type=int,
        default=0,
        help="TCP port for peer search/info/chunk requests (0 for ephemeral).",
    )
    parser.add_argument(
        "--discovery-port",
        type=int,
        default=DEFAULT_DISCOVERY_PORT,
        help=f"UDP port for peer announcements (default: {DEFAULT_DISCOVERY_PORT}).",
    )
    parser.add_argument(
        "--broadcast-addr",
        default="255.255.255.255",
        help="UDP broadcast/target address for announcements (default: 255.255.255.255).",
    )
    parser.add_argument(
        "--broadcast-interval",
        type=float,
        default=DEFAULT_BROADCAST_INTERVAL,
        help=f"Seconds between UDP announcements (default: {DEFAULT_BROADCAST_INTERVAL}).",
    )
    parser.add_argument(
        "--peer-ttl",
        type=float,
        default=DEFAULT_PEER_TTL,
        help=f"Seconds before an unseen peer expires (default: {DEFAULT_PEER_TTL}).",
    )
    parser.add_argument(
        "--shared-dir",
        type=Path,
        default=DEFAULT_SHARED_DIR,
        help=f"Directory of local files to share (default: {DEFAULT_SHARED_DIR}).",
    )
    parser.add_argument(
        "--download-dir",
        type=Path,
        default=DEFAULT_DOWNLOAD_DIR,
        help=f"Directory for downloaded files (default: {DEFAULT_DOWNLOAD_DIR}).",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=CHUNK_SIZE,
        help=f"Chunk size in bytes (default: {CHUNK_SIZE}).",
    )
    parser.add_argument(
        "--max-workers",
        type=int,
        default=DEFAULT_MAX_WORKERS,
        help=f"Maximum TCP server worker threads (default: {DEFAULT_MAX_WORKERS}).",
    )
    return parser.parse_args(argv)


def run_node(args: argparse.Namespace) -> int:
    """Start a node's services and run its interactive shell.

    The shared directory is indexed before the TCP and UDP services start.
    Services are stopped after the shell exits.

    :param args: Options returned by :func:`parse_args`.
    :returns: Zero after a normal shell exit.
    :raises OSError: If a network socket or required directory cannot be
        opened.
    """
    shared_dir = Path(args.shared_dir)
    download_dir = Path(args.download_dir)
    shared_dir.mkdir(parents=True, exist_ok=True)
    download_dir.mkdir(parents=True, exist_ok=True)

    indexer = Indexer(shared_dir=shared_dir, chunk_size=args.chunk_size)
    indexer.scan()

    peer_store = PeerStore(ttl=args.peer_ttl)
    server = TCPServer(
        host=args.host,
        port=args.tcp_port,
        indexer=indexer,
        max_workers=args.max_workers,
    )
    bound_tcp_host, bound_tcp_port = server.start()
    advertised_host = args.advertise_host
    if advertised_host is None and bound_tcp_host != "0.0.0.0":
        advertised_host = bound_tcp_host

    discovery = UDPDiscoveryService(
        peer_id=args.peer_id,
        tcp_port=bound_tcp_port,
        advertised_host=advertised_host,
        peer_store=peer_store,
        discovery_port=args.discovery_port,
        broadcast_address=args.broadcast_addr,
        broadcast_interval=args.broadcast_interval,
    )
    discovery.start()

    client = P2PClient(peer_store=peer_store, download_dir=download_dir)
    shell = P2PShell(
        peer_id=args.peer_id,
        indexer=indexer,
        peer_store=peer_store,
        client=client,
    )

    try:
        shell.run()
    finally:
        discovery.stop()
        server.stop()

    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """Parse arguments and run a node.

    :param argv: Optional command-line arguments; defaults to ``sys.argv``.
    :returns: Process exit status returned by :func:`run_node`.
    """
    args = parse_args(argv)
    return run_node(args)


if __name__ == "__main__":
    sys.exit(main())