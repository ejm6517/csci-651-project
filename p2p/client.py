from __future__ import annotations

import socket
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import Any

from p2p.peer_store import PeerInfo, PeerStore
from p2p.protocol import ProtocolError, recv_message, send_message

DEFAULT_CLIENT_TIMEOUT: float = 3.0
DEFAULT_SEARCH_WORKERS: int = 8


class ClientError(Exception):
    """Raised when a peer request fails or returns an invalid/error response."""


@dataclass
class SearchResult:
    """Aggregated search hit for a file across one or more remote peers."""

    file_id: str
    filename: str
    size: int
    chunk_size: int
    chunk_count: int
    peers: list[PeerInfo] = field(default_factory=list)


class P2PClient:
    """Client for querying remote peers over TCP."""

    def __init__(
        self,
        peer_store: PeerStore,
        socket_timeout: float = DEFAULT_CLIENT_TIMEOUT,
        max_workers: int = DEFAULT_SEARCH_WORKERS,
    ) -> None:
        if socket_timeout <= 0:
            raise ValueError("socket_timeout must be positive")
        if max_workers <= 0:
            raise ValueError("max_workers must be positive")
        self.peer_store = peer_store
        self.socket_timeout = socket_timeout
        self.max_workers = max_workers

    def send_request(
        self,
        peer: PeerInfo,
        header: dict[str, Any],
        payload: bytes = b"",
    ) -> tuple[dict[str, Any], bytes]:
        """Open a TCP connection to peer, send a framed message, and return the response."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(self.socket_timeout)
        try:
            sock.connect((peer.host, peer.tcp_port))
            send_message(sock, header, payload)
            resp_header, resp_payload = recv_message(sock)
        except (OSError, ProtocolError) as exc:
            raise ClientError(
                f"Request to {peer.host}:{peer.tcp_port} failed: {exc}"
            ) from exc
        finally:
            sock.close()

        if resp_header.get("type") == "ERROR":
            err_msg = resp_header.get("error", "Unknown remote error")
            raise ClientError(f"Remote error from {peer.peer_id}: {err_msg}")

        return resp_header, resp_payload

    def search_peer(self, peer: PeerInfo, query: str) -> list[dict[str, Any]]:
        """Query a single peer for files matching query."""
        resp_header, _ = self.send_request(
            peer,
            {"type": "SEARCH", "query": query},
        )
        if resp_header.get("type") != "SEARCH_RESULTS":
            raise ClientError(
                f"Unexpected search response type {resp_header.get('type')!r} from {peer.peer_id}"
            )

        raw_results = resp_header.get("results")
        if not isinstance(raw_results, list):
            raise ClientError(f"Malformed 'results' list from {peer.peer_id}")

        valid_items: list[dict[str, Any]] = []
        for item in raw_results:
            if not isinstance(item, dict):
                continue
            file_id = item.get("file_id")
            filename = item.get("filename")
            size = item.get("size")
            chunk_size = item.get("chunk_size")
            chunk_count = item.get("chunk_count")
            if (
                isinstance(file_id, str)
                and file_id
                and isinstance(filename, str)
                and isinstance(size, int)
                and not isinstance(size, bool)
                and isinstance(chunk_size, int)
                and not isinstance(chunk_size, bool)
                and isinstance(chunk_count, int)
                and not isinstance(chunk_count, bool)
            ):
                valid_items.append(item)
        return valid_items

    def search(self, query: str) -> list[SearchResult]:
        """Search all known peers concurrently and aggregate matches by file_id."""
        peers = self.peer_store.list_peers(prune=True)
        if not peers:
            return []

        aggregated: dict[str, SearchResult] = {}
        worker_count = min(self.max_workers, len(peers))

        with ThreadPoolExecutor(max_workers=worker_count, thread_name_prefix="p2p-search") as pool:
            future_to_peer = {
                pool.submit(self.search_peer, peer, query): peer
                for peer in peers
            }
            for future in as_completed(future_to_peer):
                peer = future_to_peer[future]
                try:
                    items = future.result()
                except ClientError:
                    # Skip unresponsive or failing peers without aborting other peers.
                    continue

                for item in items:
                    file_id = str(item["file_id"])
                    existing = aggregated.get(file_id)
                    if existing is None:
                        aggregated[file_id] = SearchResult(
                            file_id=file_id,
                            filename=str(item["filename"]),
                            size=int(item["size"]),
                            chunk_size=int(item["chunk_size"]),
                            chunk_count=int(item["chunk_count"]),
                            peers=[peer],
                        )
                    else:
                        if all(
                            (p.host, p.tcp_port) != (peer.host, peer.tcp_port)
                            for p in existing.peers
                        ):
                            existing.peers.append(peer)

        return list(aggregated.values())