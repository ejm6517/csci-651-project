from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Callable

DEFAULT_PEER_TTL: float = 15.0

PeerAddress = tuple[str, int]


@dataclass(frozen=True)
class PeerInfo:
    """Snapshot of a known remote peer."""

    peer_id: str
    host: str
    tcp_port: int
    last_seen: float

    @property
    def address(self) -> PeerAddress:
        return (self.host, self.tcp_port)


class PeerStore:
    """Thread-safe registry of active remote peers with TTL expiration."""

    def __init__(
        self,
        ttl: float = DEFAULT_PEER_TTL,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if ttl <= 0:
            raise ValueError("ttl must be positive")
        self.ttl = ttl
        self._clock = clock
        self._lock = threading.Lock()
        self._peers: dict[PeerAddress, PeerInfo] = {}

    def upsert(
        self,
        peer_id: str,
        host: str,
        tcp_port: int,
        seen_at: float | None = None,
    ) -> PeerInfo:
        """Insert or refresh a peer entry and return its current PeerInfo."""
        if not peer_id:
            raise ValueError("peer_id must be non-empty")
        if not host:
            raise ValueError("host must be non-empty")
        if tcp_port <= 0 or tcp_port > 65535:
            raise ValueError("tcp_port must be in range 1..65535")

        timestamp = self._clock() if seen_at is None else seen_at
        info = PeerInfo(
            peer_id=peer_id,
            host=host,
            tcp_port=tcp_port,
            last_seen=timestamp,
        )
        with self._lock:
            self._peers[(host, tcp_port)] = info
            return info

    def remove(self, host: str, tcp_port: int) -> bool:
        """Remove a peer by address. Returns True if it existed."""
        with self._lock:
            return self._peers.pop((host, tcp_port), None) is not None

    def get(self, host: str, tcp_port: int) -> PeerInfo | None:
        """Return PeerInfo for an address if present, else None."""
        with self._lock:
            return self._peers.get((host, tcp_port))

    def prune_expired(self, now: float | None = None) -> list[PeerInfo]:
        """Remove and return peers whose last_seen is older than ttl."""
        current = self._clock() if now is None else now
        cutoff = current - self.ttl
        expired: list[PeerInfo] = []

        with self._lock:
            stale_keys = [
                addr for addr, info in self._peers.items() if info.last_seen < cutoff
            ]
            for addr in stale_keys:
                expired.append(self._peers.pop(addr))
        return expired

    def list_peers(self, prune: bool = True) -> list[PeerInfo]:
        """Return a snapshot list of active peers, optionally pruning stale entries first."""
        if prune:
            self.prune_expired()
        with self._lock:
            return list(self._peers.values())

    def __len__(self) -> int:
        with self._lock:
            return len(self._peers)