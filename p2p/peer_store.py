"""Store discovered peers and expire entries that stop announcing."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Callable

from p2p.config import DEFAULT_PEER_TTL

#: Peer TCP endpoint represented as ``(host, port)``.
PeerAddress = tuple[str, int]


@dataclass(frozen=True)
class PeerInfo:
    """Immutable snapshot of a discovered peer.

    :ivar peer_id: Peer's unique identifier from its discovery announcement.
    :ivar host: IPv4 address to use for TCP connections.
    :ivar tcp_port: Peer's TCP listening port.
    :ivar last_seen: Monotonic timestamp of the most recent announcement.
    """

    peer_id: str
    host: str
    tcp_port: int
    last_seen: float

    @property
    def address(self) -> PeerAddress:
        """Return the peer's TCP host and port."""
        return (self.host, self.tcp_port)


class PeerStore:
    """Thread-safe registry of peers, keyed by their TCP address.

    Entries are refreshed by discovery announcements and can be pruned after
    they have not been seen for :attr:`ttl` seconds.

    :ivar ttl: Maximum age in seconds for a peer entry.
    """

    def __init__(
        self,
        ttl: float = DEFAULT_PEER_TTL,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Create an empty registry.

        :param ttl: Peer lifetime in seconds.
        :param clock: Monotonic clock used to timestamp and expire peers.
        :raises ValueError: If ``ttl`` is not positive.
        """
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
        """Insert or refresh a peer by TCP address.

        :param peer_id: Peer's unique identifier.
        :param host: Peer's connectable IPv4 address.
        :param tcp_port: Peer's TCP listening port.
        :param seen_at: Optional timestamp; defaults to the configured clock.
        :returns: The stored peer snapshot.
        :raises ValueError: If the peer ID, host, or port is invalid.
        """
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
        """Remove a peer by TCP address.

        :param host: Peer address to remove.
        :param tcp_port: Peer port to remove.
        :returns: ``True`` if an entry existed at that address.
        """
        with self._lock:
            return self._peers.pop((host, tcp_port), None) is not None

    def get(self, host: str, tcp_port: int) -> PeerInfo | None:
        """Look up a peer by TCP address.

        :param host: Peer address to look up.
        :param tcp_port: Peer port to look up.
        :returns: The peer snapshot, or ``None`` if it is not registered.
        """
        with self._lock:
            return self._peers.get((host, tcp_port))

    def prune_expired(self, now: float | None = None) -> list[PeerInfo]:
        """Remove peers older than the configured TTL.

        :param now: Optional current monotonic time, primarily useful for
            deterministic callers and tests.
        :returns: The peer entries removed as expired.
        """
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
        """Return a snapshot of known peers.

        :param prune: Remove expired peers before taking the snapshot.
        :returns: Current peer snapshots.
        """
        if prune:
            self.prune_expired()
        with self._lock:
            return list(self._peers.values())

    def __len__(self) -> int:
        """Return the number of registered peers."""
        with self._lock:
            return len(self._peers)