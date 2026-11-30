"""Discover peers by exchanging UDP announcements containing TCP endpoints."""

from __future__ import annotations

import ipaddress
import json
import socket
import threading
from typing import Any, Literal, overload

from p2p.config import (
    DEFAULT_BROADCAST_INTERVAL,
    DEFAULT_DISCOVERY_PORT,
    DEFAULT_POLL_TIMEOUT,
    MAX_DATAGRAM_BYTES,
)
from p2p.peer_store import PeerStore

def _normalize_advertised_host(host: str) -> str:
    """Validate and normalize a concrete IPv4 address for TCP connections."""
    try:
        address = ipaddress.IPv4Address(host)
    except ipaddress.AddressValueError as exc:
        raise ValueError("advertised_host must be a valid IPv4 address") from exc
    if address.is_unspecified:
        raise ValueError("advertised_host cannot be the unspecified address")
    return str(address)


def encode_announcement(
    peer_id: str,
    tcp_port: int,
    host: str | None = None,
) -> bytes:
    """Encode a UDP discovery announcement as compact UTF-8 JSON.

    :param peer_id: Unique identifier of the announcing peer.
    :param tcp_port: TCP port on which the peer accepts client requests.
    :param host: Optional IPv4 address peers should use for TCP connections.
        When omitted, receivers use the UDP packet's source address.
    :returns: The encoded announcement datagram.
    :raises ValueError: If the peer ID, TCP port, or advertised host is invalid.
    """
    if not peer_id:
        raise ValueError("peer_id must be non-empty")
    if tcp_port <= 0 or tcp_port > 65535:
        raise ValueError("tcp_port must be in range 1..65535")

    payload = {
        "type": "ANNOUNCE",
        "peer_id": peer_id,
        "tcp_port": tcp_port,
    }
    if host is not None:
        payload["host"] = _normalize_advertised_host(host)
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


@overload
def decode_announcement(
    data: bytes,
    *,
    include_host: Literal[False] = False,
) -> tuple[str, int] | None: ...


@overload
def decode_announcement(
    data: bytes,
    *,
    include_host: Literal[True],
) -> tuple[str, int, str | None] | None: ...


def decode_announcement(
    data: bytes,
    *,
    include_host: bool = False,
) -> tuple[str, int] | tuple[str, int, str | None] | None:
    """Decode and validate a peer announcement.

    Announcements from older nodes may omit the host. In that case, the
    three-item result contains ``None`` for the host, allowing callers to use
    the datagram's source address.

    :param data: Received UTF-8 JSON datagram.
    :param include_host: Include the advertised host as a third result item.
    :returns: ``(peer_id, tcp_port)`` by default, or
        ``(peer_id, tcp_port, host)`` when requested. Invalid announcements
        return ``None``.
    """
    try:
        decoded: Any = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None

    if not isinstance(decoded, dict):
        return None
    if decoded.get("type") != "ANNOUNCE":
        return None

    peer_id = decoded.get("peer_id")
    tcp_port = decoded.get("tcp_port")
    if not isinstance(peer_id, str) or not peer_id:
        return None
    if not isinstance(tcp_port, int) or isinstance(tcp_port, bool):
        return None
    if tcp_port <= 0 or tcp_port > 65535:
        return None

    raw_host = decoded.get("host")
    if raw_host is None:
        host = None
    elif isinstance(raw_host, str):
        try:
            host = _normalize_advertised_host(raw_host)
        except ValueError:
            return None
    else:
        return None

    if include_host:
        return peer_id, tcp_port, host
    return peer_id, tcp_port


class UDPDiscoveryService:
    """Announce this node and register peers heard over UDP.

    The listener accepts announcements on all local IPv4 interfaces. The
    beacon sends to ``broadcast_address`` and advertises the TCP endpoint
    supplied at construction.

    :ivar peer_id: Unique ID announced by this node.
    :ivar tcp_port: TCP port serving peer requests.
    :ivar advertised_host: Optional connectable IPv4 address included in
        announcements.
    :ivar peer_store: Registry updated by valid remote announcements.
    :ivar discovery_port: UDP port used for announcements and listening.
    :ivar broadcast_address: UDP destination for periodic announcements.
    :ivar broadcast_interval: Seconds between announcements.
    :ivar poll_timeout: Timeout for listener receive polling.
    """

    def __init__(
        self,
        peer_id: str,
        tcp_port: int,
        peer_store: PeerStore,
        discovery_port: int = DEFAULT_DISCOVERY_PORT,
        broadcast_address: str = "255.255.255.255",
        broadcast_interval: float = DEFAULT_BROADCAST_INTERVAL,
        poll_timeout: float = DEFAULT_POLL_TIMEOUT,
        advertised_host: str | None = None,
    ) -> None:
        """Configure the discovery listener and beacon.

        :param peer_id: Unique identifier for this node.
        :param tcp_port: Bound TCP port peers should connect to.
        :param peer_store: Store to update when peers announce.
        :param discovery_port: UDP listen/send port; ``0`` selects an
            ephemeral listener port.
        :param broadcast_address: IPv4 destination for announcements.
        :param broadcast_interval: Seconds between UDP announcements.
        :param poll_timeout: Listener socket polling timeout in seconds.
        :param advertised_host: Optional connectable IPv4 address. If omitted,
            a receiver uses the UDP sender address.
        :raises ValueError: If an ID, port, interval, or advertised address is
            invalid.
        """
        if not peer_id:
            raise ValueError("peer_id must be non-empty")
        if tcp_port <= 0 or tcp_port > 65535:
            raise ValueError("tcp_port must be in range 1..65535")
        if discovery_port < 0 or discovery_port > 65535:
            raise ValueError("discovery_port must be in range 0..65535")
        if broadcast_interval <= 0:
            raise ValueError("broadcast_interval must be positive")
        if advertised_host is not None:
            advertised_host = _normalize_advertised_host(advertised_host)

        self.peer_id = peer_id
        self.tcp_port = tcp_port
        self.advertised_host = advertised_host
        self.peer_store = peer_store
        self.discovery_port = discovery_port
        self.broadcast_address = broadcast_address
        self.broadcast_interval = broadcast_interval
        self.poll_timeout = poll_timeout

        self._stop_event = threading.Event()
        self._recv_sock: socket.socket | None = None
        self._send_sock: socket.socket | None = None
        self._listener_thread: threading.Thread | None = None
        self._beacon_thread: threading.Thread | None = None

    @property
    def bound_port(self) -> int:
        """Return the UDP listener's bound port.

        :raises RuntimeError: If the listener socket has not been opened.
        """
        if self._recv_sock is None:
            raise RuntimeError("Discovery listener socket is not bound")
        return int(self._recv_sock.getsockname()[1])

    @property
    def is_running(self) -> bool:
        """Return whether both discovery threads are active."""
        listener_alive = self._listener_thread is not None and self._listener_thread.is_alive()
        beacon_alive = self._beacon_thread is not None and self._beacon_thread.is_alive()
        return listener_alive and beacon_alive

    def _open_sockets(self) -> None:
        """Create and bind the UDP listener and beacon sockets."""
        recv_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        recv_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        recv_sock.settimeout(self.poll_timeout)
        recv_sock.bind(("", self.discovery_port))

        send_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        send_sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        send_sock.settimeout(self.poll_timeout)

        self._recv_sock = recv_sock
        self._send_sock = send_sock

    def announce_once(self) -> None:
        """Send one announcement datagram immediately.

        :raises RuntimeError: If the beacon socket has not been initialized.
        :raises OSError: If the datagram cannot be sent.
        """
        if self._send_sock is None:
            raise RuntimeError("Discovery send socket is not initialized")

        packet = encode_announcement(
            self.peer_id,
            self.tcp_port,
            self.advertised_host,
        )
        self._send_sock.sendto(packet, (self.broadcast_address, self.discovery_port))

    def start(self) -> None:
        """Open sockets and start the listener and periodic beacon threads.

        Calling ``start`` on an already running service has no effect.
        :raises OSError: If the listener socket cannot bind.
        """
        if self.is_running:
            return

        self._stop_event.clear()
        self._open_sockets()

        self._listener_thread = threading.Thread(
            target=self._listen_loop,
            name="p2p-udp-listen",
            daemon=True,
        )
        self._beacon_thread = threading.Thread(
            target=self._beacon_loop,
            name="p2p-udp-beacon",
            daemon=True,
        )
        self._listener_thread.start()
        self._beacon_thread.start()

    def _listen_loop(self) -> None:
        """Receive announcements, refresh peers, and prune expired entries."""
        assert self._recv_sock is not None

        while not self._stop_event.is_set():
            try:
                data, addr = self._recv_sock.recvfrom(MAX_DATAGRAM_BYTES)
            except TimeoutError:
                self.peer_store.prune_expired()
                continue
            except OSError:
                if self._stop_event.is_set():
                    break
                continue

            parsed = decode_announcement(data, include_host=True)
            if parsed is None:
                continue

            remote_peer_id, remote_tcp_port, remote_host = parsed
            if remote_peer_id == self.peer_id:
                continue

            self.peer_store.upsert(
                peer_id=remote_peer_id,
                host=remote_host or str(addr[0]),
                tcp_port=remote_tcp_port,
            )
            self.peer_store.prune_expired()

    def _beacon_loop(self) -> None:
        """Send announcements until the service is stopped."""
        while not self._stop_event.is_set():
            try:
                self.announce_once()
            except OSError:
                if self._stop_event.is_set():
                    break

            if self._stop_event.wait(timeout=self.broadcast_interval):
                break

    def stop(self, timeout: float = 2.0) -> None:
        """Signal both threads to stop, close sockets, and join the threads.

        :param timeout: Maximum wait in seconds for each background thread.
        """
        self._stop_event.set()

        if self._recv_sock is not None:
            try:
                self._recv_sock.close()
            except OSError:
                pass
            self._recv_sock = None

        if self._send_sock is not None:
            try:
                self._send_sock.close()
            except OSError:
                pass
            self._send_sock = None

        if self._listener_thread is not None and self._listener_thread.is_alive():
            self._listener_thread.join(timeout=timeout)
        self._listener_thread = None

        if self._beacon_thread is not None and self._beacon_thread.is_alive():
            self._beacon_thread.join(timeout=timeout)
        self._beacon_thread = None