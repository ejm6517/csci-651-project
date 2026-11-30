from __future__ import annotations

import socket
from typing import Any

from p2p.protocol import ProtocolError, recv_message, send_message

DEFAULT_SOCKET_TIMEOUT: float = 5.0


class SingleThreadedTCPServer:
    """Minimal single-threaded TCP server handling framed messages."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        socket_timeout: float = DEFAULT_SOCKET_TIMEOUT,
    ) -> None:
        self.host = host
        self.port = port
        self.socket_timeout = socket_timeout
        self._sock: socket.socket | None = None

    @property
    def address(self) -> tuple[str, int]:
        """Return the bound (host, port) tuple after listen() is called."""
        if self._sock is None:
            raise RuntimeError("Server socket is not bound")
        addr = self._sock.getsockname()
        return (str(addr[0]), int(addr[1]))

    def listen(self, backlog: int = 16) -> tuple[str, int]:
        """Bind and start listening on the configured host and port."""
        if self._sock is not None:
            return self.address

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        sock.listen(backlog)
        self._sock = sock
        return self.address

    def handle_message(self, header: dict[str, Any], payload: bytes) -> tuple[dict[str, Any], bytes]:
        """Route a single decoded frame and return (response_header, response_payload)."""
        del payload  # Unused in PING/PONG skeleton
        msg_type = header.get("type")

        if msg_type == "PING":
            return {"type": "PONG"}, b""

        return {
            "type": "ERROR",
            "error": f"Unsupported message type: {msg_type!r}",
        }, b""

    def handle_connection(self, conn: socket.socket) -> None:
        """Process framed messages on a single connection until client EOF."""
        conn.settimeout(self.socket_timeout)
        try:
            while True:
                try:
                    header, payload = recv_message(conn)
                except ProtocolError as exc:
                    # EOF after zero bytes indicates normal client disconnect; otherwise report error.
                    if "Unexpected EOF" in str(exc) and "(0/" in str(exc):
                        break
                    send_message(conn, {"type": "ERROR", "error": str(exc)}, b"")
                    break

                resp_header, resp_payload = self.handle_message(header, payload)
                send_message(conn, resp_header, resp_payload)
        except OSError:
            pass
        finally:
            conn.close()

    def serve_once(self) -> None:
        """Accept and serve one client connection synchronously."""
        if self._sock is None:
            self.listen()
        assert self._sock is not None

        conn, _ = self._sock.accept()
        self.handle_connection(conn)

    def close(self) -> None:
        """Close the listening socket if open."""
        if self._sock is not None:
            self._sock.close()
            self._sock = None