"""Concurrent TCP server for peer search and chunk-transfer requests."""

from __future__ import annotations

import socket
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from p2p.chunker import read_chunk
from p2p.config import (
    DEFAULT_ACCEPT_TIMEOUT,
    DEFAULT_MAX_WORKERS,
    DEFAULT_SOCKET_TIMEOUT,
)
from p2p.indexer import Indexer
from p2p.protocol import ProtocolError, recv_message, send_message

class TCPServer:
    """Serve framed requests using a bounded pool of connection workers.

    The server supports ``PING``, ``SEARCH``, ``FILE_INFO``, and ``GET_CHUNK``
    requests. File data is read from the supplied :class:`Indexer`.

    :ivar host: IPv4 interface on which the server listens.
    :ivar port: Configured TCP port; zero requests an ephemeral port.
    :ivar indexer: Catalog used to answer file requests.
    :ivar max_workers: Maximum concurrent connection handlers.
    :ivar socket_timeout: Timeout for reads on accepted connections.
    :ivar accept_timeout: Timeout for each accept-loop poll.
    """

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        indexer: Indexer | None = None,
        max_workers: int = DEFAULT_MAX_WORKERS,
        socket_timeout: float = DEFAULT_SOCKET_TIMEOUT,
        accept_timeout: float = DEFAULT_ACCEPT_TIMEOUT,
    ) -> None:
        """Configure the TCP listener.

        :param host: Local IPv4 address to bind.
        :param port: TCP port to bind; zero selects an available port.
        :param indexer: Catalog used for search and file requests.
        :param max_workers: Maximum number of concurrent handlers.
        :param socket_timeout: Accepted-connection read timeout in seconds.
        :param accept_timeout: Listener polling timeout in seconds.
        :raises ValueError: If ``max_workers`` is not positive.
        """
        if max_workers <= 0:
            raise ValueError("max_workers must be positive")
        self.host = host
        self.port = port
        self.indexer = indexer
        self.max_workers = max_workers
        self.socket_timeout = socket_timeout
        self.accept_timeout = accept_timeout

        self._sock: socket.socket | None = None
        self._stop_event = threading.Event()
        self._loop_thread: threading.Thread | None = None
        self._executor: ThreadPoolExecutor | None = None
        self._active_conns: set[socket.socket] = set()
        self._conns_lock = threading.Lock()

    @property
    def address(self) -> tuple[str, int]:
        """Return the bound IPv4 address and TCP port.

        :raises RuntimeError: If the server has not bound its socket.
        """
        if self._sock is None:
            raise RuntimeError("Server socket is not bound")
        addr = self._sock.getsockname()
        return (str(addr[0]), int(addr[1]))

    @property
    def is_running(self) -> bool:
        """Return whether the TCP accept-loop thread is active."""
        return self._loop_thread is not None and self._loop_thread.is_alive()

    def listen(self, backlog: int = 64) -> tuple[str, int]:
        """Bind the socket and begin listening without starting workers.

        :param backlog: Maximum pending connection queue length.
        :returns: The bound IPv4 address and TCP port.
        :raises OSError: If the socket cannot bind or listen.
        """
        if self._sock is not None:
            return self.address

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.settimeout(self.accept_timeout)
        sock.bind((self.host, self.port))
        sock.listen(backlog)
        self._sock = sock
        return self.address

    def start(self, backlog: int = 64) -> tuple[str, int]:
        """Start the worker pool and background accept loop.

        :param backlog: Maximum pending connection queue length.
        :returns: The bound IPv4 address and TCP port.
        :raises OSError: If the socket cannot bind or listen.
        """
        if self.is_running:
            return self.address

        self._stop_event.clear()
        addr = self.listen(backlog=backlog)
        self._executor = ThreadPoolExecutor(
            max_workers=self.max_workers,
            thread_name_prefix="p2p-conn",
        )
        self._loop_thread = threading.Thread(
            target=self._accept_loop,
            name="p2p-accept",
            daemon=True,
        )
        self._loop_thread.start()
        return addr

    def _accept_loop(self) -> None:
        """Accept connections and submit them to the worker pool."""
        assert self._sock is not None
        assert self._executor is not None

        while not self._stop_event.is_set():
            try:
                conn, _ = self._sock.accept()
            except TimeoutError:
                continue
            except OSError:
                if self._stop_event.is_set():
                    break
                continue

            if self._stop_event.is_set():
                conn.close()
                break

            with self._conns_lock:
                self._active_conns.add(conn)

            try:
                self._executor.submit(self._run_connection, conn)
            except RuntimeError:
                with self._conns_lock:
                    self._active_conns.discard(conn)
                conn.close()
                break

    def _run_connection(self, conn: socket.socket) -> None:
        """Track one connection and remove it from the active set on exit."""
        try:
            self.handle_connection(conn)
        finally:
            with self._conns_lock:
                self._active_conns.discard(conn)

    def _handle_search(self, header: dict[str, Any]) -> tuple[dict[str, Any], bytes]:
        if self.indexer is None:
            return {"type": "ERROR", "error": "Indexer not configured"}, b""

        raw_query = header.get("query", "")
        if not isinstance(raw_query, str):
            return {"type": "ERROR", "error": "Field 'query' must be a string"}, b""

        matches = self.indexer.search(raw_query)
        return {
            "type": "SEARCH_RESULTS",
            "query": raw_query,
            "results": [meta.to_summary() for meta in matches],
        }, b""

    def _handle_file_info(self, header: dict[str, Any]) -> tuple[dict[str, Any], bytes]:
        if self.indexer is None:
            return {"type": "ERROR", "error": "Indexer not configured"}, b""

        file_id = header.get("file_id")
        if not isinstance(file_id, str) or not file_id:
            return {"type": "ERROR", "error": "Field 'file_id' must be a non-empty string"}, b""

        meta = self.indexer.get_by_id(file_id)
        if meta is None:
            return {"type": "ERROR", "error": f"Unknown file_id: {file_id}"}, b""

        return {
            "type": "FILE_INFO_RESPONSE",
            "file": meta.to_info(),
        }, b""

    def _handle_get_chunk(self, header: dict[str, Any]) -> tuple[dict[str, Any], bytes]:
        if self.indexer is None:
            return {"type": "ERROR", "error": "Indexer not configured"}, b""

        file_id = header.get("file_id")
        if not isinstance(file_id, str) or not file_id:
            return {"type": "ERROR", "error": "Field 'file_id' must be a non-empty string"}, b""

        chunk_index = header.get("chunk_index")
        if not isinstance(chunk_index, int) or isinstance(chunk_index, bool):
            return {"type": "ERROR", "error": "Field 'chunk_index' must be an integer"}, b""

        meta = self.indexer.get_by_id(file_id)
        if meta is None:
            return {"type": "ERROR", "error": f"Unknown file_id: {file_id}"}, b""

        if chunk_index < 0 or chunk_index >= meta.chunk_count:
            return {
                "type": "ERROR",
                "error": f"chunk_index {chunk_index} out of range [0, {meta.chunk_count})",
            }, b""

        try:
            chunk_bytes = read_chunk(meta.path, chunk_index, meta.chunk_size)
        except (OSError, IndexError, ValueError) as exc:
            return {"type": "ERROR", "error": f"Failed to read chunk: {exc}"}, b""

        return {
            "type": "CHUNK_DATA",
            "file_id": file_id,
            "chunk_index": chunk_index,
        }, chunk_bytes

    def handle_message(
        self,
        header: dict[str, Any],
        payload: bytes,
    ) -> tuple[dict[str, Any], bytes]:
        """Route a decoded request and return its response frame.

        :param header: Decoded JSON request header.
        :param payload: Raw request body; currently unused by supported routes.
        :returns: Response header and binary response payload.
        """
        del payload
        msg_type = header.get("type")

        if msg_type == "PING":
            return {"type": "PONG"}, b""
        if msg_type == "SEARCH":
            return self._handle_search(header)
        if msg_type == "FILE_INFO":
            return self._handle_file_info(header)
        if msg_type == "GET_CHUNK":
            return self._handle_get_chunk(header)

        return {
            "type": "ERROR",
            "error": f"Unsupported message type: {msg_type!r}",
        }, b""

    def handle_connection(self, conn: socket.socket) -> None:
        """Handle framed requests on a connection until EOF or shutdown.

        :param conn: Accepted TCP connection. The method closes it on return.
        """
        conn.settimeout(self.socket_timeout)
        try:
            while not self._stop_event.is_set():
                try:
                    header, payload = recv_message(conn)
                except TimeoutError:
                    continue
                except ProtocolError as exc:
                    if "Unexpected EOF" in str(exc) and "(0/" in str(exc):
                        break
                    if not self._stop_event.is_set():
                        send_message(conn, {"type": "ERROR", "error": str(exc)}, b"")
                    break

                resp_header, resp_payload = self.handle_message(header, payload)
                send_message(conn, resp_header, resp_payload)
        except OSError:
            pass
        finally:
            conn.close()

    def stop(self, timeout: float = 3.0) -> None:
        """Stop accepting connections and close active sockets.

        :param timeout: Maximum wait in seconds for the accept-loop thread.
        """
        self._stop_event.set()

        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None

        with self._conns_lock:
            open_conns = list(self._active_conns)
            self._active_conns.clear()

        for conn in open_conns:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                conn.close()
            except OSError:
                pass

        if self._loop_thread is not None and self._loop_thread.is_alive():
            self._loop_thread.join(timeout=timeout)
        self._loop_thread = None

        if self._executor is not None:
            self._executor.shutdown(wait=True, cancel_futures=True)
            self._executor = None