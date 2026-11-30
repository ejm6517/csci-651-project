"""TCP client operations for searching peers and downloading verified files."""

from __future__ import annotations

import queue
import socket
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from p2p.chunker import ChunkAssembler, ChunkVerificationError, FileIntegrityError
from p2p.config import (
    CHUNK_SIZE,
    DEFAULT_CHUNK_RETRIES,
    DEFAULT_CLIENT_TIMEOUT,
    DEFAULT_DOWNLOAD_DIR,
    DEFAULT_DOWNLOAD_WORKERS,
    DEFAULT_SEARCH_WORKERS,
)
from p2p.peer_store import PeerInfo, PeerStore
from p2p.protocol import ProtocolError, recv_message, send_message

class ClientError(Exception):
    """Raised when a peer request or file transfer fails validation."""


@dataclass
class SearchResult:
    """Search hit aggregated across peers that offer identical file content.

    :ivar file_id: SHA-256 ID of the complete file.
    :ivar filename: Filename reported by the first matching peer.
    :ivar size: File length in bytes.
    :ivar chunk_size: Maximum chunk length in bytes.
    :ivar chunk_count: Number of chunks in the file.
    :ivar peers: Peers from which the file can be requested.
    """

    file_id: str
    filename: str
    size: int
    chunk_size: int
    chunk_count: int
    peers: list[PeerInfo] = field(default_factory=list)


@dataclass(frozen=True)
class RemoteFileInfo:
    """Validated file metadata returned by a remote peer.

    :ivar file_id: SHA-256 ID of the complete file.
    :ivar filename: Sanitized basename used for the default output path.
    :ivar size: File length in bytes.
    :ivar chunk_size: Maximum chunk length in bytes.
    :ivar chunk_count: Number of chunks in the file.
    :ivar chunk_hashes: Expected SHA-256 digest for each chunk.
    """

    file_id: str
    filename: str
    size: int
    chunk_size: int
    chunk_count: int
    chunk_hashes: tuple[str, ...]


class P2PClient:
    """Search peers and download files over the framed TCP protocol.

    Searches use the peers in :class:`PeerStore`. Downloads verify every
    chunk and the complete file against SHA-256 hashes supplied by a peer.

    :ivar peer_store: Registry of peers available to search.
    :ivar download_dir: Default destination directory for downloads.
    :ivar socket_timeout: Timeout in seconds for each TCP socket.
    :ivar max_workers: Maximum number of concurrent peer searches.
    """

    def __init__(
        self,
        peer_store: PeerStore,
        download_dir: Path = DEFAULT_DOWNLOAD_DIR,
        socket_timeout: float = DEFAULT_CLIENT_TIMEOUT,
        max_workers: int = DEFAULT_SEARCH_WORKERS,
    ) -> None:
        """Create a client using the supplied peer registry.

        :param peer_store: Registry containing discovered peer endpoints.
        :param download_dir: Default destination for downloaded files.
        :param socket_timeout: Timeout for TCP operations, in seconds.
        :param max_workers: Maximum concurrent peer search requests.
        :raises ValueError: If either timeout or worker count is not positive.
        """
        if socket_timeout <= 0:
            raise ValueError("socket_timeout must be positive")
        if max_workers <= 0:
            raise ValueError("max_workers must be positive")
        self.peer_store = peer_store
        self.download_dir = Path(download_dir)
        self.socket_timeout = socket_timeout
        self.max_workers = max_workers

    def send_request(
        self,
        peer: PeerInfo,
        header: dict[str, Any],
        payload: bytes = b"",
    ) -> tuple[dict[str, Any], bytes]:
        """Send one framed request to a peer and receive its response.

        :param peer: Destination peer address and identity.
        :param header: JSON-serializable request header.
        :param payload: Optional binary request payload.
        :returns: The decoded response header and raw response payload.
        :raises ClientError: If the connection, protocol exchange, or remote
            request fails.
        """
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
        """Search one peer and validate its result records.

        :param peer: Peer to query.
        :param query: Case-insensitive substring query.
        :returns: Valid result dictionaries from the peer.
        :raises ClientError: If the request fails or its response is malformed.
        """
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
        """Search all active peers concurrently and combine duplicate files.

        Peers that fail an individual request are skipped; successful results
        are grouped by file ID so identical files appear once.

        :param query: Case-insensitive substring query; an empty query requests
            all files.
        :returns: Aggregated matches and the peers offering each match.
        """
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

    def fetch_file_info(self, peer: PeerInfo, file_id: str) -> RemoteFileInfo:
        """Retrieve and validate metadata needed for a download.

        :param peer: Peer that should have the requested file.
        :param file_id: Complete-file SHA-256 ID.
        :returns: Validated file metadata and chunk digests.
        :raises ValueError: If ``file_id`` is empty.
        :raises ClientError: If the peer request fails or metadata is invalid.
        """
        if not file_id:
            raise ValueError("file_id must be non-empty")

        resp_header, _ = self.send_request(
            peer,
            {"type": "FILE_INFO", "file_id": file_id},
        )
        if resp_header.get("type") != "FILE_INFO_RESPONSE":
            raise ClientError(
                f"Unexpected FILE_INFO response {resp_header.get('type')!r} from {peer.peer_id}"
            )

        info = resp_header.get("file")
        if not isinstance(info, dict):
            raise ClientError(f"Malformed 'file' payload in FILE_INFO_RESPONSE from {peer.peer_id}")

        resp_file_id = info.get("file_id")
        filename = info.get("filename")
        size = info.get("size")
        chunk_size = info.get("chunk_size", CHUNK_SIZE)
        chunk_count = info.get("chunk_count")
        raw_hashes = info.get("chunk_hashes")

        if (
            not isinstance(resp_file_id, str)
            or not resp_file_id
            or not isinstance(filename, str)
            or not filename
            or not isinstance(size, int)
            or isinstance(size, bool)
            or size < 0
            or not isinstance(chunk_size, int)
            or isinstance(chunk_size, bool)
            or chunk_size <= 0
            or not isinstance(chunk_count, int)
            or isinstance(chunk_count, bool)
            or chunk_count < 0
            or not isinstance(raw_hashes, list)
            or len(raw_hashes) != chunk_count
            or not all(isinstance(h, str) and h for h in raw_hashes)
        ):
            raise ClientError(f"Invalid FILE_INFO fields from {peer.peer_id}")

        safe_name = Path(filename).name
        if not safe_name:
            raise ClientError(f"Invalid filename {filename!r} from {peer.peer_id}")

        return RemoteFileInfo(
            file_id=resp_file_id,
            filename=safe_name,
            size=size,
            chunk_size=chunk_size,
            chunk_count=chunk_count,
            chunk_hashes=tuple(raw_hashes),
        )

    def _fetch_file_info_with_fallback(self, peers: list[PeerInfo], file_id: str) -> RemoteFileInfo:
        """Try peers in order until one returns valid FILE_INFO."""
        last_error: ClientError | None = None
        for peer in peers:
            try:
                return self.fetch_file_info(peer, file_id)
            except ClientError as exc:
                last_error = exc
        raise last_error or ClientError(f"Failed to fetch FILE_INFO for {file_id}")

    def fetch_chunk(self, peer: PeerInfo, file_id: str, chunk_index: int) -> bytes:
        """Request one chunk from a peer.

        :param peer: Peer that should have the requested file.
        :param file_id: Complete-file SHA-256 ID.
        :param chunk_index: Zero-based chunk index.
        :returns: Raw bytes for the requested chunk.
        :raises ValueError: If the file ID is empty or the index is negative.
        :raises ClientError: If the request fails or the response metadata
            does not match the request.
        """
        if not file_id:
            raise ValueError("file_id must be non-empty")
        if chunk_index < 0:
            raise ValueError("chunk_index cannot be negative")

        resp_header, resp_payload = self.send_request(
            peer,
            {
                "type": "GET_CHUNK",
                "file_id": file_id,
                "chunk_index": chunk_index,
            },
        )
        if resp_header.get("type") != "CHUNK_DATA":
            raise ClientError(
                f"Unexpected chunk response {resp_header.get('type')!r} from {peer.peer_id}"
            )
        if resp_header.get("file_id") != file_id or resp_header.get("chunk_index") != chunk_index:
            raise ClientError(
                f"Mismatched CHUNK_DATA metadata from {peer.peer_id}: {resp_header}"
            )
        return resp_payload

    def download_file_sequential(
        self,
        peer: PeerInfo,
        file_id: str,
        output_path: Path | None = None,
    ) -> Path:
        """Download and verify a file sequentially from one peer.

        :param peer: Peer from which to download.
        :param file_id: Complete-file SHA-256 ID.
        :param output_path: Optional destination path; defaults to
            ``download_dir / filename``.
        :returns: Path to the verified downloaded file.
        :raises ClientError: If a request, chunk check, or file-integrity check
            fails. Any partial staging file is removed.
        """
        file_info = self.fetch_file_info(peer, file_id)
        target_path = (
            Path(output_path)
            if output_path is not None
            else self.download_dir / file_info.filename
        )

        assembler = ChunkAssembler(
            output_path=target_path,
            total_size=file_info.size,
            chunk_hashes=list(file_info.chunk_hashes),
            expected_file_hash=file_info.file_id,
            chunk_size=file_info.chunk_size,
        )

        try:
            for chunk_index in range(file_info.chunk_count):
                chunk_data = self.fetch_chunk(peer, file_info.file_id, chunk_index)
                assembler.write_chunk(chunk_index, chunk_data)
            return assembler.finalize()
        except (ClientError, ChunkVerificationError, FileIntegrityError, ValueError) as exc:
            assembler.abort()
            raise ClientError(f"Download failed for {file_id}: {exc}") from exc

    def download_file_parallel(
        self,
        peers: list[PeerInfo],
        file_id: str,
        output_path: Path | None = None,
        max_workers: int = DEFAULT_DOWNLOAD_WORKERS,
        max_retries: int = DEFAULT_CHUNK_RETRIES,
    ) -> Path:
        """Download and verify chunks concurrently across available peers.

        Each chunk is assigned to a peer in turn and retried after a request
        failure or digest mismatch. A final SHA-256 check protects against
        inconsistent metadata or assembly errors.

        :param peers: Candidate peers that may provide the file.
        :param file_id: Complete-file SHA-256 ID.
        :param output_path: Optional destination path; defaults to
            ``download_dir / filename``.
        :param max_workers: Maximum number of concurrent chunk workers.
        :param max_retries: Number of additional attempts for a failed chunk.
        :returns: Path to the verified downloaded file.
        :raises ValueError: If the worker count is not positive or retries are
            negative.
        :raises ClientError: If no peer is available or the transfer cannot
            be completed and verified. Any partial staging file is removed.
        """
        if not peers:
            raise ClientError("No peers available to download from")
        if max_workers <= 0:
            raise ValueError("max_workers must be positive")
        if max_retries < 0:
            raise ValueError("max_retries must be non-negative")

        file_info = self._fetch_file_info_with_fallback(peers, file_id)
        target_path = (
            Path(output_path)
            if output_path is not None
            else self.download_dir / file_info.filename
        )

        assembler = ChunkAssembler(
            output_path=target_path,
            total_size=file_info.size,
            chunk_hashes=list(file_info.chunk_hashes),
            expected_file_hash=file_info.file_id,
            chunk_size=file_info.chunk_size,
        )

        work_queue: queue.Queue[int] = queue.Queue()
        for idx in range(file_info.chunk_count):
            work_queue.put(idx)

        attempts: dict[int, int] = {}
        state_lock = threading.Lock()
        first_error: list[BaseException] = []

        def _drain_queue() -> None:
            while True:
                try:
                    work_queue.get_nowait()
                except queue.Empty:
                    return
                work_queue.task_done()

        def _record_fatal(exc: BaseException) -> None:
            with state_lock:
                if not first_error:
                    first_error.append(exc)
            _drain_queue()
            work_queue.task_done()

        def _worker(worker_idx: int) -> None:
            while True:
                with state_lock:
                    if first_error:
                        _drain_queue()
                        return

                try:
                    chunk_index = work_queue.get_nowait()
                except queue.Empty:
                    return

                with state_lock:
                    current_attempt = attempts.get(chunk_index, 0)

                assigned_peer = peers[(chunk_index + worker_idx + current_attempt) % len(peers)]

                try:
                    chunk_data = self.fetch_chunk(assigned_peer, file_info.file_id, chunk_index)
                    with state_lock:
                        assembler.write_chunk(chunk_index, chunk_data)
                except (ClientError, ChunkVerificationError) as exc:
                    next_attempt = current_attempt + 1
                    with state_lock:
                        attempts[chunk_index] = next_attempt
                        if next_attempt <= max_retries and not first_error:
                            work_queue.put(chunk_index)
                            work_queue.task_done()
                            continue
                    _record_fatal(
                        ClientError(
                            f"Chunk {chunk_index} failed after {next_attempt} attempt(s): {exc}"
                        )
                    )
                    return
                except BaseException as exc:
                    _record_fatal(exc)
                    return

                work_queue.task_done()

        worker_count = min(max_workers, max(1, file_info.chunk_count))
        try:
            threads = [
                threading.Thread(
                    target=_worker,
                    args=(i,),
                    name=f"p2p-dl-{i}",
                    daemon=True,
                )
                for i in range(worker_count)
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            if first_error:
                raise first_error[0]

            return assembler.finalize()
        except (ClientError, ChunkVerificationError, FileIntegrityError, ValueError) as exc:
            assembler.abort()
            raise ClientError(f"Parallel download failed for {file_id}: {exc}") from exc