"""Index shared files and expose searchable file metadata."""

from __future__ import annotations

import threading
from dataclasses import dataclass
from pathlib import Path

from p2p.chunker import compute_chunk_hashes, compute_file_hash, get_chunk_count
from p2p.config import CHUNK_SIZE


@dataclass(frozen=True)
class FileMetadata:
    """Metadata and integrity hashes for one indexed file.

    :ivar file_id: SHA-256 digest of the complete file, used as its stable ID.
    :ivar filename: File name relative to the shared directory.
    :ivar path: Resolved local path used by the server to read chunks.
    :ivar size: File length in bytes.
    :ivar chunk_size: Maximum byte length of each chunk.
    :ivar chunk_count: Number of chunks in the file.
    :ivar chunk_hashes: SHA-256 digest for each chunk, in file order.
    """

    file_id: str
    filename: str
    path: Path
    size: int
    chunk_size: int
    chunk_count: int
    chunk_hashes: tuple[str, ...]

    def to_summary(self) -> dict[str, object]:
        """Return the metadata fields used in search responses.

        :returns: A JSON-compatible mapping without the per-chunk digests or
            local path.
        """
        return {
            "file_id": self.file_id,
            "filename": self.filename,
            "size": self.size,
            "chunk_size": self.chunk_size,
            "chunk_count": self.chunk_count,
        }

    def to_info(self) -> dict[str, object]:
        """Return download metadata, including per-chunk digests.

        :returns: A JSON-compatible mapping without the local filesystem path.
        """
        summary = self.to_summary()
        summary["chunk_hashes"] = list(self.chunk_hashes)
        return summary


class Indexer:
    """Maintain a thread-safe catalog of files in one shared directory.

    Scans are non-recursive and omit non-files and ``.part`` staging files.
    The catalog is replaced as a whole after each successful scan.

    :ivar shared_dir: Directory containing the files to share.
    :ivar chunk_size: Maximum number of bytes per file chunk.
    """

    def __init__(self, shared_dir: Path, chunk_size: int = CHUNK_SIZE) -> None:
        """Create an indexer for *shared_dir*.

        :param shared_dir: Directory to scan for shared files.
        :param chunk_size: Maximum chunk length in bytes.
        :raises ValueError: If ``chunk_size`` is not positive.
        """
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        self.shared_dir = shared_dir
        self.chunk_size = chunk_size
        self._lock = threading.Lock()
        self._by_id: dict[str, FileMetadata] = {}

    def scan(self) -> list[FileMetadata]:
        """Scan the directory and replace the current catalog.

        File IDs and per-chunk digests are computed from file contents.

        :returns: Indexed files in filename order.
        :raises OSError: If the directory or any file cannot be accessed.
        """
        self.shared_dir.mkdir(parents=True, exist_ok=True)
        catalog: dict[str, FileMetadata] = {}

        for entry in sorted(self.shared_dir.iterdir()):
            if not entry.is_file():
                continue
            if entry.suffix == ".part":
                continue

            size = entry.stat().st_size
            file_id = compute_file_hash(entry, self.chunk_size)
            chunk_count = get_chunk_count(size, self.chunk_size)
            chunk_hashes = tuple(compute_chunk_hashes(entry, self.chunk_size))

            metadata = FileMetadata(
                file_id=file_id,
                filename=entry.name,
                path=entry.resolve(),
                size=size,
                chunk_size=self.chunk_size,
                chunk_count=chunk_count,
                chunk_hashes=chunk_hashes,
            )
            catalog[file_id] = metadata

        with self._lock:
            self._by_id = catalog
            return list(self._by_id.values())

    def get_by_id(self, file_id: str) -> FileMetadata | None:
        """Look up a file by its complete-file SHA-256 ID.

        :param file_id: File identifier to look up.
        :returns: Metadata if the file is indexed, otherwise ``None``.
        """
        with self._lock:
            return self._by_id.get(file_id)

    def list_files(self) -> list[FileMetadata]:
        """Return a snapshot of the current catalog.

        :returns: Indexed files in the catalog's current order.
        """
        with self._lock:
            return list(self._by_id.values())

    def search(self, query: str) -> list[FileMetadata]:
        """Search filenames and IDs for a case-insensitive substring.

        An empty or whitespace-only query matches every indexed file.

        :param query: Substring to match against filenames and file IDs.
        :returns: Matching metadata records.
        """
        normalized = query.strip().lower()
        with self._lock:
            if not normalized:
                return list(self._by_id.values())
            return [
                meta
                for meta in self._by_id.values()
                if normalized in meta.filename.lower() or normalized in meta.file_id.lower()
            ]