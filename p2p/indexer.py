from __future__ import annotations

import threading
from dataclasses import dataclass
from pathlib import Path

from p2p.chunker import compute_chunk_hashes, compute_file_hash, get_chunk_count
from p2p.config import CHUNK_SIZE


@dataclass(frozen=True)
class FileMetadata:
    """Metadata and integrity hashes for an indexed local file."""

    file_id: str
    filename: str
    path: Path
    size: int
    chunk_size: int
    chunk_count: int
    chunk_hashes: tuple[str, ...]

    def to_summary(self) -> dict[str, object]:
        """Serialize compact file metadata for search results."""
        return {
            "file_id": self.file_id,
            "filename": self.filename,
            "size": self.size,
            "chunk_size": self.chunk_size,
            "chunk_count": self.chunk_count,
        }

    def to_info(self) -> dict[str, object]:
        """Serialize full metadata including per-chunk hashes."""
        summary = self.to_summary()
        summary["chunk_hashes"] = list(self.chunk_hashes)
        return summary


class Indexer:
    """Thread-safe catalog of shared files in a directory."""

    def __init__(self, shared_dir: Path, chunk_size: int = CHUNK_SIZE) -> None:
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        self.shared_dir = shared_dir
        self.chunk_size = chunk_size
        self._lock = threading.Lock()
        self._by_id: dict[str, FileMetadata] = {}

    def scan(self) -> list[FileMetadata]:
        """Scan shared_dir for regular files and rebuild the catalog."""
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
        """Look up indexed file metadata by SHA-256 file_id."""
        with self._lock:
            return self._by_id.get(file_id)

    def list_files(self) -> list[FileMetadata]:
        """Return all currently indexed files."""
        with self._lock:
            return list(self._by_id.values())

    def search(self, query: str) -> list[FileMetadata]:
        """Return files matching a case-insensitive substring query."""
        normalized = query.strip().lower()
        with self._lock:
            if not normalized:
                return list(self._by_id.values())
            return [
                meta
                for meta in self._by_id.values()
                if normalized in meta.filename.lower() or normalized in meta.file_id.lower()
            ]