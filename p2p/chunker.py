from __future__ import annotations

import hashlib
import math
from dataclasses import dataclass, field
from pathlib import Path

from p2p.config import CHUNK_SIZE


class ChunkVerificationError(ValueError):
    """Raised when a chunk fails SHA-256 verification or is out of bounds."""


class FileIntegrityError(ValueError):
    """Raised when the reassembled file fails full-file SHA-256 verification."""


def sha256_bytes(data: bytes) -> str:
    """Return the lowercase hex SHA-256 digest of a byte sequence."""
    return hashlib.sha256(data).hexdigest()


def compute_file_hash(file_path: Path, chunk_size: int = CHUNK_SIZE) -> str:
    """Compute the full-file SHA-256 digest using streaming reads."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")

    hasher = hashlib.sha256()
    with file_path.open("rb") as f:
        while True:
            block = f.read(chunk_size)
            if not block:
                break
            hasher.update(block)
    return hasher.hexdigest()


def get_chunk_count(file_size: int, chunk_size: int = CHUNK_SIZE) -> int:
    """Return the total number of chunks for a given byte length."""
    if file_size < 0:
        raise ValueError("file_size cannot be negative")
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    if file_size == 0:
        return 0
    return math.ceil(file_size / chunk_size)


def read_chunk(
    file_path: Path,
    chunk_index: int,
    chunk_size: int = CHUNK_SIZE,
) -> bytes:
    """Read raw bytes for a single zero-based chunk index."""
    if chunk_index < 0:
        raise ValueError("chunk_index cannot be negative")
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")

    file_size = file_path.stat().st_size
    total_chunks = get_chunk_count(file_size, chunk_size)
    if chunk_index >= total_chunks:
        raise IndexError(
            f"chunk_index {chunk_index} out of range for file with {total_chunks} chunks"
        )

    offset = chunk_index * chunk_size
    with file_path.open("rb") as f:
        f.seek(offset)
        return f.read(chunk_size)


def hash_chunk(
    file_path: Path,
    chunk_index: int,
    chunk_size: int = CHUNK_SIZE,
) -> str:
    """Return the SHA-256 hex digest of a single chunk."""
    return sha256_bytes(read_chunk(file_path, chunk_index, chunk_size))


def compute_chunk_hashes(
    file_path: Path,
    chunk_size: int = CHUNK_SIZE,
) -> list[str]:
    """Return ordered SHA-256 hex digests for every chunk in the file."""
    file_size = file_path.stat().st_size
    total_chunks = get_chunk_count(file_size, chunk_size)
    return [
        hash_chunk(file_path, idx, chunk_size)
        for idx in range(total_chunks)
    ]


@dataclass
class ChunkAssembler:
    """Reassembles verified chunks into a target file and checks full-file integrity."""

    output_path: Path
    total_size: int
    chunk_hashes: list[str]
    expected_file_hash: str
    chunk_size: int = CHUNK_SIZE
    _received_chunks: set[int] = field(default_factory=set, init=False, repr=False)
    _part_path: Path = field(init=False, repr=False)

    def __post_init__(self) -> None:
        if self.total_size < 0:
            raise ValueError("total_size cannot be negative")
        if self.chunk_size <= 0:
            raise ValueError("chunk_size must be positive")

        expected_count = get_chunk_count(self.total_size, self.chunk_size)
        if len(self.chunk_hashes) != expected_count:
            raise ValueError(
                f"Expected {expected_count} chunk hashes, got {len(self.chunk_hashes)}"
            )

        self.output_path.parent.mkdir(parents=True, exist_ok=True)
        self._part_path = self.output_path.with_suffix(self.output_path.suffix + ".part")

        # Pre-allocate the staging file so out-of-order chunks can seek to any offset.
        with self._part_path.open("wb") as f:
            if self.total_size > 0:
                f.seek(self.total_size - 1)
                f.write(b"\x00")

    @property
    def total_chunks(self) -> int:
        return len(self.chunk_hashes)

    @property
    def is_complete(self) -> bool:
        return len(self._received_chunks) == self.total_chunks

    def _expected_chunk_length(self, chunk_index: int) -> int:
        offset = chunk_index * self.chunk_size
        return min(self.chunk_size, self.total_size - offset)

    def write_chunk(self, chunk_index: int, data: bytes) -> bool:
        """Verify and write a single chunk. Returns True if newly accepted."""
        if chunk_index < 0 or chunk_index >= self.total_chunks:
            raise ChunkVerificationError(
                f"chunk_index {chunk_index} out of range [0, {self.total_chunks})"
            )

        expected_len = self._expected_chunk_length(chunk_index)
        if len(data) != expected_len:
            raise ChunkVerificationError(
                f"Chunk {chunk_index} length {len(data)} != expected {expected_len}"
            )

        actual_hash = sha256_bytes(data)
        expected_hash = self.chunk_hashes[chunk_index]
        if actual_hash != expected_hash:
            raise ChunkVerificationError(
                f"Chunk {chunk_index} hash mismatch: got {actual_hash}, expected {expected_hash}"
            )

        if chunk_index in self._received_chunks:
            return False

        offset = chunk_index * self.chunk_size
        with self._part_path.open("r+b") as f:
            f.seek(offset)
            f.write(data)

        self._received_chunks.add(chunk_index)
        return True

    def finalize(self) -> Path:
        """Verify full-file SHA-256 and promote the assembled file to output_path."""
        if not self.is_complete:
            missing = sorted(set(range(self.total_chunks)) - self._received_chunks)
            raise FileIntegrityError(
                f"Cannot finalize incomplete file; missing chunks: {missing}"
            )

        actual_file_hash = compute_file_hash(self._part_path, self.chunk_size)
        if actual_file_hash != self.expected_file_hash:
            self.abort()
            raise FileIntegrityError(
                f"File hash mismatch: got {actual_file_hash}, expected {self.expected_file_hash}"
            )

        self._part_path.replace(self.output_path)
        return self.output_path

    def abort(self) -> None:
        """Remove any partial staging file if transfer fails or is canceled."""
        if self._part_path.exists():
            self._part_path.unlink()