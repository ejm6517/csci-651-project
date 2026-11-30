"""File chunking, hashing, verification, and assembly utilities."""

from __future__ import annotations

import hashlib
import math
from dataclasses import dataclass, field
from pathlib import Path

from p2p.config import CHUNK_SIZE


class ChunkVerificationError(ValueError):
    """Raised when a chunk is out of bounds or fails SHA-256 verification."""


class FileIntegrityError(ValueError):
    """Raised when an assembled file is incomplete or fails SHA-256 verification."""


def sha256_bytes(data: bytes) -> str:
    """Return the lowercase hexadecimal SHA-256 digest of *data*.

    :param data: Byte sequence to hash.
    :returns: The 64-character hexadecimal digest.
    """
    return hashlib.sha256(data).hexdigest()


def compute_file_hash(file_path: Path, chunk_size: int = CHUNK_SIZE) -> str:
    """Compute a file's SHA-256 digest using bounded-memory reads.

    :param file_path: File to read.
    :param chunk_size: Number of bytes read per iteration.
    :returns: The lowercase hexadecimal SHA-256 digest.
    :raises ValueError: If ``chunk_size`` is not positive.
    :raises OSError: If the file cannot be opened or read.
    """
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
    """Return the number of chunks needed to hold a file.

    An empty file has zero chunks.

    :param file_size: File length in bytes.
    :param chunk_size: Maximum number of bytes per chunk.
    :returns: The number of chunks.
    :raises ValueError: If the size is negative or the chunk size is not positive.
    """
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
    """Read one zero-based chunk from a file.

    The final chunk can be shorter than ``chunk_size``.

    :param file_path: File to read.
    :param chunk_index: Zero-based index of the requested chunk.
    :param chunk_size: Maximum number of bytes in each chunk.
    :returns: The requested chunk's bytes.
    :raises ValueError: If the index is negative or the chunk size is not positive.
    :raises IndexError: If the index is beyond the file's final chunk.
    :raises OSError: If the file cannot be accessed.
    """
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
    """Return the SHA-256 digest of one zero-based file chunk.

    :param file_path: File containing the chunk.
    :param chunk_index: Zero-based index of the requested chunk.
    :param chunk_size: Maximum number of bytes in each chunk.
    :returns: The lowercase hexadecimal SHA-256 digest.
    :raises ValueError: If the index is negative or the chunk size is not positive.
    :raises IndexError: If the index is beyond the file's final chunk.
    :raises OSError: If the file cannot be accessed.
    """
    return sha256_bytes(read_chunk(file_path, chunk_index, chunk_size))


def compute_chunk_hashes(
    file_path: Path,
    chunk_size: int = CHUNK_SIZE,
) -> list[str]:
    """Return SHA-256 digests for all chunks, in file order.

    :param file_path: File whose chunks will be hashed.
    :param chunk_size: Maximum number of bytes in each chunk.
    :returns: One lowercase hexadecimal digest per chunk.
    :raises ValueError: If the chunk size is not positive.
    :raises OSError: If the file cannot be accessed.
    """
    file_size = file_path.stat().st_size
    total_chunks = get_chunk_count(file_size, chunk_size)
    return [
        hash_chunk(file_path, idx, chunk_size)
        for idx in range(total_chunks)
    ]


@dataclass
class ChunkAssembler:
    """Reassemble verified chunks and atomically promote the completed file.

    Chunks may be written in any order. They are checked against their
    expected length and SHA-256 digest before being written to a sibling
    ``.part`` staging file. :meth:`finalize` verifies the complete file hash
    before replacing the output path.

    :ivar output_path: Destination for the verified file.
    :ivar total_size: Expected file length in bytes.
    :ivar chunk_hashes: Expected SHA-256 digest for each chunk, in order.
    :ivar expected_file_hash: Expected SHA-256 digest of the complete file.
    :ivar chunk_size: Maximum number of bytes per chunk.
    """

    output_path: Path
    total_size: int
    chunk_hashes: list[str]
    expected_file_hash: str
    chunk_size: int = CHUNK_SIZE
    _received_chunks: set[int] = field(default_factory=set, init=False, repr=False)
    _part_path: Path = field(init=False, repr=False)

    def __post_init__(self) -> None:
        """Validate metadata and create the preallocated staging file.

        :raises ValueError: If the size, chunk size, or digest count is invalid.
        :raises OSError: If the staging file cannot be created.
        """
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
        """Return the number of chunks required by the file metadata."""
        return len(self.chunk_hashes)

    @property
    def is_complete(self) -> bool:
        """Return whether every expected chunk has been accepted."""
        return len(self._received_chunks) == self.total_chunks

    def _expected_chunk_length(self, chunk_index: int) -> int:
        """Return the exact byte length expected at *chunk_index*."""
        offset = chunk_index * self.chunk_size
        return min(self.chunk_size, self.total_size - offset)

    def write_chunk(self, chunk_index: int, data: bytes) -> bool:
        """Verify and write one chunk at its calculated file offset.

        Rewriting an already accepted chunk is a no-op.

        :param chunk_index: Zero-based chunk index.
        :param data: Raw bytes received for that chunk.
        :returns: ``True`` if the chunk was written, or ``False`` if it had
            already been accepted.
        :raises ChunkVerificationError: If the index, length, or digest is invalid.
        :raises OSError: If the staging file cannot be written.
        """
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
        """Verify the complete file and replace the destination with it.

        :returns: The destination path.
        :raises FileIntegrityError: If chunks are missing or the complete-file
            digest does not match the expected digest.
        :raises OSError: If the staging file cannot be read or promoted.
        """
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
        """Remove the staging file, if it exists."""
        if self._part_path.exists():
            self._part_path.unlink()