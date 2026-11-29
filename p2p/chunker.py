from __future__ import annotations

import hashlib
import math
from pathlib import Path

from p2p.config import CHUNK_SIZE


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