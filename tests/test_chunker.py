import hashlib
import tempfile
import unittest
from pathlib import Path

from p2p.chunker import (
    compute_chunk_hashes,
    compute_file_hash,
    get_chunk_count,
    hash_chunk,
    read_chunk,
    sha256_bytes,
)


class ChunkerTests(unittest.TestCase):
    def test_reads_partial_final_chunk_and_computes_hashes(self) -> None:
        chunk_size = 4
        payload = b"abcdefghij"  # 10 bytes -> chunks: [0..3], [4..7], [8..9]

        with tempfile.TemporaryDirectory() as tmpdir:
            file_path = Path(tmpdir) / "sample.bin"
            file_path.write_bytes(payload)

            self.assertEqual(get_chunk_count(len(payload), chunk_size), 3)
            self.assertEqual(read_chunk(file_path, 0, chunk_size), b"abcd")
            self.assertEqual(read_chunk(file_path, 1, chunk_size), b"efgh")
            self.assertEqual(read_chunk(file_path, 2, chunk_size), b"ij")

            expected_hashes = [
                sha256_bytes(b"abcd"),
                sha256_bytes(b"efgh"),
                sha256_bytes(b"ij"),
            ]
            self.assertEqual(hash_chunk(file_path, 1, chunk_size), expected_hashes[1])
            self.assertEqual(compute_chunk_hashes(file_path, chunk_size), expected_hashes)
            self.assertEqual(
                compute_file_hash(file_path, chunk_size),
                hashlib.sha256(payload).hexdigest(),
            )

    def test_empty_file_has_zero_chunks(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            file_path = Path(tmpdir) / "empty.bin"
            file_path.write_bytes(b"")

            self.assertEqual(get_chunk_count(0, 8), 0)
            self.assertEqual(compute_chunk_hashes(file_path, 8), [])
            with self.assertRaises(IndexError):
                read_chunk(file_path, 0, 8)


if __name__ == "__main__":
    unittest.main()