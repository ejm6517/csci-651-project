import hashlib
import tempfile
import unittest
from pathlib import Path

from p2p.chunker import (
    ChunkAssembler,
    ChunkVerificationError,
    FileIntegrityError,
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

    def test_reassembles_out_of_order_chunks_and_verifies_file(self) -> None:
        chunk_size = 4
        payload = b"0123456789ab"  # 12 bytes -> 3 full chunks

        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source = root / "source.bin"
            source.write_bytes(payload)

            chunk_hashes = compute_chunk_hashes(source, chunk_size)
            file_hash = compute_file_hash(source, chunk_size)
            output = root / "out" / "assembled.bin"

            assembler = ChunkAssembler(
                output_path=output,
                total_size=len(payload),
                chunk_hashes=chunk_hashes,
                expected_file_hash=file_hash,
                chunk_size=chunk_size,
            )

            # Deliver out of order: chunk 2, chunk 0, duplicate chunk 0, chunk 1
            self.assertTrue(assembler.write_chunk(2, read_chunk(source, 2, chunk_size)))
            self.assertTrue(assembler.write_chunk(0, read_chunk(source, 0, chunk_size)))
            self.assertFalse(assembler.write_chunk(0, read_chunk(source, 0, chunk_size)))
            self.assertFalse(assembler.is_complete)

            self.assertTrue(assembler.write_chunk(1, read_chunk(source, 1, chunk_size)))
            self.assertTrue(assembler.is_complete)

            result_path = assembler.finalize()
            self.assertEqual(result_path, output)
            self.assertEqual(output.read_bytes(), payload)
            self.assertFalse(output.with_suffix(".bin.part").exists())

    def test_rejects_corrupted_chunk_before_writing(self) -> None:
        chunk_size = 4
        payload = b"abcdefgh"

        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source = root / "source.bin"
            source.write_bytes(payload)

            assembler = ChunkAssembler(
                output_path=root / "out.bin",
                total_size=len(payload),
                chunk_hashes=compute_chunk_hashes(source, chunk_size),
                expected_file_hash=compute_file_hash(source, chunk_size),
                chunk_size=chunk_size,
            )

            with self.assertRaises(ChunkVerificationError):
                assembler.write_chunk(1, b"efgX")
            self.assertFalse(assembler.is_complete)

    def test_finalize_fails_on_mismatched_full_file_hash(self) -> None:
        chunk_size = 4
        payload = b"abcdefgh"

        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source = root / "source.bin"
            source.write_bytes(payload)

            wrong_file_hash = "0" * 64
            assembler = ChunkAssembler(
                output_path=root / "out.bin",
                total_size=len(payload),
                chunk_hashes=compute_chunk_hashes(source, chunk_size),
                expected_file_hash=wrong_file_hash,
                chunk_size=chunk_size,
            )

            assembler.write_chunk(0, b"abcd")
            assembler.write_chunk(1, b"efgh")

            with self.assertRaises(FileIntegrityError):
                assembler.finalize()
            self.assertFalse((root / "out.bin").exists())
            self.assertFalse((root / "out.bin.part").exists())


if __name__ == "__main__":
    unittest.main()