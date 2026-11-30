import tempfile
import unittest
from pathlib import Path

from p2p.chunker import compute_chunk_hashes, compute_file_hash
from p2p.indexer import Indexer


class IndexerTests(unittest.TestCase):
    def test_scan_indexes_files_and_ignores_part_files(self) -> None:
        chunk_size = 4
        with tempfile.TemporaryDirectory() as tmpdir:
            shared = Path(tmpdir) / "shared"
            shared.mkdir()

            notes = shared / "Release_Notes.txt"
            notes.write_bytes(b"abcdefghij")

            archive = shared / "data.tar.gz"
            archive.write_bytes(b"1234")

            # Incomplete staging files and subdirectories should be skipped.
            (shared / "incomplete.bin.part").write_bytes(b"partial")
            (shared / "subdir").mkdir()
            (shared / "subdir" / "nested.txt").write_bytes(b"ignored")

            indexer = Indexer(shared, chunk_size=chunk_size)
            indexed = indexer.scan()

            self.assertEqual(len(indexed), 2)
            expected_id = compute_file_hash(notes, chunk_size)
            fetched = indexer.get_by_id(expected_id)

            self.assertIsNotNone(fetched)
            assert fetched is not None
            self.assertEqual(fetched.filename, "Release_Notes.txt")
            self.assertEqual(fetched.size, 10)
            self.assertEqual(fetched.chunk_count, 3)
            self.assertEqual(
                fetched.chunk_hashes,
                tuple(compute_chunk_hashes(notes, chunk_size)),
            )
            self.assertEqual(fetched.to_summary()["filename"], "Release_Notes.txt")
            self.assertIn("chunk_hashes", fetched.to_info())

    def test_search_matches_case_insensitively_and_handles_empty_query(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            shared = Path(tmpdir) / "shared"
            (shared / "alpha_video.mp4").parent.mkdir(parents=True, exist_ok=True)
            (shared / "alpha_video.mp4").write_bytes(b"video")
            (shared / "Beta_Audio.MP3").write_bytes(b"audio")
            (shared / "readme.md").write_bytes(b"docs")

            indexer = Indexer(shared, chunk_size=8)
            indexer.scan()

            self.assertEqual([f.filename for f in indexer.search("AUDIO")], ["Beta_Audio.MP3"])
            self.assertEqual([f.filename for f in indexer.search("mp")], ["alpha_video.mp4", "Beta_Audio.MP3"])
            self.assertEqual(len(indexer.search("")), 3)
            self.assertEqual(indexer.search("nonexistent"), [])


if __name__ == "__main__":
    unittest.main()