import socket
import tempfile
import threading
import unittest
from pathlib import Path

from p2p.client import ClientError, P2PClient
from p2p.indexer import Indexer
from p2p.peer_store import PeerInfo, PeerStore
from p2p.server import TCPServer


def _free_local_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


class P2PClientSearchTests(unittest.TestCase):
    def test_concurrent_search_aggregates_duplicate_files_and_skips_dead_peer(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            shared_a = root / "shared_a"
            shared_b = root / "shared_b"
            shared_a.mkdir()
            shared_b.mkdir()

            common_content = b"shared-dataset-bytes-0123456789"
            (shared_a / "dataset.csv").write_bytes(common_content)
            (shared_b / "dataset_copy.csv").write_bytes(common_content)
            (shared_b / "only_on_b.txt").write_bytes(b"unique-file")

            indexer_a = Indexer(shared_a, chunk_size=8)
            indexer_b = Indexer(shared_b, chunk_size=8)
            indexer_a.scan()
            indexer_b.scan()

            server_a = TCPServer(host="127.0.0.1", port=0, indexer=indexer_a)
            server_b = TCPServer(host="127.0.0.1", port=0, indexer=indexer_b)
            _, port_a = server_a.start()
            _, port_b = server_b.start()
            dead_port = _free_local_port()

            store = PeerStore(ttl=30.0)
            store.upsert("peer-a", "127.0.0.1", port_a)
            store.upsert("peer-b", "127.0.0.1", port_b)
            store.upsert("peer-dead", "127.0.0.1", dead_port)

            client = P2PClient(peer_store=store, socket_timeout=0.5, max_workers=4)
            try:
                results = client.search("dataset")
                self.assertEqual(len(results), 1)
                match = results[0]
                self.assertEqual(match.size, len(common_content))
                peer_ids = sorted(p.peer_id for p in match.peers)
                self.assertEqual(peer_ids, ["peer-a", "peer-b"])

                all_results = client.search("")
                by_id = {r.file_id: r for r in all_results}
                self.assertEqual(len(by_id), 2)
            finally:
                server_a.stop()
                server_b.stop()

    def test_download_file_sequential_verifies_and_writes_output(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            shared = root / "shared"
            downloads = root / "downloads"
            shared.mkdir()

            original_data = b"The quick brown fox jumps over the lazy dog 0123456789!"
            source_file = shared / "pangram.txt"
            source_file.write_bytes(original_data)

            indexer = Indexer(shared, chunk_size=10)
            [meta] = indexer.scan()

            server = TCPServer(host="127.0.0.1", port=0, indexer=indexer)
            _, port = server.start()

            store = PeerStore(ttl=30.0)
            peer = PeerInfo(peer_id="seeder-1", host="127.0.0.1", tcp_port=port, last_seen=0.0)
            client = P2PClient(peer_store=store, download_dir=downloads, socket_timeout=1.0)

            try:
                downloaded_path = client.download_file_sequential(peer, meta.file_id)
                self.assertEqual(downloaded_path, downloads / "pangram.txt")
                self.assertEqual(downloaded_path.read_bytes(), original_data)

                with self.assertRaises(ClientError):
                    client.download_file_sequential(peer, "nonexistent-file-id")
            finally:
                server.stop()

    def test_download_file_parallel_across_multiple_peers(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            shared_a = root / "shared_a"
            shared_b = root / "shared_b"
            downloads = root / "downloads"
            shared_a.mkdir()
            shared_b.mkdir()

            payload = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ!"
            (shared_a / "archive.bin").write_bytes(payload)
            (shared_b / "archive.bin").write_bytes(payload)

            indexer_a = Indexer(shared_a, chunk_size=8)
            indexer_b = Indexer(shared_b, chunk_size=8)
            [meta_a] = indexer_a.scan()
            indexer_b.scan()

            server_a = TCPServer(host="127.0.0.1", port=0, indexer=indexer_a)
            server_b = TCPServer(host="127.0.0.1", port=0, indexer=indexer_b)
            _, port_a = server_a.start()
            _, port_b = server_b.start()

            store = PeerStore(ttl=30.0)
            peers = [
                PeerInfo(peer_id="seeder-a", host="127.0.0.1", tcp_port=port_a, last_seen=0.0),
                PeerInfo(peer_id="seeder-b", host="127.0.0.1", tcp_port=port_b, last_seen=0.0),
            ]
            client = P2PClient(peer_store=store, download_dir=downloads, socket_timeout=1.0)

            try:
                out_path = client.download_file_parallel(peers, meta_a.file_id, max_workers=4)
                self.assertEqual(out_path, downloads / "archive.bin")
                self.assertEqual(out_path.read_bytes(), payload)

                with self.assertRaises(ClientError):
                    client.download_file_parallel([], meta_a.file_id)
            finally:
                server_a.stop()
                server_b.stop()

    def test_retries_corrupted_chunk_and_succeeds_within_limit(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            shared = root / "shared"
            downloads = root / "downloads"
            shared.mkdir()

            payload = b"0123456789abcdef"  # 2 chunks of size 8
            (shared / "retry_test.bin").write_bytes(payload)

            indexer = Indexer(shared, chunk_size=8)
            [meta] = indexer.scan()

            server = TCPServer(host="127.0.0.1", port=0, indexer=indexer)
            _, port = server.start()

            store = PeerStore(ttl=30.0)
            peer = PeerInfo(peer_id="seeder-1", host="127.0.0.1", tcp_port=port, last_seen=0.0)
            client = P2PClient(peer_store=store, download_dir=downloads, socket_timeout=1.0)

            original_fetch_chunk = client.fetch_chunk
            corrupted_once = False
            corrupt_lock = threading.Lock()

            def _flaky_fetch_chunk(p: PeerInfo, fid: str, idx: int) -> bytes:
                nonlocal corrupted_once
                data = original_fetch_chunk(p, fid, idx)
                with corrupt_lock:
                    if idx == 1 and not corrupted_once:
                        corrupted_once = True
                        return b"XXXXXXXX"
                return data

            client.fetch_chunk = _flaky_fetch_chunk  # type: ignore[method-assign]

            try:
                out_path = client.download_file_parallel(
                    [peer],
                    meta.file_id,
                    max_workers=2,
                    max_retries=2,
                )
                self.assertTrue(corrupted_once)
                self.assertEqual(out_path.read_bytes(), payload)
            finally:
                server.stop()

    def test_fails_when_chunk_remains_corrupted_past_retry_limit(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            shared = root / "shared"
            downloads = root / "downloads"
            shared.mkdir()

            payload = b"abcdefgh"
            (shared / "bad_chunk.bin").write_bytes(payload)

            indexer = Indexer(shared, chunk_size=4)
            [meta] = indexer.scan()

            server = TCPServer(host="127.0.0.1", port=0, indexer=indexer)
            _, port = server.start()

            store = PeerStore(ttl=30.0)
            peer = PeerInfo(peer_id="seeder-1", host="127.0.0.1", tcp_port=port, last_seen=0.0)
            client = P2PClient(peer_store=store, download_dir=downloads, socket_timeout=1.0)

            client.fetch_chunk = lambda p, fid, idx: b"BAD!"  # type: ignore[method-assign]

            try:
                with self.assertRaises(ClientError):
                    client.download_file_parallel(
                        [peer],
                        meta.file_id,
                        max_workers=1,
                        max_retries=1,
                    )
                self.assertFalse((downloads / "bad_chunk.bin").exists())
                self.assertFalse((downloads / "bad_chunk.bin.part").exists())
            finally:
                server.stop()


if __name__ == "__main__":
    unittest.main()