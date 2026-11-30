import socket
import tempfile
import threading
import time
import unittest
from pathlib import Path

from p2p.client import P2PClient
from p2p.discovery import UDPDiscoveryService, encode_announcement
from p2p.indexer import Indexer
from p2p.peer_store import PeerInfo, PeerStore
from p2p.server import TCPServer


def _wait_until(predicate, timeout: float = 3.0, interval: float = 0.02) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


class EndToEndSwarmTests(unittest.TestCase):
    def test_discovery_search_parallel_download_and_corruption_recovery(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)

            # Node A: seeds shared dataset + unique file A
            shared_a = root / "node_a" / "shared"
            dl_a = root / "node_a" / "downloads"
            shared_a.mkdir(parents=True)
            dl_a.mkdir(parents=True)

            dataset_bytes = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789abcdefghijklmnopqrstuvwxyz"
            (shared_a / "dataset.bin").write_bytes(dataset_bytes)
            (shared_a / "only_a.txt").write_bytes(b"payload-from-node-a")

            # Node B: seeds shared dataset + unique file B
            shared_b = root / "node_b" / "shared"
            dl_b = root / "node_b" / "downloads"
            shared_b.mkdir(parents=True)
            dl_b.mkdir(parents=True)

            (shared_b / "dataset_replica.bin").write_bytes(dataset_bytes)
            (shared_b / "only_b.txt").write_bytes(b"payload-from-node-b")

            # Node C: downloader node with empty shared dir
            shared_c = root / "node_c" / "shared"
            dl_c = root / "node_c" / "downloads"
            shared_c.mkdir(parents=True)
            dl_c.mkdir(parents=True)

            indexer_a = Indexer(shared_a, chunk_size=8)
            indexer_b = Indexer(shared_b, chunk_size=8)
            indexer_c = Indexer(shared_c, chunk_size=8)

            [dataset_meta_a] = [
                m for m in indexer_a.scan() if m.filename == "dataset.bin"
            ]
            indexer_b.scan()
            indexer_c.scan()

            store_a = PeerStore(ttl=10.0)
            store_b = PeerStore(ttl=10.0)
            store_c = PeerStore(ttl=10.0)

            server_a = TCPServer(host="127.0.0.2", port=0, indexer=indexer_a, max_workers=8)
            server_b = TCPServer(host="127.0.0.3", port=0, indexer=indexer_b, max_workers=8)
            server_c = TCPServer(host="127.0.0.4", port=0, indexer=indexer_c, max_workers=8)

            _, tcp_port_a = server_a.start()
            _, tcp_port_b = server_b.start()
            _, tcp_port_c = server_c.start()

            # Each discovery service binds its own ephemeral UDP port to avoid
            # Windows same-port UDP delivery quirks on 127.0.0.1.
            disc_a = UDPDiscoveryService(
                peer_id="peer-a",
                tcp_port=tcp_port_a,
                peer_store=store_a,
                discovery_port=0,
                broadcast_address="127.0.0.1",
                broadcast_interval=60.0,
                poll_timeout=0.05,
                advertised_host="127.0.0.2",
            )
            disc_b = UDPDiscoveryService(
                peer_id="peer-b",
                tcp_port=tcp_port_b,
                peer_store=store_b,
                discovery_port=0,
                broadcast_address="127.0.0.1",
                broadcast_interval=60.0,
                poll_timeout=0.05,
                advertised_host="127.0.0.3",
            )
            disc_c = UDPDiscoveryService(
                peer_id="peer-c",
                tcp_port=tcp_port_c,
                peer_store=store_c,
                discovery_port=0,
                broadcast_address="127.0.0.1",
                broadcast_interval=60.0,
                poll_timeout=0.05,
                advertised_host="127.0.0.4",
            )

            client_c = P2PClient(
                peer_store=store_c,
                download_dir=dl_c,
                socket_timeout=1.5,
                max_workers=4,
            )

            # Inject transient chunk corruption on the first fetch from peer-a so retry
            # recovers via an alternate peer or retry attempt.
            orig_fetch_chunk = client_c.fetch_chunk
            corrupt_calls = 0
            corrupt_lock = threading.Lock()

            def _flaky_fetch_chunk(peer: PeerInfo, file_id: str, chunk_index: int) -> bytes:
                nonlocal corrupt_calls
                data = orig_fetch_chunk(peer, file_id, chunk_index)
                with corrupt_lock:
                    if peer.peer_id == "peer-a" and corrupt_calls < 1:
                        corrupt_calls += 1
                        return b"CORRUPT!"
                return data

            client_c.fetch_chunk = _flaky_fetch_chunk  # type: ignore[method-assign]

            disc_a.start()
            disc_b.start()
            disc_c.start()

            try:
                udp_port_c = disc_c.bound_port

                # Send real UDP announcement datagrams from peer-a and peer-b (plus a self
                # announcement from peer-c) to node C's UDP discovery port.
                sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                try:
                    sender.sendto(
                        encode_announcement("peer-a", tcp_port_a, "127.0.0.2"),
                        ("127.0.0.1", udp_port_c),
                    )
                    sender.sendto(
                        encode_announcement("peer-b", tcp_port_b, "127.0.0.3"),
                        ("127.0.0.1", udp_port_c),
                    )
                    sender.sendto(
                        encode_announcement("peer-c", tcp_port_c, "127.0.0.4"),
                        ("127.0.0.1", udp_port_c),
                    )
                finally:
                    sender.close()

                # 1. Verify UDP peer discovery on node C without self-registration.
                discovered = _wait_until(
                    lambda: {p.peer_id for p in store_c.list_peers(prune=True)}
                    == {"peer-a", "peer-b"},
                    timeout=3.0,
                )
                self.assertTrue(discovered)
                self.assertEqual(
                    {p.peer_id: p.host for p in store_c.list_peers(prune=False)},
                    {"peer-a": "127.0.0.2", "peer-b": "127.0.0.3"},
                )
                self.assertNotIn(
                    "peer-c",
                    {p.peer_id for p in store_c.list_peers(prune=False)},
                )

                # 2. Verify network-wide search aggregates shared files across peers.
                matches = client_c.search("dataset")
                self.assertEqual(len(matches), 1)
                target = matches[0]
                self.assertEqual(target.file_id, dataset_meta_a.file_id)
                self.assertEqual(
                    sorted(p.peer_id for p in target.peers),
                    ["peer-a", "peer-b"],
                )

                # 3. Verify multi-chunk parallel download with corruption retry & hash check.
                output_file = client_c.download_file_parallel(
                    target.peers,
                    target.file_id,
                    max_workers=4,
                    max_retries=3,
                )
                self.assertGreaterEqual(corrupt_calls, 1)
                self.assertEqual(output_file.parent, dl_c)
                self.assertIn(output_file.name, {"dataset.bin", "dataset_replica.bin"})
                self.assertEqual(output_file.read_bytes(), dataset_bytes)
                self.assertFalse(output_file.with_name(f"{output_file.name}.part").exists())
            finally:
                disc_a.stop()
                disc_b.stop()
                disc_c.stop()
                server_a.stop()
                server_b.stop()
                server_c.stop()


if __name__ == "__main__":
    unittest.main()