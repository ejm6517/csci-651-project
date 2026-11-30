import socket
import time
import unittest

from p2p.discovery import (
    UDPDiscoveryService,
    decode_announcement,
    encode_announcement,
)
from p2p.peer_store import PeerStore


class DiscoveryTests(unittest.TestCase):
    def test_encode_and_decode_announcement(self) -> None:
        raw = encode_announcement("peer-1", 6001)
        self.assertEqual(decode_announcement(raw), ("peer-1", 6001))
        raw_with_host = encode_announcement("peer-1", 6001, "127.0.0.2")
        self.assertEqual(decode_announcement(raw_with_host), ("peer-1", 6001))
        self.assertEqual(
            decode_announcement(raw_with_host, include_host=True),
            ("peer-1", 6001, "127.0.0.2"),
        )
        self.assertIsNone(decode_announcement(b"not-json"))
        self.assertIsNone(decode_announcement(b'{"type":"OTHER","peer_id":"p","tcp_port":5000}'))
        self.assertIsNone(decode_announcement(b'{"type":"ANNOUNCE","peer_id":"p","tcp_port":-1}'))
        self.assertIsNone(
            decode_announcement(
                b'{"type":"ANNOUNCE","peer_id":"p","tcp_port":5000,"host":"0.0.0.0"}',
                include_host=True,
            )
        )

    def test_listener_registers_remote_peer_and_ignores_self(self) -> None:
        store = PeerStore(ttl=10.0)
        service = UDPDiscoveryService(
            peer_id="local-peer",
            tcp_port=7000,
            peer_store=store,
            discovery_port=0,
            broadcast_address="127.0.0.1",
            broadcast_interval=60.0,
            poll_timeout=0.05,
        )
        service.start()
        try:
            port = service.bound_port
            sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            try:
                # Self-announcement should be ignored.
                sender.sendto(encode_announcement("local-peer", 7000), ("127.0.0.1", port))
                # Malformed payload should be ignored.
                sender.sendto(b"garbage", ("127.0.0.1", port))
                # Valid remote announcement should be recorded.
                sender.sendto(
                    encode_announcement("remote-peer", 7101, "127.0.0.2"),
                    ("127.0.0.1", port),
                )
            finally:
                sender.close()

            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and len(store) == 0:
                time.sleep(0.02)

            peers = store.list_peers(prune=False)
            self.assertEqual(len(peers), 1)
            self.assertEqual(peers[0].peer_id, "remote-peer")
            self.assertEqual(peers[0].host, "127.0.0.2")
            self.assertEqual(peers[0].tcp_port, 7101)
        finally:
            service.stop()

    def test_beacon_broadcasts_periodically_to_target_port(self) -> None:
        receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        receiver.settimeout(2.0)
        receiver.bind(("127.0.0.1", 0))
        target_port = int(receiver.getsockname()[1])

        store = PeerStore(ttl=10.0)
        service = UDPDiscoveryService(
            peer_id="beacon-peer",
            tcp_port=8001,
            peer_store=store,
            discovery_port=target_port,
            broadcast_address="127.0.0.1",
            broadcast_interval=0.1,
            poll_timeout=0.05,
            advertised_host="127.0.0.2",
        )
        service.start()
        try:
            data, _ = receiver.recvfrom(1024)
            self.assertEqual(
                decode_announcement(data, include_host=True),
                ("beacon-peer", 8001, "127.0.0.2"),
            )
        finally:
            service.stop()
            receiver.close()


if __name__ == "__main__":
    unittest.main()