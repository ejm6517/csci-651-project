import socket
import struct
import unittest

from p2p.protocol import (
    FRAME_STRUCT_FORMAT,
    ProtocolError,
    recv_message,
    send_message,
)


class ProtocolTests(unittest.TestCase):
    def test_roundtrip_multiple_messages_with_binary_payload(self) -> None:
        left, right = socket.socketpair()
        try:
            binary_chunk = bytes(range(256)) * 16 + b"\x00\xff\x00"
            send_message(left, {"type": "GET_CHUNK", "file_id": "abc123", "chunk_index": 0})
            send_message(
                left,
                {"type": "CHUNK_DATA", "file_id": "abc123", "chunk_index": 0},
                payload=binary_chunk,
            )
            left.shutdown(socket.SHUT_WR)

            h1, p1 = recv_message(right)
            h2, p2 = recv_message(right)

            self.assertEqual(h1, {"type": "GET_CHUNK", "file_id": "abc123", "chunk_index": 0})
            self.assertEqual(p1, b"")
            self.assertEqual(h2, {"type": "CHUNK_DATA", "file_id": "abc123", "chunk_index": 0})
            self.assertEqual(p2, binary_chunk)
        finally:
            left.close()
            right.close()

    def test_handles_one_byte_at_a_time_delivery(self) -> None:
        header_bytes = b'{"type":"PING"}'
        payload_bytes = b"hello"
        raw_frame = (
            struct.pack(FRAME_STRUCT_FORMAT, len(header_bytes), len(payload_bytes))
            + header_bytes
            + payload_bytes
        )

        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_conn: socket.socket | None = None
        try:
            listener.bind(("127.0.0.1", 0))
            listener.listen(1)
            client.connect(listener.getsockname())
            server_conn, _ = listener.accept()

            for i in range(len(raw_frame)):
                client.sendall(raw_frame[i : i + 1])
            client.shutdown(socket.SHUT_WR)

            header, payload = recv_message(server_conn)
            self.assertEqual(header, {"type": "PING"})
            self.assertEqual(payload, b"hello")
        finally:
            if server_conn is not None:
                server_conn.close()
            client.close()
            listener.close()

    def test_raises_on_truncated_payload(self) -> None:
        left, right = socket.socketpair()
        try:
            header_bytes = b'{"type":"PING"}'
            # Advertise 10 payload bytes, send only 3, then close.
            frame = struct.pack(FRAME_STRUCT_FORMAT, len(header_bytes), 10) + header_bytes + b"abc"
            left.sendall(frame)
            left.close()

            with self.assertRaises(ProtocolError):
                recv_message(right)
        finally:
            right.close()


if __name__ == "__main__":
    unittest.main()