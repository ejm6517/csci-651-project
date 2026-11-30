import socket
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from p2p.indexer import Indexer
from p2p.protocol import recv_message, send_message
from p2p.server import TCPServer


class TCPServerTests(unittest.TestCase):
    def test_ping_pong_and_unknown_message_error(self) -> None:
        server = TCPServer(host="127.0.0.1", port=0)
        host, port = server.start()

        client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            client.connect((host, port))

            send_message(client, {"type": "PING"})
            resp_header, resp_payload = recv_message(client)
            self.assertEqual(resp_header, {"type": "PONG"})
            self.assertEqual(resp_payload, b"")

            send_message(client, {"type": "UNKNOWN_CMD"})
            err_header, err_payload = recv_message(client)
            self.assertEqual(err_header["type"], "ERROR")
            self.assertEqual(err_payload, b"")
        finally:
            client.close()
            server.stop()

    def test_handles_multiple_concurrent_clients(self) -> None:
        server = TCPServer(host="127.0.0.1", port=0, max_workers=8)
        host, port = server.start()

        def _client_worker(worker_id: int) -> int:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                sock.connect((host, port))
                for _ in range(5):
                    send_message(sock, {"type": "PING", "seq": worker_id})
                    header, _ = recv_message(sock)
                    if header.get("type") != "PONG":
                        raise AssertionError(f"Unexpected response: {header}")
                return worker_id
            finally:
                sock.close()

        try:
            with ThreadPoolExecutor(max_workers=8) as pool:
                futures = [pool.submit(_client_worker, i) for i in range(8)]
                results = [f.result(timeout=5.0) for f in futures]
            self.assertEqual(sorted(results), list(range(8)))
        finally:
            server.stop()

    def test_graceful_stop_unblocks_and_cleans_up(self) -> None:
        server = TCPServer(host="127.0.0.1", port=0, accept_timeout=0.05)
        server.start()
        self.assertTrue(server.is_running)

        done = threading.Event()

        def _stopper() -> None:
            server.stop(timeout=2.0)
            done.set()

        t = threading.Thread(target=_stopper, daemon=True)
        t.start()
        self.assertTrue(done.wait(timeout=3.0))
        self.assertFalse(server.is_running)

    def test_search_and_file_info_handlers(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            shared = Path(tmpdir) / "shared"
            shared.mkdir()
            (shared / "lecture_01.pdf").write_bytes(b"abcdefghij")
            (shared / "notes.txt").write_bytes(b"1234")

            indexer = Indexer(shared, chunk_size=4)
            files = indexer.scan()
            pdf_meta = next(f for f in files if f.filename == "lecture_01.pdf")

            server = TCPServer(host="127.0.0.1", port=0, indexer=indexer)
            host, port = server.start()

            client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                client.connect((host, port))

                send_message(client, {"type": "SEARCH", "query": "lecture"})
                search_header, _ = recv_message(client)
                self.assertEqual(search_header["type"], "SEARCH_RESULTS")
                self.assertEqual(len(search_header["results"]), 1)
                self.assertEqual(search_header["results"][0]["file_id"], pdf_meta.file_id)

                send_message(client, {"type": "FILE_INFO", "file_id": pdf_meta.file_id})
                info_header, _ = recv_message(client)
                self.assertEqual(info_header["type"], "FILE_INFO_RESPONSE")
                self.assertEqual(info_header["file"]["filename"], "lecture_01.pdf")
                self.assertEqual(info_header["file"]["chunk_count"], 3)
                self.assertEqual(info_header["file"]["chunk_hashes"], list(pdf_meta.chunk_hashes))

                send_message(client, {"type": "FILE_INFO", "file_id": "missing-id"})
                err_header, _ = recv_message(client)
                self.assertEqual(err_header["type"], "ERROR")
            finally:
                client.close()
                server.stop()

    def test_get_chunk_valid_and_invalid_requests(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            shared = Path(tmpdir) / "shared"
            shared.mkdir()
            payload = b"abcdefghij"  # 10 bytes -> 3 chunks at chunk_size=4
            file_path = shared / "blob.bin"
            file_path.write_bytes(payload)

            indexer = Indexer(shared, chunk_size=4)
            [meta] = indexer.scan()

            server = TCPServer(host="127.0.0.1", port=0, indexer=indexer)
            host, port = server.start()

            client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                client.connect((host, port))

                send_message(
                    client,
                    {"type": "GET_CHUNK", "file_id": meta.file_id, "chunk_index": 2},
                )
                resp_header, resp_payload = recv_message(client)
                self.assertEqual(resp_header["type"], "CHUNK_DATA")
                self.assertEqual(resp_header["chunk_index"], 2)
                self.assertEqual(resp_payload, b"ij")

                # Out-of-range chunk index returns ERROR.
                send_message(
                    client,
                    {"type": "GET_CHUNK", "file_id": meta.file_id, "chunk_index": 5},
                )
                err_header, err_payload = recv_message(client)
                self.assertEqual(err_header["type"], "ERROR")
                self.assertEqual(err_payload, b"")

                # Unknown file_id returns ERROR.
                send_message(
                    client,
                    {"type": "GET_CHUNK", "file_id": "deadbeef", "chunk_index": 0},
                )
                err2_header, _ = recv_message(client)
                self.assertEqual(err2_header["type"], "ERROR")
            finally:
                client.close()
                server.stop()


if __name__ == "__main__":
    unittest.main()