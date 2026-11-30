import socket
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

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


if __name__ == "__main__":
    unittest.main()