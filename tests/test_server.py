import socket
import threading
import unittest

from p2p.protocol import recv_message, send_message
from p2p.server import SingleThreadedTCPServer


class SingleThreadedServerTests(unittest.TestCase):
    def test_ping_pong_and_unknown_message_error(self) -> None:
        server = SingleThreadedTCPServer(host="127.0.0.1", port=0)
        host, port = server.listen()

        worker = threading.Thread(target=server.serve_once, daemon=True)
        worker.start()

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
            worker.join(timeout=2.0)
            server.close()


if __name__ == "__main__":
    unittest.main()