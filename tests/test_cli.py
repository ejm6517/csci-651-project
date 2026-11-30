import io
import tempfile
import unittest
from pathlib import Path

from p2p.cli import P2PShell
from p2p.client import P2PClient
from p2p.indexer import Indexer
from p2p.peer_store import PeerStore
from p2p.server import TCPServer


class CLITests(unittest.TestCase):
    def test_peers_local_search_download_and_quit_with_onecmd(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            remote_shared = root / "remote_shared"
            local_shared = root / "local_shared"
            local_downloads = root / "local_downloads"
            remote_shared.mkdir()
            local_shared.mkdir()

            content = b"hello-p2p-cli-world-0123456789"
            (remote_shared / "report.txt").write_bytes(content)

            remote_indexer = Indexer(remote_shared, chunk_size=8)
            [remote_meta] = remote_indexer.scan()

            remote_server = TCPServer(host="127.0.0.1", port=0, indexer=remote_indexer)
            _, remote_port = remote_server.start()

            local_indexer = Indexer(local_shared, chunk_size=8)
            local_indexer.scan()

            store = PeerStore(ttl=30.0)
            store.upsert("remote-node", "127.0.0.1", remote_port)
            client = P2PClient(
                peer_store=store,
                download_dir=local_downloads,
                socket_timeout=1.0,
            )

            stdout = io.StringIO()
            shell = P2PShell(
                peer_id="local-node",
                indexer=local_indexer,
                peer_store=store,
                client=client,
                stdin=io.StringIO(""),
                stdout=stdout,
            )

            try:
                self.assertFalse(shell.onecmd("peers"))
                self.assertFalse(shell.onecmd("local"))
                self.assertFalse(shell.onecmd("search report"))
                self.assertFalse(shell.onecmd("download 1"))
                self.assertTrue(shell.onecmd("quit"))
            finally:
                remote_server.stop()

            output = stdout.getvalue()
            self.assertIn("remote-node @ 127.0.0.1:", output)
            self.assertIn("report.txt", output)
            self.assertIn("Downloaded and verified:", output)
            self.assertIn(remote_meta.file_id[:12], output)
            self.assertEqual((local_downloads / "report.txt").read_bytes(), content)


if __name__ == "__main__":
    unittest.main()