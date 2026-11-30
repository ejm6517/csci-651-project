import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import main as app_main


class MainEntryPointTests(unittest.TestCase):
    def test_parse_args_custom_values(self) -> None:
        args = app_main.parse_args(
            [
                "--peer-id",
                "node-1",
                "--host",
                "127.0.0.2",
                "--advertise-host",
                "127.0.0.3",
                "--tcp-port",
                "0",
                "--discovery-port",
                "0",
                "--broadcast-addr",
                "127.0.0.1",
                "--shared-dir",
                "/tmp/share",
                "--download-dir",
                "/tmp/dl",
            ]
        )
        self.assertEqual(args.peer_id, "node-1")
        self.assertEqual(args.host, "127.0.0.2")
        self.assertEqual(args.advertise_host, "127.0.0.3")
        self.assertEqual(args.tcp_port, 0)
        self.assertEqual(args.discovery_port, 0)
        self.assertEqual(args.broadcast_addr, "127.0.0.1")
        self.assertEqual(args.shared_dir, Path("/tmp/share"))
        self.assertEqual(args.download_dir, Path("/tmp/dl"))

    def test_run_node_selects_advertised_host(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            shared = root / "shared"
            downloads = root / "downloads"
            shared.mkdir()

            cases = (
                ("127.0.0.2", None, "127.0.0.2"),
                ("0.0.0.0", "127.0.0.3", "127.0.0.3"),
                ("0.0.0.0", None, None),
            )
            for bind_host, configured_host, expected_host in cases:
                with self.subTest(bind_host=bind_host, configured_host=configured_host):
                    argv = [
                        "--host",
                        bind_host,
                        "--shared-dir",
                        str(shared),
                        "--download-dir",
                        str(downloads),
                    ]
                    if configured_host is not None:
                        argv.extend(["--advertise-host", configured_host])
                    args = app_main.parse_args(argv)

                    with (
                        patch("main.TCPServer") as server_cls,
                        patch("main.UDPDiscoveryService") as discovery_cls,
                        patch("main.P2PShell"),
                    ):
                        server_cls.return_value.start.return_value = (bind_host, 43210)
                        app_main.run_node(args)

                    self.assertEqual(
                        discovery_cls.call_args.kwargs["advertised_host"],
                        expected_host,
                    )

    def test_run_node_starts_runs_shell_and_stops_services(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            shared = root / "shared"
            downloads = root / "downloads"
            shared.mkdir()
            (shared / "hello.txt").write_bytes(b"hello world")

            args = app_main.parse_args(
                [
                    "--peer-id",
                    "test-node",
                    "--host",
                    "127.0.0.1",
                    "--tcp-port",
                    "0",
                    "--discovery-port",
                    "0",
                    "--broadcast-addr",
                    "127.0.0.1",
                    "--broadcast-interval",
                    "60.0",
                    "--shared-dir",
                    str(shared),
                    "--download-dir",
                    str(downloads),
                ]
            )

            stdin = io.StringIO("local\nquit\n")
            stdout = io.StringIO()

            with patch("sys.stdin", stdin), patch("sys.stdout", stdout):
                exit_code = app_main.run_node(args)

            self.assertEqual(exit_code, 0)
            self.assertIn("hello.txt", stdout.getvalue())
            self.assertTrue(downloads.is_dir())


if __name__ == "__main__":
    unittest.main()