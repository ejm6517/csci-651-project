from __future__ import annotations

import cmd
import io
import shlex
from typing import TextIO

from p2p.client import ClientError, P2PClient, SearchResult
from p2p.indexer import Indexer
from p2p.peer_store import PeerInfo, PeerStore


def format_bytes(num_bytes: int) -> str:
    """Format a byte count into a compact human-readable string."""
    if num_bytes < 1024:
        return f"{num_bytes} B"
    units = ("KiB", "MiB", "GiB", "TiB")
    value = float(num_bytes)
    for unit in units:
        value /= 1024.0
        if value < 1024.0 or unit == units[-1]:
            return f"{value:.1f} {unit}"
    return f"{num_bytes} B"


class P2PShell(cmd.Cmd):
    """Interactive command-line interface for a P2P file-sharing node."""

    intro = "P2P file-sharing shell ready. Type 'help' or '?' for commands."
    prompt = "p2p> "

    def __init__(
        self,
        peer_id: str,
        indexer: Indexer,
        peer_store: PeerStore,
        client: P2PClient,
        stdin: TextIO | None = None,
        stdout: TextIO | None = None,
    ) -> None:
        super().__init__(
            stdin=stdin if stdin is not None else io.StringIO(""),
            stdout=stdout if stdout is not None else io.StringIO(),
        )
        if stdin is None:
            import sys

            self.stdin = sys.stdin
        if stdout is None:
            import sys

            self.stdout = sys.stdout

        self.peer_id = peer_id
        self.indexer = indexer
        self.peer_store = peer_store
        self.client = client
        self._last_results: list[SearchResult] = []

    def run(self) -> None:
        """Start the interactive command loop and handle Ctrl+C / EOF cleanly."""
        try:
            self.cmdloop()
        except KeyboardInterrupt:
            self.stdout.write("\nExiting...\n")
            self.stdout.flush()

    def emptyline(self) -> bool:
        """Do not repeat the previous command on an empty line."""
        return False

    def do_peers(self, arg: str) -> bool:
        """List active known peers: peers"""
        del arg
        peers = self.peer_store.list_peers(prune=True)
        if not peers:
            self.stdout.write("No active peers discovered.\n")
            return False

        self.stdout.write(f"Active peers ({len(peers)}):\n")
        for idx, peer in enumerate(peers, start=1):
            self.stdout.write(
                f"  [{idx}] {peer.peer_id} @ {peer.host}:{peer.tcp_port}\n"
            )
        return False

    def do_local(self, arg: str) -> bool:
        """Rescan and list locally shared files: local"""
        del arg
        files = self.indexer.scan()
        if not files:
            self.stdout.write(f"No shared files in {self.indexer.shared_dir}\n")
            return False

        self.stdout.write(f"Local shared files ({len(files)}):\n")
        for meta in files:
            short_id = meta.file_id[:12]
            self.stdout.write(
                f"  {short_id}...  {meta.filename}  "
                f"({format_bytes(meta.size)}, {meta.chunk_count} chunks)\n"
            )
        return False

    def do_search(self, arg: str) -> bool:
        """Search known peers for files: search [query]"""
        query = arg.strip()
        results = self.client.search(query)
        self._last_results = results

        if not results:
            self.stdout.write("No matching files found.\n")
            return False

        self.stdout.write(f"Search results ({len(results)}):\n")
        for idx, item in enumerate(results, start=1):
            peer_addrs = ", ".join(f"{p.host}:{p.tcp_port}" for p in item.peers)
            short_id = item.file_id[:12]
            self.stdout.write(
                f"  [{idx}] {short_id}...  {item.filename}  "
                f"({format_bytes(item.size)}, {item.chunk_count} chunks)  "
                f"peers=[{peer_addrs}]\n"
            )
        return False

    def _resolve_target(self, token: str) -> tuple[str, list[PeerInfo]] | None:
        """Resolve a search result index (1-based), full file_id, or unique prefix."""
        if token.isdigit():
            index = int(token) - 1
            if 0 <= index < len(self._last_results):
                chosen = self._last_results[index]
                return chosen.file_id, list(chosen.peers)
            self.stdout.write(f"Invalid search result index: {token}\n")
            return None

        # Check cached search results first for exact or prefix match.
        prefix_matches = [
            item for item in self._last_results if item.file_id.startswith(token)
        ]
        if len(prefix_matches) == 1:
            chosen = prefix_matches[0]
            return chosen.file_id, list(chosen.peers)
        if len(prefix_matches) > 1:
            self.stdout.write(f"Ambiguous file_id prefix '{token}'; provide more characters.\n")
            return None

        # Fall back to all active peers in PeerStore.
        active_peers = self.peer_store.list_peers(prune=True)
        return token, active_peers

    def do_download(self, arg: str) -> bool:
        """Download a file by search result index or file_id: download <index|file_id>"""
        tokens = shlex.split(arg.strip())
        if not tokens:
            self.stdout.write("Usage: download <index|file_id>\n")
            return False

        resolved = self._resolve_target(tokens[0])
        if resolved is None:
            return False

        file_id, candidate_peers = resolved
        if not candidate_peers:
            self.stdout.write("No peers available to download from.\n")
            return False

        try:
            output_path = self.client.download_file_parallel(candidate_peers, file_id)
        except (ClientError, ValueError) as exc:
            self.stdout.write(f"Download failed: {exc}\n")
            return False

        self.stdout.write(f"Downloaded and verified: {output_path}\n")

        # Refresh local index if downloaded into the shared directory.
        try:
            if output_path.parent.resolve() == self.indexer.shared_dir.resolve():
                self.indexer.scan()
        except OSError:
            pass

        return False

    def do_quit(self, arg: str) -> bool:
        """Exit the P2P shell: quit"""
        del arg
        self.stdout.write("Goodbye.\n")
        return True

    def do_exit(self, arg: str) -> bool:
        """Exit the P2P shell: exit"""
        return self.do_quit(arg)

    def do_EOF(self, arg: str) -> bool:
        """Exit on EOF signal."""
        del arg
        self.stdout.write("\n")
        return True