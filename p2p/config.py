"""Shared default settings for the P2P application.

Import application-wide defaults from this module so command-line options and
service constructors use the same values.
"""

from pathlib import Path

#: Maximum file chunk size in bytes (64 KiB).
CHUNK_SIZE: int = 65536

#: Directory scanned for files to share.
DEFAULT_SHARED_DIR: Path = Path("./shared")

#: Directory where downloaded files are written.
DEFAULT_DOWNLOAD_DIR: Path = Path("./downloads")

#: Default age in seconds before an unseen peer is expired.
DEFAULT_PEER_TTL: float = 15.0

#: Default UDP port used for peer announcements.
DEFAULT_DISCOVERY_PORT: int = 37020

#: Default delay between peer announcements, in seconds.
DEFAULT_BROADCAST_INTERVAL: float = 2.0

#: Default UDP listener polling timeout, in seconds.
DEFAULT_POLL_TIMEOUT: float = 0.2

#: Maximum UDP announcement datagram size accepted by the listener.
MAX_DATAGRAM_BYTES: int = 4096

#: Default timeout in seconds for each client TCP request.
DEFAULT_CLIENT_TIMEOUT: float = 3.0

#: Default maximum number of concurrent peer searches.
DEFAULT_SEARCH_WORKERS: int = 8

#: Default maximum number of concurrent download workers.
DEFAULT_DOWNLOAD_WORKERS: int = 4

#: Default number of additional attempts for a failed chunk.
DEFAULT_CHUNK_RETRIES: int = 3

#: Timeout in seconds for accepted TCP connections.
DEFAULT_SOCKET_TIMEOUT: float = 5.0

#: Timeout in seconds between TCP accept-loop polls.
DEFAULT_ACCEPT_TIMEOUT: float = 0.2

#: Default number of concurrent TCP connection workers.
DEFAULT_MAX_WORKERS: int = 16

#: Legacy setting retained for callers that imported the old constant.
#: Runtime discovery uses :data:`DEFAULT_DISCOVERY_PORT`.
DISCOVERY_PORT: int = 6881

#: Legacy timeout setting retained for callers; services use their own defaults.
SOCKET_TIMEOUT: int = 900

#: Legacy peer lifetime retained for callers; the registry uses
#: :data:`DEFAULT_PEER_TTL`.
PEER_TTL: int = 900