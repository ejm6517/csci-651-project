from pathlib import Path

CHUNK_SIZE: int = 65536  # 64 KiB, maximum size of a file chunk
DEFAULT_SHARED_DIR: Path = Path("./shared") # Directory for standard P2P files
DEFAULT_DOWNLOAD_DIR: Path = Path("./downloads") # Directory for chunks received from peers

DISCOVERY_PORT: int = 6881 # Default listening port
SOCKET_TIMEOUT: int= 900 # Socket lifespan (in seconds)
PEER_TTL: int = 900 # Peer lifespan (in seconds)