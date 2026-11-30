# P2P file sharing implementation plan

## Phase 1: Foundation & Local File Integrity

Build and test all file-chunking and hashing logic offline before introducing sockets or threads.

1. `chore: initialize project layout and config`
    Create the package skeleton (p2p/, tests/, main.py, .gitignore) and p2p/config.py with shared constants (CHUNK_SIZE = 65536, DISCOVERY_PORT, SOCKET_TIMEOUT, PEER_TTL).

2. `feat(chunker): add chunk reading and SHA-256 hashing`
    Implement pure functions in p2p/chunker.py to read a specific chunk_index from a file, compute per-chunk SHA-256 hashes, and compute the full-file SHA-256 hash (file_id). Add unit tests.

3. `feat(chunker): add chunk reassembly and integrity verification`
    Add a file writer that validates each incoming chunk against its expected SHA-256 hash before writing it at chunk_index * CHUNK_SIZE, then verifies the final assembled file hash upon completion.

4. `feat(indexer): build local file catalog and search`
    Create p2p/indexer.py to scan a local shared directory, build an in-memory metadata map (file_id, filename, size, chunk_count, chunk_hashes), and support case-insensitive substring queries.

## Phase 2: Wire Protocol & Multi-Threaded TCP Server

Establish reliable message boundaries over TCP before adding peer logic.

5. `feat(protocol): implement length-prefixed message framing`
    In p2p/protocol.py, build send_message(sock, header_dict, payload=b"") and recv_message(sock) using a 4-byte big-endian length prefix (struct.pack("!I", ...)). This prevents TCP stream fragmentation and handles mixed JSON metadata plus raw binary chunk payloads cleanly.

6. `feat(server): create single-threaded TCP server skeleton`
    Add p2p/server.py to bind a TCP listening socket, accept one connection, handle a basic PING / PONG message using protocol.py, and close cleanly.

7. `feat(server): add concurrency with per-connection threads`
    Update server.py to dispatch each accepted socket to a ThreadPoolExecutor (or daemon threading.Thread) and coordinate graceful shutdown via a threading.Event.

## Phase 3: Peer Discovery

Keep peer discovery isolated for modularity (swap UDP broadcast for a tracker or DHT without touching the transfer layer).

8. `feat(peer-store): add thread-safe peer registry`
    Implement p2p/peer_store.py using a dictionary keyed by (ip, tcp_port) storing last_seen timestamps, guarded by a threading.Lock. Add a helper to prune expired peers.

9. `feat(discovery): implement UDP broadcast peer announcements`
    In p2p/discovery.py, run two background threads: a beacon that broadcasts (peer_id, tcp_port) over UDP every few seconds, and a listener that registers incoming announcements in PeerStore (ignoring its own peer_id).

## Phase 4: Remote Indexing & Searching

Connect the local catalog to the network so peers can discover what files exist.

10. `feat(server): handle SEARCH and FILE_INFO requests`
    Extend the request router in server.py to answer SEARCH (returning matching file summaries from Indexer) and FILE_INFO (returning chunk count and the full list of chunk hashes for a requested file_id).

11. `feat(client): implement concurrent network-wide search`
    Create p2p/client.py to fan out SEARCH requests to all peers in PeerStore using ThreadPoolExecutor, aggregate results by file_id, and track which peers hold each file.

## Phase 5: Chunked Transfer & Multi-Peer Downloading

Build the downloader in three small increments: single-peer sequential, multi-peer parallel, and fault-tolerant retries.

12. `feat(server): serve file chunks via GET_CHUNK`
    Add a GET_CHUNK handler to server.py that fetches (file_id, chunk_index) through chunker.py and returns the raw bytes in the framed response payload.

13. `feat(client): download a file sequentially from one peer`
    Implement a basic download loop in client.py that requests FILE_INFO, fetches chunks 0 through N - 1 one at a time, validates each chunk's SHA-256 hash, and writes the verified output file.

14. `feat(client): parallelize chunk downloads across peers`
    Refactor the downloader to use a thread-safe queue.Queue of pending chunk indices and a pool of worker threads, assigning different peers to fetch different chunks concurrently.

15. `feat(client): add retry handling for corrupted or failed chunks`
    Catch socket timeouts, disconnects, and SHA-256 mismatches during chunk downloads; re-queue the failed chunk index and retry from an alternate peer up to a configured retry limit.

## Phase 6: CLI, Wiring & End-to-End Verification

16. `feat(cli): build interactive command-line interface`
    Create p2p/cli.py using Python's built-in cmd.Cmd to expose peers, local, search QUERY, download FILE_ID, and quit.

17. `feat(app): wire modules and lifecycle in main.py`
    Parse startup arguments (--port, --shared-dir, --download-dir, optional --bootstrap ip:port), start the TCP server and UDP discovery threads, launch the CLI loop, and trap KeyboardInterrupt for clean shutdown.

18. `test: add local multi-peer integration test`
    Write an automated test in tests/ that launches three peer instances on localhost (distinct ports and temporary directories), verifies discovery and search, downloads a multi-chunk file across two seeders, and simulates a corrupted chunk to confirm retry recovery.