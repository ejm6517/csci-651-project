# P2P File Sharing

A Python peer-to-peer file-sharing application. Nodes announce their TCP
endpoint over UDP, search one another's shared directories, and download
files in verified chunks.

## Requirements

- Python 3.10 or newer
- IPv4 connectivity between peers
- No third-party packages are required to run the application

## Start a node

From the project directory, start a node with the defaults:

```powershell
python main.py
```

The node creates `shared/` and `downloads/` directories if they do not
already exist. Put files directly in `shared/`; the `local` shell command
rescans that directory. The node starts its TCP server and UDP discovery
service, then opens an interactive prompt.

Use `python main.py --help` to see every option. For example, to set a peer
ID and use separate directories:

```powershell
python main.py `
  --peer-id node-a `
  --shared-dir .\shared `
  --download-dir .\downloads
```

### Two peers on a LAN

Replace the example addresses and broadcast address with values for your
network (see [Find the correct network addresses](#find-the-correct-network-addresses)
below). Both nodes must use the same discovery UDP port and broadcast target.
The advertised host must be the address peers can use to reach that node.

On the computer whose LAN address is `192.168.1.42`:

```powershell
python main.py `
  --peer-id node-a `
  --host 0.0.0.0 `
  --advertise-host 192.168.1.42 `
  --tcp-port 48001 `
  --discovery-port 37020 `
  --broadcast-addr 192.168.1.255 `
  --shared-dir .\shared_a `
  --download-dir .\downloads_a
```

On the computer whose LAN address is `192.168.1.73`, use the same discovery
settings but its own host address, TCP port, and directories:

```powershell
python main.py `
  --peer-id node-b `
  --host 0.0.0.0 `
  --advertise-host 192.168.1.73 `
  --tcp-port 48002 `
  --discovery-port 37020 `
  --broadcast-addr 192.168.1.255 `
  --shared-dir .\shared_b `
  --download-dir .\downloads_b
```

If you bind `--host` to a specific local address instead of `0.0.0.0`, that
address is advertised automatically; `--advertise-host` is only needed when
the desired peer-facing address differs from the bind address or the UDP
source address. Binding to `0.0.0.0` accepts TCP connections on all local
IPv4 interfaces, but it is not itself a usable advertised address.

### Single node or a node with an ephemeral TCP port

For a quick local start, the default TCP port `0` asks the operating system
to select a port. The selected port is included in announcements:

```powershell
python main.py `
  --peer-id laptop `
  --host 0.0.0.0 `
  --tcp-port 0 `
  --shared-dir .\shared `
  --download-dir .\downloads
```

Use an ephemeral TCP port when firewall rules do not require a fixed port.
For a LAN deployment, choose a fixed port and allow inbound TCP traffic on
that port. Allow inbound UDP traffic on the discovery port as well.

### Multiple interfaces or NAT

On a computer with Wi-Fi, Ethernet, VPN, or virtual adapters, the default
UDP route may use a different interface than peers expect. Set
`--broadcast-addr` to the broadcast address for the intended interface and
set `--advertise-host` to that interface's IPv4 address. The bind address
still has to accept connections on the advertised address; `0.0.0.0` is
useful when the server should listen on all local interfaces.

For example, if the intended interface is `10.20.30.40/24`, its subnet
broadcast address is `10.20.30.255`:

```powershell
python main.py `
  --peer-id vpn-node `
  --host 0.0.0.0 `
  --advertise-host 10.20.30.40 `
  --tcp-port 48001 `
  --discovery-port 37020 `
  --broadcast-addr 10.20.30.255
```

The application does not configure routers, firewalls, or NAT port
forwarding. A peer behind NAT may need a reachable/forwarded TCP port, and
UDP broadcast discovery normally stays within one broadcast domain.

## Interactive commands

| Command | Description |
| --- | --- |
| `peers` | List discovered peers and their TCP endpoints. |
| `local` | Rescan and list this node's shared files. |
| `search [query]` | Search peer filenames and file IDs. An empty query lists all available files. |
| `download <index or file_id>` | Download a recent search result by its one-based index, or use a file ID/prefix. |
| `quit` / `exit` | Stop the shell and shut down the node. |

Downloads are saved to the configured download directory unless the client
is used programmatically with a different output path. Each chunk and the
complete file are checked against SHA-256 digests before the final file is
written.

## Network behavior

- Discovery uses UDP port `37020` by default and sends announcements every
  two seconds to `255.255.255.255`.
- Peers expire from the local peer registry after 15 seconds without an
  announcement.
- TCP port `0` asks the operating system to select an available port; the
  selected port is included in discovery announcements.
- Peers must use compatible discovery ports and broadcast targets, and
  firewalls must allow the corresponding UDP discovery and TCP transfer
  traffic.
- The application currently uses IPv4 sockets. On networks that do not
  support limited broadcast, configure `--broadcast-addr` with an address
  reachable by the other nodes.
- `--discovery-port` must be the same non-zero UDP port on every node in a
  swarm. Port `0` is useful for isolated socket tests, not normal peer
  discovery.
- Addresses in `127.0.0.0/8` are loopback-only: they work between processes
  on the same computer, not between computers on a LAN. They are also not a
  substitute for a LAN broadcast address.

## Find the correct network addresses

On Windows, start with the interface configuration:

```powershell
Get-NetIPConfiguration
```

Choose the active Ethernet, Wi-Fi, or VPN adapter that can reach the other
peers; ignore loopback and unrelated virtual adapters. To list its IPv4
address and prefix length:

```powershell
Get-NetIPAddress -AddressFamily IPv4 |
  Select-Object InterfaceAlias, IPAddress, PrefixLength
```

You can also run `ipconfig /all` and find the adapter's **IPv4 Address** and
**Subnet Mask**. The address following `/` is the prefix length. For example,
`192.168.1.42` with subnet mask `255.255.255.0` is `192.168.1.42/24`.

The directed broadcast address is the subnet address with all host bits set.
For a `/24` network, that means the last octet is `255`. To calculate it
without guessing, substitute your IPv4 address and prefix in this command:

```powershell
python -c "import ipaddress; print(ipaddress.ip_interface('192.168.1.42/24').network.broadcast_address)"
```

For the example above, the result is `192.168.1.255`; use that as
`--broadcast-addr` on each peer in that subnet. Do not copy the example
address unless it is actually on your network. Some networks block directed
broadcasts, and routers generally do not forward broadcast traffic. If
discovery still fails, verify that:

1. Both nodes use the same non-zero `--discovery-port`.
2. Both nodes send to a broadcast address that reaches the other node's
   interface.
3. The advertised host is the node's reachable IPv4 address, not
   `0.0.0.0` or a `127.*` loopback address.
4. The operating-system firewall permits UDP discovery and TCP traffic on
   each node's selected TCP port.
5. The nodes are on the same broadcast domain, or the network explicitly
   provides a way to relay discovery across subnets.

## Run tests

```powershell
python -m unittest discover -s tests
```

The suite includes protocol, discovery, indexing, search, download, and
end-to-end tests.

## API documentation

Public modules, classes, and functions have Sphinx-compatible docstrings.
To build the HTML API reference:

```powershell
python -m pip install -r docs\requirements.txt
python -m sphinx -b html docs docs\_build\html
```

Open `docs/_build/html/index.html` after a successful build.

## Project layout

- `main.py` — command-line arguments and node startup/shutdown.
- `p2p/config.py` — shared application defaults.
- `p2p/discovery.py` — UDP peer announcements and registration.
- `p2p/peer_store.py` — thread-safe peer registry and expiration.
- `p2p/indexer.py` — shared-file catalog and search.
- `p2p/server.py` and `p2p/client.py` — TCP requests, search, and downloads.
- `p2p/protocol.py` — framed JSON-header and binary-payload messages.
- `p2p/chunker.py` — chunk hashing, verification, and assembly.
- `p2p/cli.py` — interactive node shell.