# Torrender

A lightweight BitTorrent client written in Python from scratch. No external dependencies — built entirely on Python's standard library to demonstrate the core mechanics of the BitTorrent protocol.

**Successfully tested** — downloaded a 2.1 GB Ubuntu Server ISO from 17 concurrent peers.

---

## Features

- **Bencode codec** — full encoder/decoder for `.torrent` file parsing
- **HTTP tracker support** — announces to trackers (HTTP & HTTPS) and parses compact peer lists
- **BitTorrent protocol** — complete handshake, message framing, and wire protocol implementation
- **Async multi-peer downloads** — connects to dozens of peers simultaneously using `asyncio`
- **Piece verification** — SHA-1 hash check on every downloaded piece
- **Concurrent piece scheduling** — distributes work across peers with lock-based coordination
- **Connection resilience** — handles dropped connections, timeouts, and network interruptions gracefully
- **IPv6 support** — works with both IPv4 and IPv6 peers

---

## Project Structure

```
torrender/
├── pyproject.toml              # Project config & CLI entry point
├── .gitignore
├── README.md
├── torrents/                   # .torrent files
└── src/torrender/              # Package source
    ├── __init__.py             # Public API exports
    ├── cli.py                  # CLI entry point
    ├── protocol.py             # Shared constants (message IDs, block size)
    ├── bencode.py              # Bencode encoder/decoder
    ├── tracker.py              # Tracker communication & peer discovery
    ├── peer.py                 # Synchronous single-peer downloader
    └── downloader.py           # Async multi-peer concurrent downloader
```

---

## Setup

Requires [uv](https://docs.astral.sh/uv/) and Python 3.13+.

```bash
# Clone and install
uv sync

# Download a torrent
uv run torrender

# Parse a .torrent file
uv run python -c "
from torrender import bdecode
with open('torrents/ubuntu-25.10-live-server-amd64.iso.torrent', 'rb') as f:
    data = bdecode(f.read())
info = data[b'info']
print('Name:', info[b'name'].decode())
print('Size:', info[b'length'] // 1024 // 1024, 'MB')
print('Pieces:', len(info[b'pieces']) // 20)
print('Tracker:', data[b'announce'].decode())
"

# Use the bencode library
uv run python -c "
from torrender import bdecode, bencode
encoded = bencode({'hello': b'world', 'num': 42})
print('Encoded:', encoded)
print('Decoded:', bdecode(encoded))
"
```

To download a different torrent, update `TORRENT_FILE` and `OUTPUT_FILE` in `src/torrender/cli.py`.

---

## How It Works

```
┌─────────────┐     ┌──────────┐      ┌───────────────┐      ┌──────────┐
│ .torrent    │────▶│ Tracker  │────▶│ Peer Workers  │────▶│ Output   │
│ file        │     │ announce │      │ (async x50)   │      │ file     │
│ (bencode)   │     │ (HTTP/S) │      │ download +    │      │ (joined  │
│             │     │          │      │ verify pieces │      │  pieces) │
└─────────────┘     └──────────┘      └───────────────┘      └──────────┘
```

1. **Parse** the `.torrent` file using the bencode decoder
2. **Announce** to the tracker with the info_hash to get a peer list
3. **Connect** to peers, perform the BitTorrent handshake
4. **Download** pieces concurrently from multiple peers
5. **Verify** each piece against its SHA-1 hash
6. **Assemble** all verified pieces and write the complete file

---

## Module Overview

| Module | Purpose |
|--------|---------|
| `bencode.py` | Decode/encode the bencode format used by `.torrent` files |
| `protocol.py` | Shared constants — message IDs, block size, protocol string, client ID |
| `tracker.py` | HTTP/HTTPS tracker announce, compact & dictionary peer list parsing |
| `peer.py` | Synchronous peer — TCP handshake, message handling, single-peer download |
| `downloader.py` | Async engine — concurrent peer workers, piece scheduling, hash verification |
| `cli.py` | Entry point — connects tracker → peers → download → file |

---

## Limitations

- **No resume support** — interrupted downloads start from scratch
- **Single-file torrents only** — multi-file torrents are parsed but not written correctly
- **All pieces held in memory** — file is written only after 100% completion
- **HTTP trackers only** — no UDP tracker protocol
- **No seeding** — download only, does not upload to other peers
- **No DHT** — relies entirely on the tracker for peer discovery

---

> Built for learning. Not for production use.
