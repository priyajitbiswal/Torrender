# Torrender

A lightweight, educational BitTorrent client written in Python from scratch using **only the Python standard library** — including a CLI and a built-in web dashboard.

---

## Features

- **Bencode codec** — clean encoder/decoder with strict spec validation (`BencodeError`, `bool` guard, leading-zero checks)
- **Torrent metadata parser** — parses single-file and multi-file `.torrent` files into a unified `TorrentMetadata` model with path-traversal protection
- **HTTP, HTTPS & UDP (BEP 15) tracker support** — supports `announce`, `announce-list` fallback, `udp://` trackers, compact IPv4 (`peers`), compact IPv6 (`peers6`), and dictionary peer lists
- **Async multi-peer downloads** — connects concurrently with `asyncio`, handles `BITFIELD`, `HAVE`, `CHOKE`/`UNCHOKE`, self-connection rejection, and 16-block pipelined requests
- **Rarest-first & endgame scheduling** — prioritizes pieces held by the fewest peers and shares final in-flight pieces across workers in endgame mode
- **Resilient peer pool** — reconnects dropped working peers with backoff and re-announces to trackers if the peer pool runs dry
- **Direct-to-disk storage & resume** — writes verified pieces straight to disk at exact byte offsets (low RAM usage) and verifies existing pieces on startup to resume interrupted downloads
- **Built-in Web Dashboard (`--web`)** — zero-dependency browser UI showing live progress, speed, ETA, piece map visualization, connected peers, file list, and interactive download launching
- **CLI with `argparse`** — pass any `.torrent` file, output destination, peer limit, web flags, and verbose logging flag

---

## Project Structure

```text
torrender/
├── pyproject.toml
├── README.md
├── DOCUMENTATION.md
├── torrents/
├── tests/
│   ├── test_bencode.py         # Bencode codec unit tests
│   ├── test_downloader.py      # Mock-peer end-to-end, reconnect & endgame tests
│   ├── test_protocol.py        # Handshake, message framing & bitfield tests
│   ├── test_storage.py         # Disk I/O, multi-file & resume tests
│   ├── test_torrent.py         # .torrent metadata & safety tests
│   ├── test_tracker.py         # HTTP/UDP tracker & IPv4/IPv6 peer tests
│   └── test_web.py             # Web dashboard server & API tests
└── src/torrender/
    ├── __init__.py             # Public API exports
    ├── bencode.py              # Bencode encoder/decoder
    ├── protocol.py             # Wire message IDs, Bitfield, binary codecs
    ├── torrent.py              # .torrent parser & SHA-1 verification
    ├── tracker.py              # HTTP/HTTPS/UDP tracker announce & peer discovery
    ├── storage.py              # Direct-to-disk single/multi-file storage & resume
    ├── peer.py                 # Async TCP peer session & block pipelining
    ├── downloader.py           # Concurrent multi-peer download coordinator
    ├── web.py                  # Built-in HTTP dashboard server & JSON API
    ├── static/
    │   └── index.html          # Browser dashboard UI (piece map, peers, stats)
    └── cli.py                  # argparse CLI entry point
```

---

## Setup & Usage

Requires [uv](https://docs.astral.sh/uv/) and Python 3.13+.

```bash
# Install / sync editable package
uv sync

# Download a torrent via CLI (saves to ./<torrent_name> by default)
uv run torrender torrents/ubuntu-25.10-live-server-amd64.iso.torrent

# Specify custom output path, peer limit, and verbose logging
uv run torrender torrents/ubuntu-25.10-live-server-amd64.iso.torrent -o ubuntu.iso -p 50 -v

# Download with the live web dashboard at http://127.0.0.1:8080
uv run torrender torrents/ubuntu-25.10-live-server-amd64.iso.torrent --web

# Launch the web dashboard alone and start downloads from the browser
uv run torrender --web --web-port 8080

# Run the unit test suite
uv run python -m unittest discover -s tests -v
```

### Using the Library in Python

```python
from torrender import load_torrent, bdecode, bencode

meta = load_torrent("torrents/ubuntu-25.10-live-server-amd64.iso.torrent")
print("Name:", meta.name)
print("Size (MiB):", meta.total_length // (1024 * 1024))
print("Pieces:", meta.num_pieces)
print("Trackers:", meta.trackers)

encoded = bencode({"hello": b"world", "num": 42})
print("Encoded:", encoded)
print("Decoded:", bdecode(encoded))
```

---

## Limitations

- **Download-only** — does not upload/seed pieces to other peers yet
- **No DHT or PEX** — peer discovery relies on HTTP/HTTPS/UDP tracker announces

> Built for learning. Not for production use.
