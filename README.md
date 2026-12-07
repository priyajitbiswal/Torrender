# Torrender

A lightweight, educational BitTorrent client written in Python from scratch using **only the Python standard library** — featuring a full CLI, seeding, DHT, PEX, magnet links, and a built-in web dashboard.

---

## Features

- **Bencode codec** — strict encoder/decoder (`bencode`, `bdecode`, `bdecode_prefix`) with `bool` and malformed-input validation
- **Torrent & Magnet support** — parses single-file and multi-file `.torrent` files (`TorrentMetadata`) as well as `magnet:?xt=urn:btih:...` links (hex/base32 + BEP 9 `ut_metadata` exchange)
- **HTTP, HTTPS & UDP (BEP 15) trackers** — `announce`, `announce-list` fallback, compact IPv4 (`peers`), compact IPv6 (`peers6`), and dictionary peer lists
- **Trackerless discovery (DHT & PEX)** — iterative Kademlia BEP 5 DHT (`get_peers` over UDP) and BEP 10 / BEP 11 Peer Exchange (`ut_pex`)
- **Async multi-peer downloads & seeding** — concurrent `asyncio` peer workers, inbound TCP peer listener, block serving, and tit-for-tat choking (top 4 contributors + 1 optimistic unchoke)
- **Scheduling & throttling** — rarest-first + endgame mode, `--sequential` streaming mode, and token-bucket download/upload bandwidth limits (`--max-speed`, `--max-upload-speed`)
- **Direct-to-disk storage & resume** — writes verified pieces directly to exact disk byte offsets (minimal RAM) and verifies existing pieces on startup to resume interrupted downloads
- **Built-in Web Dashboard (`--web`)** — zero-dependency browser UI displaying live progress, download/upload speeds, ETA, piece-map visualization, connected peers, file list, and interactive `.torrent`/magnet launching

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
│   ├── test_dht.py             # BEP 5 DHT (KRPC) lookup tests
│   ├── test_downloader.py      # Mock-peer end-to-end, reconnect, endgame & throttling tests
│   ├── test_magnet.py          # Magnet URI parsing & BEP 9 metadata tests
│   ├── test_pex.py             # BEP 10 / BEP 11 PEX peer exchange tests
│   ├── test_protocol.py        # Handshake, message framing & bitfield tests
│   ├── test_seeding.py         # Inbound seeder -> leecher & tit-for-tat choking tests
│   ├── test_storage.py         # Disk I/O, multi-file & resume tests
│   ├── test_torrent.py         # .torrent metadata & safety tests
│   ├── test_tracker.py         # HTTP/UDP tracker & IPv4/IPv6 peer tests
│   └── test_web.py             # Web dashboard server & API tests
└── src/torrender/
    ├── __init__.py             # Public API exports
    ├── bencode.py              # Bencode encoder/decoder
    ├── protocol.py             # Wire message IDs, Bitfield, RateLimiter, binary codecs
    ├── torrent.py              # .torrent parser & SHA-1 verification
    ├── tracker.py              # HTTP/HTTPS/UDP tracker announce & peer discovery
    ├── dht.py                  # BEP 5 DHT (KRPC) trackerless peer discovery
    ├── magnet.py               # Magnet link parser & BEP 9 ut_metadata exchange
    ├── storage.py              # Direct-to-disk single/multi-file storage & resume
    ├── peer.py                 # Async TCP peer session, pipelining & BEP 10/11 extensions
    ├── downloader.py           # Concurrent download/seed coordinator & tit-for-tat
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

# Download a .torrent file
uv run torrender torrents/ubuntu-25.10-live-server-amd64.iso.torrent

# Download from a magnet link with speed cap and sequential mode
uv run torrender "magnet:?xt=urn:btih:..." --sequential --max-speed 2M

# Download, seed afterward, and monitor in the web dashboard
uv run torrender torrents/ubuntu-25.10-live-server-amd64.iso.torrent --seed --web

# Launch the web dashboard standalone at http://127.0.0.1:8080
uv run torrender --web --web-port 8080

# Run the full unit test suite
uv run python -m unittest discover -s tests -v
```

### Using the Library in Python

```python
from torrender import load_torrent, parse_magnet_uri, bdecode, bencode

meta = load_torrent("torrents/ubuntu-25.10-live-server-amd64.iso.torrent")
print("Name:", meta.name)
print("Size (MiB):", meta.total_length // (1024 * 1024))
print("Pieces:", meta.num_pieces)
print("Trackers:", meta.trackers)

magnet = parse_magnet_uri("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=Demo")
print("Magnet info_hash:", magnet.info_hash.hex())
```

> Built for learning. Not for production use.
