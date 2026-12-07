# Torrender: Complete Codebase & BitTorrent Protocol Documentation

This document provides an architectural and module-by-module guide to **Torrender**, an educational, zero-dependency BitTorrent client written in Python 3.13+ using only the Python standard library (`asyncio`, `socket`, `struct`, `urllib`, `hashlib`, `http.server`, `argparse`, `logging`, `pathlib`, `dataclasses`, and `enum`).

---

## Table of Contents

1. [BitTorrent Protocol Fundamentals](#1-bittorrent-protocol-fundamentals)
   - [Core Terminology](#core-terminology)
   - [The Anatomy of a `.torrent` File & Magnet Links](#the-anatomy-of-a-torrent-file--magnet-links)
   - [The Bencode Format](#the-bencode-format)
   - [Trackers (HTTP/HTTPS & UDP BEP 15) and DHT (BEP 5)](#trackers-httphttps--udp-bep-15-and-dht-bep-5)
   - [The Peer Wire Protocol & Extensions (BEP 3, 9, 10, 11)](#the-peer-wire-protocol--extensions-bep-3-9-10-11)
   - [Pieces, Blocks, and SHA-1 Verification](#pieces-blocks-and-sha-1-verification)
2. [Project Architecture Overview](#2-project-architecture-overview)
   - [Component Relationship Diagram](#component-relationship-diagram)
   - [End-to-End Execution Flow](#end-to-end-execution-flow)
3. [Module-by-Module Breakdown](#3-module-by-module-breakdown)
   - [`src/torrender/protocol.py`](#srctorrenderprotocolpy)
   - [`src/torrender/bencode.py`](#srctorrenderbencodepy)
   - [`src/torrender/torrent.py`](#srctorrendertorrentpy)
   - [`src/torrender/tracker.py`](#srctorrendertrackerpy)
   - [`src/torrender/dht.py`](#srctorrenderdhtpy)
   - [`src/torrender/magnet.py`](#srctorrendermagnetpy)
   - [`src/torrender/storage.py`](#srctorrenderstoragepy)
   - [`src/torrender/peer.py`](#srctorrenderpeerpy)
   - [`src/torrender/downloader.py`](#srctorrenderdownloaderpy)
   - [`src/torrender/web.py` & `src/torrender/static/index.html`](#srctorrenderwebpy--srctorrenderstaticindexhtml)
   - [`src/torrender/cli.py`](#srctorrenderclipy)
   - [`src/torrender/__init__.py` & `pyproject.toml`](#srctorrender__init__py--pyprojecttoml)
   - [`tests/` Suite](#tests-suite)
4. [Deep Dives: Key Concepts & Engineering Details](#4-deep-dives-key-concepts--engineering-details)
   - [Why `info_hash` Requires Custom URL Encoding](#why-info_hash-requires-custom-url-encoding)
   - [Binary Packing with `struct` and Big-Endian Byte Order](#binary-packing-with-struct-and-big-endian-byte-order)
   - [Bitfield Math (MSB-First Bit Indexing)](#bitfield-math-msb-first-bit-indexing)
   - [Direct-to-Disk Multi-File Mapping & Resume](#direct-to-disk-multi-file-mapping--resume)
   - [Pipelining, Rarest-First, Sequential & Endgame Mode](#pipelining-rarest-first-sequential--endgame-mode)
   - [Tit-for-Tat Choking & Token-Bucket Bandwidth Throttling](#tit-for-tat-choking--token-bucket-bandwidth-throttling)
   - [Self-Connection Protection & Peer Reconnection](#self-connection-protection--peer-reconnection)
5. [Glossary of Terms](#5-glossary-of-terms)

---

## 1. BitTorrent Protocol Fundamentals

Torrender implements core BitTorrent specifications: **BEP 3** (bencode, HTTP tracker, peer wire), **BEP 5** (DHT/KRPC), **BEP 7** (IPv6 compact `peers6`), **BEP 9** (`ut_metadata` magnet metadata exchange), **BEP 10** (Extension Protocol), **BEP 11** (`ut_pex` Peer Exchange), **BEP 12** (`announce-list`), **BEP 15** (UDP trackers), and **BEP 23** (compact IPv4 peers).

### Core Terminology

- **Swarm**: All peers currently sharing a given torrent.
- **Tracker**: A central HTTP, HTTPS, or UDP matchmaker returning peer `(ip, port)` lists.
- **DHT**: A decentralized UDP network (Kademlia) allowing peers to find each other without trackers.
- **Peer / Seeder / Leecher**: A seeder holds 100% of pieces and uploads; a leecher downloads missing pieces while optionally uploading pieces it already holds.
- **Info Hash**: The 20-byte SHA-1 digest of the bencoded `info` dictionary. Uniquely identifies the torrent across trackers, DHT, magnet links, and peer handshakes.
- **Piece & Block**: Files are split into fixed-size **pieces** (verified by SHA-1) and transferred over TCP in `16 KiB` (`16,384`-byte) **blocks**.

### The Anatomy of a `.torrent` File & Magnet Links

A `.torrent` file is a bencoded dictionary containing `announce`, optional `announce-list`, and `info` (`name`, `piece length`, concatenated 20-byte SHA-1 `pieces`, and either `length` for single-file or `files` for multi-file).

A **Magnet URI** (`magnet:?xt=urn:btih:<40-hex or 32-base32>&dn=<name>&tr=<tracker>`) supplies only the `info_hash` (plus optional display name and trackers). Torrender discovers peers via trackers/DHT and downloads the `info` dictionary itself via **BEP 9** before starting piece transfers.

### The Bencode Format

Bencode supports four value types:
- **Integer**: `i42e`, `i-7e` (forbids `-0` and leading zeros like `i03e`)
- **Byte String**: `4:spam` $\to$ `b"spam"`
- **List**: `l4:spami42ee` $\to$ `[b"spam", 42]`
- **Dictionary**: `d3:cow3:mooe` $\to$ `{b"cow": b"moo"}` (keys must be byte strings sorted lexicographically)

### Trackers (HTTP/HTTPS & UDP BEP 15) and DHT (BEP 5)

1. **HTTP/HTTPS Tracker**: `GET` announce with URL-encoded binary `info_hash` and `peer_id`; returns bencoded `peers` (6-byte compact IPv4 or dict list) and optional `peers6` (18-byte compact IPv6).
2. **UDP Tracker (BEP 15)**: 16-byte `connect` packet (`0x41727101980` magic ID) followed by a 98-byte `announce` packet returning compact IPv4 or IPv6 peer lists.
3. **DHT (BEP 5)**: Iterative Kademlia `get_peers` queries over UDP sorted by `xor_distance(node_id, info_hash)`, collecting `values` (peers) and closer `nodes` (26 bytes each).

### The Peer Wire Protocol & Extensions (BEP 3, 9, 10, 11)

1. **Handshake (68 bytes)**:
   `<pstrlen=19><"BitTorrent protocol"><8 reserved bytes><20B info_hash><20B peer_id>`
   Reserved byte 5 bit `0x10` advertises **BEP 10 Extension Protocol** support.
2. **Wire Messages (`<4B len><1B id><payload>`)**:
   - Standard BEP 3: `CHOKE (0)`, `UNCHOKE (1)`, `INTERESTED (2)`, `NOT_INTERESTED (3)`, `HAVE (4)`, `BITFIELD (5)`, `REQUEST (6)`, `PIECE (7)`, `CANCEL (8)`.
   - BEP 10 `EXTENDED (20)`: `<1B ext_id><bencoded payload>`, supporting extended handshake (`ext_id=0`), `ut_pex` (BEP 11 peer exchange), and `ut_metadata` (BEP 9 metadata chunks).

### Pieces, Blocks, and SHA-1 Verification

Each piece is requested in `16 KiB` blocks, reassembled in offset order, verified against `metadata.piece_hashes[piece_index]` via SHA-1, and written directly to disk.

---

## 2. Project Architecture Overview

### Component Relationship Diagram

```text
                       +------------------------+
                       |         cli.py         |
                       |   (argparse + runner)  |
                       +-----------+------------+
                                   |
          +------------------------+------------------------+
          |                        |                        |
          v                        v                        v
+-------------------+    +-------------------+    +-------------------+
| torrent.py &      |    | tracker.py &      |    |      web.py       |
| magnet.py         |    | dht.py            |    | - DashboardServer |
| - load_torrent()  |    | - HTTP/HTTPS/UDP  |    | - /api/status     |
| - parse_magnet()  |    | - BEP 5 DHT       |    | - static/         |
+---------+---------+    +---------+---------+    +---------+---------+
          |                        |                        |
          +------------+-----------+                        |
                       v                                    |
             +-------------------+                          |
             |   downloader.py   |<-------------------------+
             | TorrentDownloader |
             | - rarest/seq/endg |
             | - tit-for-tat     |
             | - reconnect/PEX   |
             +----+---------+----+
                  |         |
   +--------------+         +--------------+
   v                                       v
+-------------------+            +-------------------+
|      peer.py      |            |    storage.py     |
|  PeerConnection   |            |   PieceStorage    |
| - TCP + handshake |            | - disk offset I/O |
| - pipelining + PEX|            | - resume scanning |
+---------+---------+            +-------------------+
          |
          +--------------------+
          v                    v
+-------------------+ +-------------------+
|    protocol.py    | |    bencode.py     |
| - MessageId       | | - bdecode()       |
| - Bitfield        | | - bencode()       |
| - RateLimiter     | | - bdecode_prefix()|
+-------------------+ +-------------------+
```

### End-to-End Execution Flow

1. **CLI / Web Entry (`cli.py`, `web.py`)**: Parses `.torrent` path or `magnet:?` URI, options (`--sequential`, `--max-speed`, `--max-upload-speed`, `--seed`, `--no-dht`, `--web`), and optionally launches `DashboardServer`.
2. **Source & Peer Resolution (`downloader.py:resolve_source_and_peers`)**:
   - For `.torrent` files: loads `TorrentMetadata`, queries trackers (`announce` + `announce-list` over HTTP/HTTPS/UDP), and supplements with BEP 5 DHT if enabled.
   - For magnet links: parses `MagnetLink`, queries trackers/DHT, and downloads + SHA-1-verifies the `info` dictionary via BEP 9 (`fetch_metadata_from_peers`).
3. **Disk Initialization & Resume (`storage.py`)**: `PieceStorage` prepares target files and verifies any already-valid pieces on disk (`scan_existing_pieces()`).
4. **Concurrent Download & Seeding (`downloader.py` + `peer.py`)**:
   - Optional inbound TCP server (`_start_peer_server`) accepts incoming peers, sends `BITFIELD`, and serves `REQUEST` blocks.
   - Outbound workers pull peers from `_peer_queue`, exchange BEP 10/11 PEX peers (`add_peers`), download pieces in 16-block pipelines (throttled if `RateLimiter` is active), verify SHA-1, write to disk, and broadcast `HAVE`.
   - `_rebalance_chokes()` runs tit-for-tat unchoking (top 4 contributors + 1 optimistic peer).
   - If `--seed` is enabled, `_seed_loop()` continues serving peers after completion.

---

## 3. Module-by-Module Breakdown

### `src/torrender/protocol.py`

Wire protocol constants, bitfield math, binary codecs, and token-bucket rate limiting:
- `MessageId(IntEnum)`: `CHOKE=0`, `UNCHOKE=1`, `INTERESTED=2`, `NOT_INTERESTED=3`, `HAVE=4`, `BITFIELD=5`, `REQUEST=6`, `PIECE=7`, `CANCEL=8`, `EXTENDED=20`.
- `HANDSHAKE_RESERVED_BYTES`: Enables BEP 10 (`0x10` at byte 5); checked via `peer_supports_extensions()`.
- `Bitfield`: `replace_from_bytes()`, `has_piece()`, `set_piece()`, `count_available()`, `to_bytes()`.
- Handshake & message codecs: `generate_peer_id()`, `build_handshake()`, `parse_handshake_full()`, `parse_handshake()`, `encode_keep_alive()`, `encode_message()`, `encode_request()`, `encode_have()`, `encode_piece()`, `encode_extended_message()`, `parse_have_payload()`, `parse_piece_payload()`, `parse_request_payload()`, `parse_extended_payload()`.
- Bandwidth limiting: `parse_byte_rate()` (parses `"500K"`, `"2M"`, etc.) and async token-bucket `RateLimiter`.

### `src/torrender/bencode.py`

Strict recursive-descent bencode codec:
- `BencodeError(ValueError)`: Raised on malformed input or invalid types.
- `bdecode()` & `bdecode_prefix()`: `bdecode_prefix()` decodes one leading bencoded object and returns `(value, next_index)` (used by BEP 9 `ut_metadata` messages where raw metadata follows a bencoded dictionary header).
- `bencode()`: Rejects `bool` before `int`, encodes `bytes`/`bytearray`/`str`/`list`/`tuple`/`dict`, and sorts dictionary keys lexicographically.

### `src/torrender/torrent.py`

Unified torrent metadata loader and validator:
- `TorrentFileEntry`, `TorrentMetadata` (`num_pieces`, `trackers`, `piece_size()`, `verify_piece()`).
- `build_metadata_from_info()`: Validates `info` dictionaries and builds `TorrentMetadata` (shared by both `load_torrent()` and BEP 9 magnet metadata exchange).
- `_sanitize_relative_path()`: Guards multi-file torrents against `..` path traversal and absolute paths.

### `src/torrender/tracker.py`

HTTP, HTTPS, and UDP (BEP 15) tracker client:
- `PeerAddress`: Frozen `(ip, port)` dataclass formatting IPv4 and `[IPv6]:port`.
- `build_announce_url()`, `parse_compact_peers_v4()`, `parse_compact_peers_v6()`, `parse_tracker_peers()`.
- `announce_info_hash()` / `announce_to_tracker()`: Dispatches `http://`/`https://` (`_announce_http`) and `udp://` (`_announce_udp`).
- `discover_peers_from_trackers()` / `discover_peers()`: Multi-tier fallback across tracker URLs.

### `src/torrender/dht.py`

BEP 5 Distributed Hash Table (KRPC over UDP):
- `DHTNode`, `xor_distance()`, `parse_compact_nodes()` (26-byte node entries).
- `build_get_peers_query()` & `parse_krpc_response()`.
- `discover_peers_via_dht()` & `discover_peers_via_dht_async()`: Iterative Kademlia `get_peers` lookup starting from standard bootstrap routers (configurable for testing).

### `src/torrender/magnet.py`

Magnet URI parser and BEP 9 metadata exchange:
- `MagnetError`, `MagnetLink`, `is_magnet_uri()`, `parse_magnet_uri()` (supports 40-char hex and 32-char base32 `urn:btih:` hashes, `dn`, and `tr`).
- `fetch_metadata_from_peer()` & `fetch_metadata_from_peers()`: Requests 16 KiB `ut_metadata` chunks over BEP 10, verifies `sha1(raw_info) == info_hash`, and returns a validated `TorrentMetadata`.

### `src/torrender/storage.py`

Direct-to-disk piece storage and resume verification:
- `PieceStorage`: Resolves single-file and multi-file targets, pre-sizes files via `truncate()`, reads/writes global byte ranges (`_read_range`, `_write_range`), provides `read_block()` / `read_block_async()` for uploading, `write_piece_async()` for non-blocking writes, and `scan_existing_pieces()` for hash-verified resume.

### `src/torrender/peer.py`

Async TCP peer wire-protocol session (`PeerConnection`):
- Outbound `connect()` + `handshake()` and inbound `accept_incoming()`, enforcing self-connection protection (`remote_peer_id != self.peer_id`) and BEP 10 extended handshake negotiation.
- Handles `CHOKE`, `UNCHOKE`, `INTERESTED`, `NOT_INTERESTED`, `HAVE`, `BITFIELD`, `REQUEST`, `PIECE`, and `EXTENDED` (`ut_pex`, `ut_metadata`).
- `download_piece()` pipelines up to `MAX_PIPELINED_REQUESTS = 16` requests, enforces optional `RateLimiter`, forwards interleaved `REQUEST` messages to `on_request`, and updates `bytes_downloaded_from_peer`.

### `src/torrender/downloader.py`

Concurrent multi-peer coordinator (`TorrentDownloader`), `resolve_source_and_peers()`, `download_torrent()`, `format_speed()`, and `format_eta()`:
- Dynamic worker pool (`_peer_queue`, `add_peers()`, `_flush_pex_peers()`), spinning up workers as PEX/DHT discover new peers.
- Piece scheduling: rarest-first, `--sequential` streaming mode, and endgame mode (`_in_progress_counts` + `_persisting_pieces`).
- Resilient reconnects (`MAX_RECONNECT_ATTEMPTS = 2`) and tracker re-announce (`MAX_REANNOUNCE_ATTEMPTS = 2`).
- Seeding & tit-for-tat: `_start_peer_server()`, `_handle_inbound_peer()`, `_handle_peer_request()`, `_broadcast_have()`, `_rebalance_chokes()` (top 4 contributors + 1 rotating optimistic slot), and `_seed_loop()`.
- `get_progress_snapshot()` powers both CLI `_log_progress()` and `/api/status` in the web dashboard.

### `src/torrender/web.py` & `src/torrender/static/index.html`

Zero-dependency browser dashboard:
- `DownloadSessionState` & `DashboardServer` (`ThreadingHTTPServer` serving `/` + `/api/status` + `/api/start`).
- Supports `.torrent` paths and `magnet:?` links, `max_speed`, `sequential`, `seed`, and `use_dht` options, and visualizes progress, download/upload speeds, ETA, connected peers, file list, and a `<canvas>` piece-map grid.

### `src/torrender/cli.py`

`argparse` CLI (`torrender` console script):
- Positional `source` (`.torrent` file or `magnet:?` URI, optional when `--web` is given).
- Options: `-o/--output`, `-p/--max-peers`, `--port`, `--sequential`, `--max-speed`, `--max-upload-speed`, `--seed`, `--no-dht`, `--web`, `--web-port`, `-v/--verbose`.

### `src/torrender/__init__.py` & `pyproject.toml`

- `__init__.py` exports all public classes, exceptions, and helpers.
- `pyproject.toml` defines `torrender` v`0.2.0`, `requires-python = ">=3.13"`, zero runtime dependencies, `hatchling` build backend, and the `torrender` console script.

### `tests/` Suite

Pure standard-library `unittest` suite across 10 test modules:
- `tests/test_bencode.py` — bencode encoding/decoding and strict error checks.
- `tests/test_protocol.py` — handshake, bitfield MSB math, and message codecs.
- `tests/test_torrent.py` — `.torrent` parsing, variable last piece size, path-traversal checks, and sample `.torrent` loading.
- `tests/test_tracker.py` — binary `info_hash` URL encoding, IPv4/IPv6 compact peers, and local BEP 15 UDP tracker mock.
- `tests/test_dht.py` — XOR distance, 26-byte compact nodes, KRPC packets, and 2-hop iterative DHT lookup mock.
- `tests/test_magnet.py` — hex/base32 magnet URI parsing and multi-chunk BEP 9 metadata exchange mock.
- `tests/test_pex.py` — BEP 10 reserved bit handshake and BEP 11 `ut_pex` peer discovery mock.
- `tests/test_seeding.py` — `PieceStorage.read_block()`, full seeder-to-leecher TCP transfer, and tit-for-tat unchoke ranking.
- `tests/test_storage.py` — single-file/multi-file disk I/O and resume verification.
- `tests/test_downloader.py` — speed/ETA formatting, end-to-end download, reconnects, endgame sharing, re-announce, sequential selection, and `RateLimiter`.
- `tests/test_web.py` — dashboard HTML serving, `/api/status` snapshots, and `/api/start` validation.

---

## 4. Deep Dives: Key Concepts & Engineering Details

### Why `info_hash` Requires Custom URL Encoding

`info_hash` is a raw 20-byte binary digest (`0x00`–`0xFF`). Passing raw bytes to `urllib.parse.quote(raw_value, safe="")` percent-encodes every non-unreserved byte accurately for HTTP trackers.

### Binary Packing with `struct` and Big-Endian Byte Order

Network protocols use big-endian (`>` in `struct`):
- `>QII` (16B): BEP 15 UDP connect packet.
- `>IB` (5B): Peer wire message header.
- `>IBIII` (17B): `REQUEST` message (`piece_index`, `begin`, `length`).

### Bitfield Math (MSB-First Bit Indexing)

Piece `0` maps to bit `7` of byte `0` (`byte_index = idx // 8`, `bit_offset = 7 - (idx % 8)`). Centralizing this in `Bitfield` guarantees `BITFIELD`, `HAVE`, and `build_local_bitfield()` stay consistent.

### Direct-to-Disk Multi-File Mapping & Resume

Multi-file torrents form one contiguous byte stream using cumulative file offsets. `PieceStorage._read_range()` and `_write_range()` split reads/writes across file boundaries automatically, and `scan_existing_pieces()` re-verifies existing files on startup via SHA-1.

### Pipelining, Rarest-First, Sequential & Endgame Mode

- **Pipelining**: Up to `16` block requests stay in flight per peer via a `deque`.
- **Rarest-first vs. Sequential**: Default mode prioritizes pieces held by the fewest peers; `--sequential` picks the lowest-index missing piece for streaming playback.
- **Endgame mode**: Once every missing piece is in flight, idle workers request duplicates of remaining in-progress pieces, and `_persisting_pieces` guarantees only the first verified result writes to disk.

### Tit-for-Tat Choking & Token-Bucket Bandwidth Throttling

- **Tit-for-tat**: `_rebalance_chokes()` unchokes the top 4 interested peers ranked by bytes received from them plus 1 rotating optimistic unchoke slot.
- **Throttling**: `RateLimiter` implements an async token bucket (`acquire(num_bytes)`) pacing download/upload throughput without blocking other asyncio tasks.

### Self-Connection Protection & Peer Reconnection

`PeerConnection` rejects handshakes whose `remote_peer_id` equals our `peer_id` (preventing self-connections or loopback echoes), and `TorrentDownloader` re-queues dropped working peers up to `MAX_RECONNECT_ATTEMPTS = 2` with backoff.

---

## 5. Glossary of Terms

- **BEP**: BitTorrent Enhancement Proposal.
- **Bencode**: BitTorrent's compact binary-safe serialization format.
- **Bitfield**: Bit array indicating available pieces.
- **Choked**: State where a peer declines `REQUEST` messages until sending `UNCHOKE`.
- **Compact Peer / Node Format**: 6B IPv4 peer, 18B IPv6 peer, 26B DHT node.
- **DHT**: Decentralized UDP Kademlia routing table (`get_peers`).
- **Endgame Mode**: Duplicate-request final phase preventing slow-peer stalls.
- **Magnet URI**: `magnet:?xt=urn:btih:...` link referencing a torrent by `info_hash`.
- **PEX**: Peer Exchange (`ut_pex`) sharing peer addresses between connected peers.
- **Tit-for-Tat**: Choking strategy rewarding peers that contribute bandwidth.
