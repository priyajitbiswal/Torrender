# Torrender: Complete Codebase & BitTorrent Protocol Documentation

This document provides an architectural and module-by-module guide to **Torrender**, an educational, zero-dependency BitTorrent client written in Python 3.13+ using only the Python standard library (`asyncio`, `socket`, `struct`, `urllib`, `hashlib`, `http.server`, `argparse`, `logging`, `pathlib`, `dataclasses`, and `enum`).

---

## Table of Contents

1. [BitTorrent Protocol Fundamentals](#1-bittorrent-protocol-fundamentals)
   - [Core Terminology](#core-terminology)
   - [The Anatomy of a `.torrent` File](#the-anatomy-of-a-torrent-file)
   - [The Bencode Format](#the-bencode-format)
   - [HTTP/HTTPS & UDP (BEP 15) Tracker Protocols](#httphttps--udp-bep-15-tracker-protocols)
   - [The Peer Wire Protocol](#the-peer-wire-protocol)
   - [Pieces, Blocks, and SHA-1 Verification](#pieces-blocks-and-sha-1-verification)
2. [Project Architecture Overview](#2-project-architecture-overview)
   - [Component Relationship Diagram](#component-relationship-diagram)
   - [End-to-End Execution Flow](#end-to-end-execution-flow)
3. [Module-by-Module Breakdown](#3-module-by-module-breakdown)
   - [`src/torrender/protocol.py`](#srctorrenderprotocolpy)
   - [`src/torrender/bencode.py`](#srctorrenderbencodepy)
   - [`src/torrender/torrent.py`](#srctorrendertorrentpy)
   - [`src/torrender/tracker.py`](#srctorrendertrackerpy)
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
   - [Pipelined Requests, Rarest-First & Endgame Mode](#pipelined-requests-rarest-first--endgame-mode)
   - [Self-Connection Protection & Peer Reconnection](#self-connection-protection--peer-reconnection)
5. [Glossary of Terms](#5-glossary-of-terms)

---

## 1. BitTorrent Protocol Fundamentals

Torrender implements the core BitTorrent specifications: **BEP 3** (core protocol, bencode, HTTP tracker, peer wire), **BEP 7** (IPv6 compact `peers6`), **BEP 12** (`announce-list` multi-tracker metadata), **BEP 15** (UDP trackers), and **BEP 23** (compact IPv4 peer lists).

### Core Terminology

- **Swarm**: All peers currently sharing a given torrent.
- **Tracker**: A central HTTP, HTTPS, or UDP matchmaker that returns lists of peer `(ip, port)` endpoints. Trackers never transfer file data.
- **Peer**: Any BitTorrent client participating in a swarm.
- **Seeder / Leecher**: A seeder holds 100% of the torrent and only uploads; a leecher is still downloading missing pieces.
- **Info Hash**: The 20-byte SHA-1 digest of the bencoded `info` dictionary inside a `.torrent` file. Every tracker and peer uses this 20-byte ID to identify the torrent.
- **Piece**: A fixed-size chunk of the torrent's byte stream (commonly 256 KiB to 2 MiB; the final piece may be smaller). Each piece has a 20-byte SHA-1 hash in `info[b"pieces"]`.
- **Block**: The unit transferred over TCP (`16,384` bytes = 16 KiB). A 256 KiB piece consists of 16 blocks.

### The Anatomy of a `.torrent` File

A `.torrent` file is a bencoded dictionary:

```text
{
  b"announce": b"https://torrent.ubuntu.com/announce",
  b"announce-list": [
    [b"https://torrent.ubuntu.com/announce"],
    [b"https://ipv6.torrent.ubuntu.com/announce"]
  ],
  b"info": {
    b"name": b"ubuntu-25.10-live-server-amd64.iso",
    b"piece length": 262144,
    b"pieces": b"<concatenated 20-byte SHA-1 hashes>",
    # Single-file torrent:
    b"length": 2283520000
    # OR multi-file torrent:
    # b"files": [{b"length": 1234, b"path": [b"subdir", b"file.txt"]}, ...]
  }
}
```

### The Bencode Format

Bencode supports four value types:

| Type | Syntax | Example | Decoded Python Value |
|---|---|---|---|
| **Integer** | `i<num>e` | `i42e`, `i-7e` | `42`, `-7` |
| **Byte String** | `<len>:<bytes>` | `4:spam` | `b"spam"` |
| **List** | `l<items>e` | `l4:spami42ee` | `[b"spam", 42]` |
| **Dictionary** | `d<key><val>...e` | `d3:cow3:mooe` | `{b"cow": b"moo"}` |

Strict spec rules enforced by Torrender:
- Integers cannot be `-0` or have leading zeros (`i03e`).
- Dictionary keys must be byte strings and must be sorted lexicographically when encoding so `sha1(bencode(info))` produces the canonical `info_hash`.
- Python `bool` (`True`/`False`) is explicitly rejected even though `bool` subclasses `int` in Python.

### HTTP/HTTPS & UDP (BEP 15) Tracker Protocols

1. **HTTP/HTTPS Tracker**:
   - Sends an HTTP `GET` request with `info_hash`, `peer_id`, `port`, `uploaded=0`, `downloaded=0`, `left`, `compact=1`, `event=started`, and `numwant`.
   - Receives a bencoded dictionary containing `peers` (either compact 6-byte IPv4+port chunks or a list of dicts) and optionally `peers6` (compact 18-byte IPv6+port chunks).
2. **UDP Tracker (BEP 15)**:
   - Step 1 (**Connect**): Sends a 16-byte packet (`0x41727101980` magic ID + action `0` + random 32-bit `transaction_id`) and receives a 16-byte reply with a `connection_id`.
   - Step 2 (**Announce**): Sends a 98-byte packet containing `connection_id`, action `1`, `transaction_id`, `info_hash`, `peer_id`, transfer counters, event `2` (`started`), key, `numwant`, and `port`, and parses compact IPv4 (6-byte) or IPv6 (18-byte) peers starting at byte offset 20.

### The Peer Wire Protocol

1. **Handshake (68 bytes)**:
   `<pstrlen=19><"BitTorrent protocol"><8 zero bytes><20-byte info_hash><20-byte peer_id>`
   Both sides exchange this 68-byte header immediately after TCP connect and verify that `info_hash` matches (and `remote_peer_id != our_peer_id`).
2. **Length-Prefixed Messages**:
   `<4-byte big-endian length><1-byte MessageId><optional payload>` (length `0` = keep-alive).
   - `CHOKE (0)` / `UNCHOKE (1)`: Whether the peer is willing to serve block requests.
   - `INTERESTED (2)` / `NOT_INTERESTED (3)`: Whether we want pieces from the peer.
   - `HAVE (4)`: 4-byte piece index announcing a single newly available piece.
   - `BITFIELD (5)`: Bit array advertising all pieces the peer initially holds.
   - `REQUEST (6)`: `<piece_index (4B)><begin_offset (4B)><block_length (4B)>`.
   - `PIECE (7)`: `<piece_index (4B)><begin_offset (4B)><block bytes>`.
   - `CANCEL (8)`: Defined in `MessageId` for protocol completeness.

### Pieces, Blocks, and SHA-1 Verification

Each piece is requested in `16 KiB` (`16384`-byte) blocks, reassembled in offset order, and hashed with `hashlib.sha1`. Only pieces whose digest matches `metadata.piece_hashes[piece_index]` are written to disk.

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
|    torrent.py     |    |    tracker.py     |    |      web.py       |
| - load_torrent()  |    | - discover_peers()|    | - DashboardServer |
| - TorrentMetadata |    | - HTTP/HTTPS/UDP  |    | - /api/status     |
+---------+---------+    +---------+---------+    | - static/         |
          |                        |              +---------+---------+
          |                        v                        |
          |              +-------------------+              |
          +------------->|   downloader.py   |<-------------+
                         | TorrentDownloader |
                         | - rarest-first    |
                         | - endgame mode    |
                         | - reconnects      |
                         +----+---------+----+
                              |         |
               +--------------+         +--------------+
               v                                       v
     +-------------------+                   +-------------------+
     |      peer.py      |                   |    storage.py     |
     |  PeerConnection   |                   |   PieceStorage    |
     | - TCP + handshake |                   | - disk offset I/O |
     | - pipelined reqs  |                   | - resume scanning |
     +---------+---------+                   +-------------------+
               |
               +--------------------+
               v                    v
     +-------------------+ +-------------------+
     |    protocol.py    | |    bencode.py     |
     | - MessageId       | | - bdecode()       |
     | - Bitfield        | | - bencode()       |
     | - binary codecs   | +-------------------+
     +-------------------+
```

### End-to-End Execution Flow

1. **CLI / Web Entry (`cli.py`, `web.py`)**: Parses arguments (`torrent_file`, `-o/--output`, `-p/--max-peers`, `--port`, `--web`, `--web-port`, `-v/--verbose`). Optionally launches `DashboardServer` on `http://127.0.0.1:8080`.
2. **Metadata Parsing (`torrent.py`)**: `load_torrent()` bdecodes the `.torrent` file, computes `info_hash`, extracts `trackers` (`announce` + `announce-list`), and builds a unified `files` table for both single-file and multi-file torrents.
3. **Peer Discovery (`tracker.py`)**: `discover_peers()` queries HTTP, HTTPS, or UDP trackers in tier order and parses `peers` and `peers6` into deduplicated `PeerAddress` objects.
4. **Resume Scan (`storage.py`)**: `PieceStorage` prepares target files on disk and runs `scan_existing_pieces()`, checking SHA-1 hashes of any pre-existing data so interrupted downloads resume automatically.
5. **Concurrent Download (`downloader.py` + `peer.py`)**:
   - Up to `max_peers` async workers pull peer addresses from `_peer_queue`.
   - Each `PeerConnection` connects, handshakes (rejecting matching `peer_id` echoes), reads initial `BITFIELD`/`UNCHOKE` messages, and requests pieces in 16-block pipelines.
   - `_claim_next_piece()` selects the rarest available piece, switching to **endgame mode** once all remaining pieces are in flight.
   - Verified pieces are written straight to disk via `PieceStorage.write_piece_async()`.
   - Dropped working peers are re-queued with backoff; if the peer pool runs dry, `_try_reannounce()` queries trackers for fresh peers.

---

## 3. Module-by-Module Breakdown

### `src/torrender/protocol.py`

Centralizes wire protocol constants, bitfield tracking, and binary packing/unpacking:

- **`BLOCK_SIZE = 16 * 1024`**: Standard 16 KiB block request size.
- **`PROTOCOL_NAME = b"BitTorrent protocol"`**, **`HANDSHAKE_LENGTH = 68`**, **`PEER_ID_PREFIX = b"-PY0001-"`**.
- **`MessageId(IntEnum)`**: Enum mapping message names (`CHOKE=0`, `UNCHOKE=1`, `INTERESTED=2`, `NOT_INTERESTED=3`, `HAVE=4`, `BITFIELD=5`, `REQUEST=6`, `PIECE=7`, `CANCEL=8`) to their 1-byte wire IDs.
- **`PeerMessage`**: Frozen dataclass holding `(message_id: MessageId | None, payload: bytes)`. `message_id=None` represents keep-alive frames.
- **`Bitfield`**: Encapsulates MSB-first bit array operations (`replace_from_bytes()`, `has_piece()`, `set_piece()`, `count_available()`) with bounds checking.
- **Codec functions**:
  - `generate_peer_id()` — builds a 20-byte ID (`PEER_ID_PREFIX` + `os.urandom`).
  - `build_handshake()` / `parse_handshake()` — packs and validates the 68-byte handshake and returns the remote `peer_id`.
  - `encode_keep_alive()`, `encode_message()`, `encode_request()` — packs big-endian `struct` frames.
  - `parse_have_payload()`, `parse_piece_payload()` — extracts piece indices, offsets, and block bytes safely.

---

### `src/torrender/bencode.py`

Strict, recursive-descent bencode codec:

- **`BencodeError(ValueError)`**: Raised on any invalid or truncated bencode input or unsupported Python type.
- **`bdecode(data: bytes) -> BencodeValue`**:
  - Validates `bytes` input and non-emptiness, dispatches via `_parse_any()` (`_parse_int`, `_parse_bytes`, `_parse_list`, `_parse_dict`), and rejects trailing unparsed bytes.
  - Enforces BEP 3 integer/string rules (rejects `-0`, leading zeros like `i03e`, negative/truncated lengths, non-byte dictionary keys, and unterminated containers).
- **`bencode(value: object) -> bytes`**:
  - Rejects `bool` before `int` (`isinstance(True, int)` is `True` in Python).
  - Encodes `int`, `bytes`/`bytearray`, `str` (UTF-8), `list`/`tuple`, and `dict` (normalizing keys to `bytes`, rejecting duplicate encoded keys, and sorting keys lexicographically).

---

### `src/torrender/torrent.py`

Single source of truth for `.torrent` parsing and piece verification:

- **`TorrentError(ValueError)`**: Raised when a `.torrent` file is unreadable, malformed, or unsafe.
- **`TorrentFileEntry`**: Frozen dataclass `(relative_path: Path, length: int, offset: int)` describing each file's slice inside the contiguous torrent byte stream.
- **`TorrentMetadata`**:
  - Stores `name`, `info_hash`, `piece_length`, `piece_hashes` (tuple of 20-byte SHA-1 digests), `total_length`, `announce`, `announce_list`, `files`, and `is_multi_file`.
  - `num_pieces` property: `len(self.piece_hashes)`.
  - `trackers` property: Deduplicated tuple combining `announce` and flattened `announce-list` tiers.
  - `piece_size(piece_index)` returns `piece_length`, or the smaller remainder for the final piece.
  - `verify_piece(piece_index, data)` compares `hashlib.sha1(data).digest()` against `piece_hashes[piece_index]`.
- **`load_torrent(path)`**:
  - Reads and bdecodes the file, computes `info_hash = sha1(bencode(raw_info))`, extracts single-file (`length`) or multi-file (`files`) layouts, and sanitizes every multi-file path segment via `_sanitize_relative_path()` to block `..` path traversal or absolute paths.

---

### `src/torrender/tracker.py`

HTTP, HTTPS, and UDP (BEP 15) tracker client:

- **`TrackerError(RuntimeError)`**: Raised when tracker communication or parsing fails.
- **`PeerAddress`**: Frozen dataclass `(ip: str, port: int)` whose `__str__()` formats IPv6 addresses as `[ip]:port` and IPv4 as `ip:port`.
- **`build_announce_url()`**: Appends query parameters with `urllib.parse.quote(..., safe="")` so raw binary `info_hash` and `peer_id` bytes are safely percent-encoded.
- **`parse_compact_peers_v4()` / `parse_compact_peers_v6()` / `parse_tracker_peers()`**:
  - Decodes 6-byte compact IPv4 entries (`peers`), 18-byte compact IPv6 entries (`peers6`), and dictionary-list peer entries, deduplicating results while preserving order.
- **`announce_to_tracker()`**:
  - Dispatches `http://` and `https://` URLs to `_announce_http()` (using `urllib.request`).
  - Dispatches `udp://` URLs to `_announce_udp()` (BEP 15 16-byte connect + 98-byte announce handshake over `socket.SOCK_DGRAM` for IPv4 or IPv6).
- **`discover_peers()`**: Iterates through `metadata.trackers`, falling back across tiers on failure, and returns unique `PeerAddress` endpoints.
- **`get_peers_from_tracker()`**: Convenience wrapper accepting a `.torrent` path and returning `(ip, port)` tuples.

---

### `src/torrender/storage.py`

Direct-to-disk piece storage and resume engine:

- **`PieceStorage(metadata, destination)`**:
  - `_resolve_and_prepare_targets()`: Resolves single-file targets (placing inside `destination` if it is an existing directory) or multi-file targets under `destination/`, creates parent directories, pre-sizes files with `truncate(entry.length)`, and records whether any target files already existed (`_had_existing_files`).
  - `_read_range()` / `_write_range()`: Maps any global `[offset, offset + length)` byte range across whichever `TorrentFileEntry` segments overlap it — handling both single-file and multi-file torrents (including pieces spanning file boundaries) with one shared code path.
  - `read_piece()` / `write_piece()` / `write_piece_async()`: `write_piece_async()` uses an `asyncio.Lock` and `asyncio.to_thread()` so concurrent workers never block the event loop or corrupt file seeks.
  - `scan_existing_pieces()`: If files already existed on disk, reads and SHA-1-verifies every piece so interrupted downloads resume automatically.

---

### `src/torrender/peer.py`

Asynchronous TCP wire-protocol client for a single peer:

- **`MAX_PIPELINED_REQUESTS = 16`**, **`MAX_MESSAGE_LENGTH = 4 * 1024 * 1024`** (4 MiB safety cap).
- **`PeerConnection`**:
  - `connect()`: Opens TCP connection via `asyncio.open_connection` (supports both IPv4 and IPv6) with `timeout`.
  - `handshake()`: Sends the 68-byte handshake, validates the response with `parse_handshake()`, and **rejects self-connections** (`remote_peer_id == self.peer_id`).
  - `receive_message()`: Reads 4-byte length prefix and body, returning keep-alives or unknown extension IDs as `PeerMessage(message_id=None)`, keeping `connected=True` on `TimeoutError` and setting `connected=False` on `IncompleteReadError`/`OSError`/`ValueError`.
  - `apply_state_message()`: Updates `peer_choking` (`CHOKE`/`UNCHOKE`), loads `BITFIELD`, and updates individual bits on `HAVE`.
  - `read_initial_messages()` & `wait_until_unchoked()`: Reads post-handshake metadata and sends `INTERESTED` while waiting up to 5s for `UNCHOKE`.
  - `download_piece()`: Pipelines up to 16 `REQUEST` messages at once (`deque` of `(begin, length)` blocks), handles interleaved `BITFIELD`/`HAVE` updates, aborts immediately if `CHOKE` arrives, and returns the assembled piece bytes.

---

### `src/torrender/downloader.py`

Multi-peer coordinator and scheduler:

- **`format_speed()`** & **`format_eta()`**: Pure helpers formatting transfer rates (`B/s`, `KiB/s`, `MiB/s`) and remaining time (`1h 05m`, `2m 10s`, `45s`, `--`).
- **`TorrentDownloader`**:
  - Initializes `PieceStorage`, scans existing verified pieces on disk (`completed_pieces`), initializes `completed_bytes` and `session_downloaded_bytes`, and loads `_peer_queue`.
  - `_claim_next_piece(peer, excluded_endgame)`:
    1. **Rarest-first**: Among missing pieces with `_in_progress_counts == 0` that `peer` has, selects the one held by the fewest `active_peers`.
    2. **Endgame mode**: If all missing pieces are already in progress (`_is_endgame_locked()`), selects an in-progress piece with the fewest assigned workers that this peer has not already tried.
  - `_save_verified_piece()`: Guards against duplicate disk writes using `_persisting_pieces` + `completed_pieces`, writes via `storage.write_piece_async()`, and increments `completed_bytes` and `session_downloaded_bytes`.
  - `_worker_loop()` & `_run_peer_session()`: Pulls peers from `_peer_queue`, reconnects previously working peers up to `MAX_RECONNECT_ATTEMPTS = 2` with linear/exponential backoff (`reconnect_delay * (attempts + 1)`), and retires dead IPs immediately.
  - `_try_reannounce()`: Re-announces to trackers (up to `MAX_REANNOUNCE_ATTEMPTS = 2`) if `_peer_queue` runs empty before completion.
  - `get_progress_snapshot()` & `_log_progress()`: Computes live progress, speed, ETA, active peers, and `piece_states` (`0`=missing, `1`=in progress, `2`=completed) in one shared method consumed by both CLI logging and the web dashboard.
- **`download_torrent()`** & **`download_from_peers_async()`**: Clean async helper entry points.

---

### `src/torrender/web.py` & `src/torrender/static/index.html`

Zero-dependency browser dashboard:

- **`DownloadSessionState`**: Thread-safe shared state storing `status` (`idle`, `discovering`, `downloading`, `completed`, `failed`), `error`, `metadata`, and `downloader`. Provides `start_background_download()` to launch a download from the UI and `to_dict()` to build the JSON status payload.
- **`DashboardServer`**: Wraps `http.server.ThreadingHTTPServer` with context-manager support (`with DashboardServer(state, port=8080):`):
  - `GET /` — serves bundled `static/index.html` via `importlib.resources`.
  - `GET /api/status` — returns JSON stats, active peer table, file list, available `.torrent` files in `./torrents`, and `piece_states`.
  - `POST /api/start` — validates JSON `{torrent_file, output, max_peers}` and starts a background download.
- **`static/index.html`**: Responsive dark-theme dashboard polling `/api/status` every 1s, rendering a `<canvas>` piece-map grid, progress bar, speed/ETA cards, escaped peer/file tables, and a start-download form.

---

### `src/torrender/cli.py`

`argparse` CLI entry point (`torrender` console script):

- Positional `torrent_file` (optional when `--web` is passed).
- Flags: `-o/--output`, `-p/--max-peers` (default `50`), `--port` (default `6881`), `--web`, `--web-port` (default `8080`), `-v/--verbose`.
- Configures console `logging` (`INFO` or `DEBUG`), optionally starts `DashboardServer`, runs `asyncio.run(...)`, and handles `KeyboardInterrupt` cleanly (exit code `130`).

---

### `src/torrender/__init__.py` & `pyproject.toml`

- **`__init__.py`**: Exports the public classes, exceptions, and functions (`bdecode`, `bencode`, `load_torrent`, `discover_peers`, `TorrentDownloader`, `download_torrent`, `PeerConnection`, `PieceStorage`, `DashboardServer`, `DownloadSessionState`, etc.).
- **`pyproject.toml`**: Package `torrender` v`0.2.0`, `requires-python = ">=3.13"`, zero `dependencies`, `hatchling` build backend, and `[project.scripts]` entry point `torrender = "torrender.cli:main"`.

---

### `tests/` Suite

Pure standard-library `unittest` suite covering every module:

- `tests/test_bencode.py` — round-trips, sorted dictionary keys, `bool` rejection, malformed input checks.
- `tests/test_protocol.py` — handshake build/parse, `Bitfield` MSB indexing, keep-alive/request/have/piece codecs.
- `tests/test_torrent.py` — single-file parsing, variable last piece size, path-traversal rejection, and loading real `.torrent` files in `torrents/`.
- `tests/test_tracker.py` — `info_hash` URL encoding, compact IPv4/IPv6 decoding, deduplication, and local BEP 15 UDP tracker server test.
- `tests/test_storage.py` — single-file random-offset writes, resume scanning, and multi-file piece writes spanning file boundaries.
- `tests/test_downloader.py` — `format_speed`/`format_eta`, end-to-end mock TCP peer download, reconnection after mid-stream disconnect, endgame piece sharing, and tracker re-announce recovery.
- `tests/test_web.py` — `GET /`, `GET /api/status` (idle and active downloader snapshots), and `POST /api/start` validation.

---

## 4. Deep Dives: Key Concepts & Engineering Details

### Why `info_hash` Requires Custom URL Encoding

`info_hash` is a raw 20-byte SHA-1 digest containing arbitrary bytes (`0x00`–`0xFF`). Standard `urllib.parse.urlencode` expects text or UTF-8 strings. Passing raw `bytes` to `urllib.parse.quote(raw_value, safe="")` percent-encodes every non-unreserved byte (e.g. `%00%FF%20`) exactly as trackers expect.

### Binary Packing with `struct` and Big-Endian Byte Order

Network protocols use big-endian (**network byte order**, `>` in `struct` format strings):
- `>QII` (16 bytes): BEP 15 UDP connect request (`protocol_id`, `action`, `transaction_id`).
- `>IB` (5 bytes): Header of a BitTorrent wire message (`length`, `msg_id`).
- `>IBIII` (17 bytes): `REQUEST` wire message (`13`, `6`, `piece_index`, `begin`, `length`).

### Bitfield Math (MSB-First Bit Indexing)

BitTorrent numbers pieces starting from the **most significant bit** (bit `7`) of byte `0`:
- `byte_index = piece_index // 8`
- `bit_offset = 7 - (piece_index % 8)`
- Check: `(data[byte_index] >> bit_offset) & 1`
- Set: `data[byte_index] |= 1 << bit_offset`

Centralizing this in `Bitfield` (`protocol.py`) ensures `BITFIELD` and incremental `HAVE` updates always agree.

### Direct-to-Disk Multi-File Mapping & Resume

A multi-file torrent is treated logically as one contiguous byte stream by assigning each `TorrentFileEntry` a cumulative `offset`. `PieceStorage._write_range(global_offset, data)` loops over entries whose `[entry.offset, entry.offset + entry.length)` overlaps `[global_offset, global_offset + len(data))`, seeking and writing each exact slice. Thus a piece that crosses a file boundary is split cleanly across both files, and `scan_existing_pieces()` can re-verify any partially downloaded files on startup with zero sidecar state files.

### Pipelined Requests, Rarest-First & Endgame Mode

- **Pipelining**: `PeerConnection.download_piece()` keeps up to `16` block requests in flight simultaneously via a `deque`, avoiding TCP round-trip stalls on large (e.g. 2 MiB) pieces.
- **Rarest-first**: `_claim_next_piece()` counts how many `active_peers` hold each missing piece and chooses the rarest available piece, improving swarm piece diversity.
- **Endgame mode**: Once every remaining piece is already claimed, idle peers can request duplicate copies of remaining in-flight pieces so one slow peer cannot delay completion at 99%.

### Self-Connection Protection & Peer Reconnection

`PeerConnection.handshake()` explicitly checks `remote_peer_id == self.peer_id` and drops matching connections (preventing self-connections or loopback echo sockets from hanging a worker). For genuine peers whose handshake succeeded and later drop (`ConnectionError`/`OSError`), `TorrentDownloader` re-queues them up to `MAX_RECONNECT_ATTEMPTS = 2` with backoff before retiring them.

---

## 5. Glossary of Terms

- **BEP**: BitTorrent Enhancement Proposal (specification document).
- **Bencode**: BitTorrent's compact binary-safe serialization format.
- **Bitfield**: Bit array indicating which pieces a peer currently has.
- **Choked**: State where a peer refuses to fulfill block requests until it sends `UNCHOKE`.
- **Compact Peer Format**: 6 bytes per IPv4 peer (`4B IP + 2B port`) or 18 bytes per IPv6 peer (`16B IP + 2B port`).
- **Endgame Mode**: Final download phase where remaining in-progress pieces are requested from multiple peers concurrently.
- **Info Hash**: 20-byte SHA-1 hash of the bencoded `info` dictionary.
- **Peer ID**: 20-byte client identifier (`-PY0001-` + 12 random bytes).
- **Pipelining**: Keeping multiple `REQUEST` messages in flight on a TCP socket to saturate bandwidth.
- **Rarest-First**: Piece selection strategy prioritizing pieces owned by the fewest connected peers.
