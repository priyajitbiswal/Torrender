# Torrender: Complete Codebase & BitTorrent Protocol Documentation

This document provides a line-by-line and architectural explanation of the **Torrender** BitTorrent client. Torrender is an educational, dependency-free BitTorrent client written in Python (using only Python's standard library: `asyncio`, `socket`, `struct`, `urllib`, `hashlib`, and `os`).

---

## Table of Contents

1. [BitTorrent Protocol Fundamentals](#1-bittorrent-protocol-fundamentals)
   - [Core Terminology](#core-terminology)
   - [The Anatomy of a .torrent File](#the-anatomy-of-a-torrent-file)
   - [The Bencode Format](#the-bencode-format)
   - [The Tracker HTTP Protocol](#the-tracker-http-protocol)
   - [The Peer Wire Protocol](#the-peer-wire-protocol)
   - [Pieces, Blocks, and Hash Verification](#pieces-blocks-and-hash-verification)
2. [Project Architecture Overview](#2-project-architecture-overview)
   - [Component Relationship Diagram](#component-relationship-diagram)
   - [Execution Flow](#execution-flow)
3. [File-by-File & Line-by-Line Breakdown](#3-file-by-file--line-by-line-breakdown)
   - [src/torrender/protocol.py](#srctorrenderprotocolpy)
   - [src/torrender/bencode.py](#srctorrenderbencodepy)
   - [src/torrender/tracker.py](#srctorrendertrackerpy)
   - [src/torrender/peer.py](#srctorrenderpeerpy)
   - [src/torrender/downloader.py](#srctorrenderdownloaderpy)
   - [src/torrender/cli.py](#srctorrenderclipy)
   - [src/torrender/__init__.py](#srctorrender__init__py)
   - [pyproject.toml](#pyprojecttoml)
4. [Deep Dives: Key Concepts & Gotchas](#4-deep-dives-key-concepts--gotchas)
   - [Why Custom URL Encoding is Required for info_hash](#why-custom-url-encoding-is-required-for-info_hash)
   - [Binary Packing with struct (`>IBIII`, `>I`, etc.)](#binary-packing-with-struct-ibiii-i-etc)
   - [Bitfield Manipulation (Byte and Bit Math)](#bitfield-manipulation-byte-and-bit-math)
   - [Concurrency Management with asyncio.Lock](#concurrency-management-with-asynciolock)
   - [Handling the Variable Last Piece Length](#handling-the-variable-last-piece-length)
5. [Glossary of Terms](#5-glossary-of-terms)

---

# 1. BitTorrent Protocol Fundamentals

To understand the codebase, you first need to understand how the BitTorrent protocol (specified primarily in **BEP 0003** and **BEP 0023**) operates.

### Core Terminology

- **Swarm**: The collective group of all peers connected together sharing a specific torrent file.
- **Tracker**: A central HTTP or UDP server that keeps track of which peers are currently in the swarm and hands out peer IP/port lists to newcomers. The tracker *never* transfers actual file contents; it only acts as a matchmaker.
- **Peer**: An active client participating in the swarm.
- **Seeder**: A peer that has 100% of the torrent data and is only uploading (seeding).
- **Leecher**: A peer that is currently downloading missing pieces from other peers while uploading what it already has.
- **Info Hash**: A 20-byte SHA-1 hash of the bencoded `info` dictionary inside the `.torrent` file. It uniquely identifies the torrent across the entire global BitTorrent network.
- **Piece**: The large chunks into which the file is partitioned (usually 256 KB, 512 KB, 1 MB, 2 MB, etc.).
- **Block (or Sub-piece)**: The standard unit of network transfer over TCP sockets. While pieces are typically 1–2 MB, peers request data in **16 KB (16,384 bytes)** blocks.

---

### The Anatomy of a .torrent File

A `.torrent` file is a bencoded dictionary containing metadata about the files and the tracker:

```
{
  "announce": "https://torrent.ubuntu.com/announce",   <-- Tracker URL
  "info": {                                           <-- File metadata dict
    "piece length": 262144,                           <-- 256 KB per piece
    "pieces": "<concatenated 20-byte SHA-1 hashes>",   <-- (num_pieces * 20) bytes
    "name": "ubuntu-25.10-live-server-amd64.iso",      <-- Suggested file name
    "length": 2147483648                              <-- Total file size in bytes (single-file)
    # OR for multi-file:
    # "files": [{"length": 1234, "path": ["dir", "file.txt"]}]
  }
}
```

---

### The Bencode Format

Bencode is the serialization format invented for BitTorrent. It supports 4 types:

| Data Type | Bencode Syntax | Example | Decoded Python Value |
|---|---|---|---|
| **Integer** | `i<number>e` | `i42e`, `i-10e` | `42`, `-10` |
| **Byte String** | `<length>:<raw bytes>` | `4:spam` | `b"spam"` |
| **List** | `l<item1><item2>...e` | `l4:spami42ee` | `[b"spam", 42]` |
| **Dictionary** | `d<key1><val1>...e` | `d3:cow3:moo4:spami42ee` | `{b"cow": b"moo", b"spam": 42}` |

*Rules*: Keys in a dictionary **must be byte strings** and **must appear in lexicographical byte-sorted order**.

---

### The Tracker HTTP Protocol

To find peers, the client sends an HTTP `GET` request to the `announce` URL with query parameters:

- `info_hash`: The 20-byte raw SHA-1 hash of the bencoded `info` dictionary (URL-encoded).
- `peer_id`: A 20-byte unique string chosen by our client.
- `port`: The port our client is listening on (e.g. `6881`).
- `uploaded`: Total bytes uploaded so far (`0`).
- `downloaded`: Total bytes downloaded so far (`0`).
- `left`: Total bytes remaining to download.
- `compact`: `1` (requests compact peer format: 6 bytes per peer — 4 bytes IP, 2 bytes port).
- `event`: `started` (or `completed`, `stopped`).
- `numwant`: How many peer addresses we want returned (e.g. `50`).

The tracker responds with a bencoded dictionary:
```
{
  "interval": 1800,
  "peers": b"\x7f\x00\x00\x01\x1a\xe1..."   # 6 bytes per peer in compact mode
}
```

---

### The Peer Wire Protocol

Once IP addresses are obtained, the client opens TCP connections directly to peers.

#### 1. Handshake (Fixed 68 Bytes)
Sent immediately upon connection:
```
\x13BitTorrent protocol\x00\x00\x00\x00\x00\x00\x00\x00<20-byte info_hash><20-byte peer_id>
```
- `\x13` (1 byte = 19): Length of string `"BitTorrent protocol"`.
- `BitTorrent protocol` (19 bytes): Protocol identifier.
- 8 reserved zero bytes (`\x00 * 8`): Extensions flags.
- `info_hash` (20 bytes): Identifies which torrent we are requesting.
- `peer_id` (20 bytes): Our client's identifier.

The peer must reply with the exact same handshake structure and matching `info_hash`.

#### 2. Peer Messages
All messages following the handshake have the format:
```
<4-byte big-endian Length><1-byte Message ID><Optional Payload>
```
- **Keep-Alive**: Length = `0` (no ID, no payload).
- **Choke (ID=0)**: Length = `1`. Peer will not respond to our requests.
- **Unchoke (ID=1)**: Length = `1`. Peer is ready to serve our block requests.
- **Interested (ID=2)**: Length = `1`. We tell the peer we want pieces from it.
- **Not Interested (ID=3)**: Length = `1`. We tell the peer we don't need its pieces.
- **Have (ID=4)**: Length = `5`. Payload = `<4-byte piece_index>`. Informs us the peer just completed a piece.
- **Bitfield (ID=5)**: Length = `1 + len(bitfield)`. Payload is a bit array where each bit index `i` is `1` if the peer has piece `i`, `0` otherwise.
- **Request (ID=6)**: Length = `13`. Payload = `<4-byte piece_index><4-byte begin_offset><4-byte length>`.
- **Piece (ID=7)**: Length = `9 + len(block)`. Payload = `<4-byte piece_index><4-byte begin_offset><raw block data>`.

---

### Pieces, Blocks, and Hash Verification

```
Total File: 2.1 GB
├── Piece 0 (256 KB) ── SHA-1: a1b2c3d4...
│   ├── Block 0 (16 KB) [begin = 0]
│   ├── Block 1 (16 KB) [begin = 16384]
│   └── ...
├── Piece 1 (256 KB) ── SHA-1: e5f6a7b8...
└── ...
```
1. We check the peer's `bitfield` to see if they have Piece `N`.
2. We send `interested` and wait for `unchoke`.
3. We request all 16 KB blocks for Piece `N`.
4. As `piece` messages arrive, we store `blocks[begin] = data`.
5. When all blocks arrive, we concatenate them in offset order.
6. We calculate `hashlib.sha1(complete_piece).digest()`.
7. If it matches `pieces_hash[N*20 : (N+1)*20]`, the piece is valid! If not, it is discarded and re-requested.

---

# 2. Project Architecture Overview

### Component Relationship Diagram

```
                   +------------------------+
                   |         cli.py         |
                   |   (Entry point / UI)   |
                   +-----------+------------+
                               |
               +---------------+---------------+
               |                               |
               v                               v
    +--------------------+           +-------------------+
    |     tracker.py     |           |   downloader.py   |
    |  - _read_torrent   |           |  - Async Peer     |
    |  - announce URL    |           |  - TorrentDown-   |
    |  - _parse_peers    |           |    loader (Async) |
    +----------+---------+           +---------+---------+
               |                               |
               +---------------+---------------+
                               |
               +---------------+---------------+
               |               |               |
               v               v               v
      +----------------+ +------------+ +---------------+
      |   bencode.py   | | protocol.py| |    peer.py    |
      | - bdecode      | | - IDs      | | (Sync fallback|
      | - bencode      | | - constants| |  implementation
      +----------------+ +------------+ +---------------+
```

---

# 3. File-by-File & Line-by-Line Breakdown

---

## `src/torrender/protocol.py`

This module defines all constants required by the BitTorrent Wire Specification (BEP 0003).

```python
1: """Shared constants and utilities for the BitTorrent protocol."""
2: 
3: # Message IDs per BitTorrent protocol spec
4: MSG_CHOKE = 0
5: MSG_UNCHOKE = 1
6: MSG_INTERESTED = 2
7: MSG_HAVE = 4
8: MSG_BITFIELD = 5
9: MSG_REQUEST = 6
10: MSG_PIECE = 7
11: 
12: BLOCK_SIZE = 16384  # 16 KB - standard block size
13: PROTOCOL_STRING = b"BitTorrent protocol"
14: PEER_ID_PREFIX = b'-PY0001-'
15: 
```

### Detailed Line Explanation:
- **Lines 4–10**: Define standard 1-byte message identifiers. For example, `MSG_CHOKE = 0` means the peer is choking us; `MSG_REQUEST = 6` is sent to request a slice of data; `MSG_PIECE = 7` is returned by a peer containing the payload.
- **Line 12 (`BLOCK_SIZE = 16384`)**: Sets the pipeline block size to 16 KB ($2^{14}$ bytes). BitTorrent clients universally reject block requests larger than 16 KB or 32 KB to avoid buffer congestion.
- **Line 13 (`PROTOCOL_STRING = b"BitTorrent protocol"`)**: The magic header string defined in BEP 0003 for handshaking.
- **Line 14 (`PEER_ID_PREFIX = b'-PY0001-'`)**: Follows the **Azureus-style** client identification standard (`-XX0000-`). `PY` designates Python client, `0001` represents version 0.0.0.1.

---

## `src/torrender/bencode.py`

This module implements a complete, recursive descent parser and encoder for the Bencode format without using any 3rd-party dependencies.

```python
1: """Bencode encoder/decoder for parsing .torrent files."""
2: 
3: 
4: def parse_int(data, i):
5:     assert data[i] == ord('i')
6:     i += 1
7:     j = data.index(b'e', i)
8:     return int(data[i:j].decode()), j + 1
```
- **Line 4 (`def parse_int(data, i):`)**: Parses a bencoded integer starting at index `i` in byte string `data`.
- **Line 5 (`assert data[i] == ord('i')`)**: Validates that the integer begins with the ASCII byte `'i'`.
- **Line 6 (`i += 1`)**: Skips the `'i'` marker.
- **Line 7 (`j = data.index(b'e', i)`)**: Locates the closing delimiter `'e'` in the byte string.
- **Line 8 (`return int(data[i:j].decode()), j + 1`)**: Decodes the byte slice between `i` and `j` into a string, casts to `int`, and returns a tuple: `(parsed_integer, next_index_after_e)`.

---

```python
11: def parse_str(data, i):
12:     j = data.index(b':', i)
13:     length = int(data[i:j])
14:     j += 1
15:     return data[j:j + length], j + length
```
- **Line 11 (`def parse_str(data, i):`)**: Parses a length-prefixed bencoded byte string (e.g. `4:spam`).
- **Line 12 (`j = data.index(b':', i)`)**: Finds the colon separator `:`.
- **Line 13 (`length = int(data[i:j])`)**: Parses the digits before the colon into the length integer.
- **Line 14 (`j += 1`)**: Advances past the colon.
- **Line 15 (`return data[j:j + length], j + length`)**: Extracts exactly `length` bytes of raw data, returning `(raw_bytes, next_index)`. Note: Returns raw `bytes` rather than decoding to string to prevent corrupting binary SHA-1 hashes in the `pieces` field.

---

```python
18: def parse_list(data, i):
19:     assert data[i] == ord('l')
20:     i += 1
21:     arr = []
22:     while i < len(data) and data[i] != ord('e'):
23:         val, i = parse_any(data, i)
24:         arr.append(val)
25:     return arr, i + 1
```
- **Line 18 (`def parse_list(data, i):`)**: Parses a bencoded list (e.g. `l...e`).
- **Line 19 (`assert data[i] == ord('l')`)**: Ensures the list starts with `'l'`.
- **Line 20 (`i += 1`)**: Moves past `'l'`.
- **Line 21 (`arr = []`)**: Initializes the Python list to store parsed elements.
- **Lines 22–24**: Loops until encountering the closing `'e'`. Calls `parse_any` recursively on each item and advances index `i`.
- **Line 25 (`return arr, i + 1`)**: Returns the populated list and the index right after `'e'`.

---

```python
28: def parse_dict(data, i):
29:     assert data[i] == ord('d')
30:     i += 1
31:     d = {}
32:     while i < len(data) and data[i] != ord('e'):
33:         key, i = parse_str(data, i)
34:         val, i = parse_any(data, i)
35:         d[key] = val
36:     return d, i + 1
```
- **Line 28 (`def parse_dict(data, i):`)**: Parses a bencoded dictionary (e.g. `d...e`).
- **Line 29 (`assert data[i] == ord('d')`)**: Asserts the starting character is `'d'`.
- **Line 30 (`i += 1`)**: Steps past `'d'`.
- **Line 31 (`d = {}`)**: Initializes the Python dict.
- **Lines 32–35**: Loops until `'e'`. Per spec, keys in bencoded dictionaries are always byte strings, so `parse_str` is called for the key, followed by `parse_any` for the value.
- **Line 36 (`return d, i + 1`)**: Returns the dictionary and the index after `'e'`.

---

```python
39: def parse_any(data, i):
40:     if data[i] == ord('i'):
41:         return parse_int(data, i)
42:     elif data[i] == ord('l'):
43:         return parse_list(data, i)
44:     elif data[i] == ord('d'):
45:         return parse_dict(data, i)
46:     elif chr(data[i]).isdigit():
47:         return parse_str(data, i)
48:     else:
49:         raise ValueError(f"Invalid bencode type at index {i}: {chr(data[i])}")
```
- **Lines 39–50 (`parse_any`)**: Dispatcher function that looks at the byte at index `i`:
  - `'i'` $\to$ Integer.
  - `'l'` $\to$ List.
  - `'d'` $\to$ Dictionary.
  - ASCII digit `0-9` $\to$ Byte string length.
  - Otherwise $\to$ Raises a syntax error with index and offending character.

---

```python
52: def bdecode(data):
53:     """Decode a bencoded byte string into Python objects."""
54:     if not isinstance(data, bytes):
55:         raise ValueError("Input must be a byte string")
56:     if not data:
57:         raise ValueError("Empty input")
58: 
59:     result, index = parse_any(data, 0)
60:     if index < len(data):
61:         raise ValueError(f"Extra data after parsing at index {index}")
62:     return result
```
- **Lines 52–63 (`bdecode`)**: High-level decoding function.
- **Lines 54–57**: Validates input type and non-emptiness.
- **Line 59**: Parses data starting at index 0.
- **Lines 60–61**: Verifies that the entire byte string was consumed. Extra trailing data is invalid according to BitTorrent specification.
- **Line 62**: Returns the root Python object.

---

```python
65: def bencode(data):
66:     """Encode Python objects into a bencoded byte string."""
67:     if isinstance(data, int):
68:         return b'i' + str(data).encode() + b'e'
69:     elif isinstance(data, bytes):
70:         return str(len(data)).encode() + b':' + data
71:     elif isinstance(data, str):
72:         encoded = data.encode('utf-8')
73:         return str(len(encoded)).encode() + b':' + encoded
74:     elif isinstance(data, list):
75:         return b'l' + b''.join(bencode(item) for item in data) + b'e'
76:     elif isinstance(data, dict):
77:         # BitTorrent spec requires sorted keys
78:         result = b'd'
79:         for key in sorted(data.keys()):
80:             k = key if isinstance(key, bytes) else key.encode('utf-8')
81:             result += bencode(k) + bencode(data[key])
82:         return result + b'e'
83:     else:
84:         raise ValueError(f"Unsupported type for bencoding: {type(data)}")
```
- **Lines 65–85 (`bencode`)**: Serializes Python objects back to bencoded byte strings.
- **Lines 67–68**: Integers are wrapped as `b'i' + ascii_digits + b'e'`.
- **Lines 69–73**: Bytes and strings are formatted as `length:data`.
- **Lines 74–75**: Lists are wrapped as `b'l' + joined_items + b'e'`.
- **Lines 76–82**: Dictionaries are wrapped as `b'd' + key_val_pairs + b'e'`. **Crucial Detail**: `sorted(data.keys())` ensures canonical sorting by key, which is mandatory for the SHA-1 calculation of the `info` dictionary to produce the exact same `info_hash` across all clients globally.

---

## `src/torrender/tracker.py`

This module parses the `.torrent` file, calculates the `info_hash`, contacts the tracker server via HTTP/HTTPS, and extracts the list of available peers.

```python
1: """Fetch peer list from a BitTorrent tracker."""
2: 
3: import urllib.parse
4: import urllib.request
5: import urllib.error
6: import hashlib
7: import os
8: from .bencode import bdecode, bencode
9: from .protocol import PEER_ID_PREFIX
```
- **Lines 3–9**: Imports standard network, crypto, and local protocol modules.

---

```python
12: def _read_torrent(path):
13:     """Read and decode a .torrent file, returning (decoded_dict, info_hash, total_length)."""
14:     with open(path, 'rb') as f:
15:         decoded = bdecode(f.read())
16: 
17:     if b'announce' not in decoded:
18:         raise ValueError("Torrent file missing 'announce' key")
19: 
20:     info = decoded[b'info']
21:     info_hash = hashlib.sha1(bencode(info)).digest()
22: 
23:     if b'length' in info:
24:         total_length = info[b'length']
25:     elif b'files' in info:
26:         total_length = sum(f[b'length'] for f in info[b'files'])
27:     else:
28:         raise ValueError("Invalid info dictionary: missing 'length' or 'files'")
29: 
30:     return decoded, info_hash, total_length
```
- **Lines 14–15**: Opens `.torrent` in binary mode and decodes using `bdecode`.
- **Lines 17–18**: Ensures the tracker announce URL is present.
- **Lines 20–21**: Extracts the `info` dictionary and computes its SHA-1 hash via `hashlib.sha1(bencode(info)).digest()`. The result is a 20-byte binary digest (`info_hash`).
- **Lines 23–28**: Computes total size:
  - If single-file torrent: reads `info[b'length']`.
  - If multi-file torrent: sums `f[b'length']` across all files in `info[b'files']`.
- **Line 30**: Returns `(decoded_dict, info_hash, total_length)`.

---

```python
33: def _build_announce_url(announce_url, params):
34:     """Build the full tracker announce URL with properly encoded params."""
35:     query_parts = []
36:     for key, val in params.items():
37:         encoded_val = urllib.parse.quote(val if isinstance(val, bytes) else str(val), safe='')
38:         query_parts.append(f"{key}={encoded_val}")
39: 
40:     query_string = '&'.join(query_parts)
41:     separator = '&' if '?' in announce_url else '?'
42:     return f"{announce_url}{separator}{query_string}"
```
- **Lines 33–42 (`_build_announce_url`)**: Custom URL builder.
- **Line 37**: Uses `urllib.parse.quote(..., safe='')` to percent-encode every byte that isn't an unreserved ASCII character. This is required because `info_hash` contains arbitrary binary bytes (including null bytes `\x00` and slashes `/`), which standard `urllib.parse.urlencode` might mangle or reject.
- **Lines 40–42**: Joins parameters with `&` and attaches them to `announce_url` with `?` or `&`.

---

```python
45: def _parse_peers(peers_data):
46:     """Parse peer list from tracker response (compact or dict format)."""
47:     if isinstance(peers_data, bytes):
48:         # Compact format: 6 bytes per peer (4 IP + 2 port)
49:         if len(peers_data) % 6 != 0:
50:             raise ValueError("Invalid compact peers format")
51:         peers = []
52:         for i in range(0, len(peers_data), 6):
53:             ip = '.'.join(map(str, peers_data[i:i + 4]))
54:             port = int.from_bytes(peers_data[i + 4:i + 6], 'big')
55:             peers.append((ip, port))
56:         return peers
57:     elif isinstance(peers_data, list):
58:         return [(p[b'ip'].decode('utf-8'), p[b'port']) for p in peers_data]
59:     else:
60:         raise ValueError("Unknown peers format")
```
- **Lines 45–60 (`_parse_peers`)**: Parses peer representations:
  - **Compact format (BEP 0023)**: If `peers_data` is `bytes`, every 6 bytes represent one peer:
    - First 4 bytes: IPv4 address bytes (e.g. `\x7f\x00\x00\x01` $\to$ `"127.0.0.1"`).
    - Next 2 bytes: Port number in big-endian (`int.from_bytes(..., 'big')`).
  - **Dictionary format (Original BEP 0003)**: If `peers_data` is a list of bencoded dictionaries `[{b'ip': b'1.2.3.4', b'port': 6881}, ...]`.

---

```python
63: def get_peers_from_tracker(torrent_file_path, port=6881, numwant=50):
64:     """Contact the tracker and return a list of (ip, port) tuples."""
65:     decoded, info_hash, left = _read_torrent(torrent_file_path)
66:     announce_url = decoded[b'announce'].decode('utf-8')
67: 
68:     # 20-byte peer_id: client prefix + random bytes
69:     peer_id = PEER_ID_PREFIX + os.urandom(20 - len(PEER_ID_PREFIX))
70: 
71:     params = {
72:         'info_hash': info_hash,
73:         'peer_id': peer_id,
74:         'port': port,
75:         'uploaded': 0,
76:         'downloaded': 0,
77:         'left': left,
78:         'compact': 1,
79:         'event': 'started',
80:         'numwant': numwant,
81:     }
82: 
83:     full_url = _build_announce_url(announce_url, params)
84:     print(f"Announce URL: {announce_url}")
85: 
86:     req = urllib.request.Request(full_url)
87:     req.add_header('User-Agent', 'Python-BitTorrent-Client/1.0')
```
- **Line 65**: Reads the torrent file.
- **Line 66**: Decodes the announce URL string.
- **Line 69**: Creates a cryptographically random 20-byte `peer_id` prefixed with `-PY0001-`.
- **Lines 71–81**: Prepares the announce query dictionary per BitTorrent specification.
- **Line 83**: Constructs the full HTTP URL.
- **Lines 86–87**: Sets a custom `User-Agent` HTTP header.

---

```python
89:     try:
90:         with urllib.request.urlopen(req, timeout=10) as response:
91:             tracker_data = response.read()
92:     except urllib.error.HTTPError as e:
93:         error_body = e.read().decode('utf-8', errors='ignore')
94:         raise ValueError(f"Tracker HTTP error: {e.code} - {error_body}")
95:     except urllib.error.URLError as e:
96:         raise ValueError(f"Tracker unreachable: {e.reason}")
97: 
98:     tracker_decoded = bdecode(tracker_data)
99: 
100:     if b'failure reason' in tracker_decoded:
101:         raise ValueError(f"Tracker failure: {tracker_decoded[b'failure reason'].decode()}")
102:     if b'peers' not in tracker_decoded:
103:         raise ValueError("Tracker response missing 'peers' key")
104: 
105:     return _parse_peers(tracker_decoded[b'peers'])
```
- **Lines 89–96**: Sends the HTTP request with a 10-second timeout; catches HTTP errors (e.g. 404/403) and network connectivity errors.
- **Line 98**: Decodes the tracker's bencoded response.
- **Lines 100–103**: Checks for error messages (`b'failure reason'`) or missing `peers` list.
- **Line 105**: Parses and returns the list of `(ip, port)` tuples.

---

## `src/torrender/peer.py`

This module contains the synchronous implementation of a BitTorrent peer connection and single-peer piece downloader. It serves as the educational foundation before looking at the async implementation.

```python
15: class BitTorrentPeer:
16:     """Handles communication with a single BitTorrent peer."""
17: 
18:     def __init__(self, ip, port, info_hash, peer_id, timeout=5):
19:         self.ip = ip
20:         self.port = port
21:         self.info_hash = info_hash
22:         self.peer_id = peer_id
23:         self.timeout = timeout
24:         self.socket = None
25:         self.peer_choking = True
26:         self.interested = False
27:         self.bitfield = None
```
- **Lines 18–27 (`__init__`)**:
  - `socket`: The raw TCP socket.
  - `peer_choking = True`: All peers start in choked state by default.
  - `interested = False`: Whether we've sent the interested flag.
  - `bitfield = None`: Holds the byte sequence representing which pieces the peer owns.

---

```python
33:     def connect(self):
34:         """Establish TCP connection to peer."""
35:         try:
36:             self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
37:             self.socket.settimeout(self.timeout)
38:             self.socket.connect((self.ip, self.port))
39:             return True
40:         except Exception as e:
41:             print(f"Failed to connect to {self.addr} - {e}")
42:             return False
```
- **Lines 33–42 (`connect`)**: Creates an IPv4 TCP socket (`AF_INET`, `SOCK_STREAM`), sets timeout to 5 seconds, and connects.

---

```python
44:     def handshake(self):
45:         """
46:         Perform BitTorrent handshake.
47:         Format: <pstrlen><pstr><reserved 8 bytes><info_hash 20 bytes><peer_id 20 bytes>
48:         """
49:         pstrlen = struct.pack("B", len(PROTOCOL_STRING))
50:         msg = pstrlen + PROTOCOL_STRING + b'\x00' * 8 + self.info_hash + self.peer_id
51: 
52:         try:
53:             self.socket.send(msg)
54:             response = self._recv_exact(68)
55: 
56:             if response[0] != 19 or response[1:20] != PROTOCOL_STRING:
57:                 print(f"Invalid handshake from {self.addr}")
58:                 return False
59:             if response[28:48] != self.info_hash:
60:                 print(f"Info hash mismatch from {self.addr}")
61:                 return False
62: 
63:             print(f"Handshake successful with {self.addr}")
64:             return True
65:         except Exception as e:
66:             print(f"Handshake failed with {self.addr} - {e}")
67:             return False
```
- **Line 49 (`struct.pack("B", 19)`)**: Packs length of string as an unsigned char (1 byte).
- **Line 50**: Constructs the 68-byte handshake payload ($1 + 19 + 8 + 20 + 20 = 68$).
- **Line 53**: Transmits the handshake to the peer.
- **Line 54**: Waits for the exact 68-byte response.
- **Lines 56–61**: Validates that protocol header matches `"BitTorrent protocol"` and that `response[28:48]` matches our requested `self.info_hash`.

---

```python
69:     def _recv_exact(self, n):
70:         """Receive exactly n bytes from socket."""
71:         data = b''
72:         while len(data) < n:
73:             chunk = self.socket.recv(n - len(data))
74:             if not chunk:
75:                 raise ConnectionError("Connection closed by peer")
76:             data += chunk
77:         return data
```
- **Lines 69–77 (`_recv_exact`)**: TCP is a stream protocol, not a packet protocol. A single `socket.recv(n)` call might return fewer than `n` bytes. This loop repeatedly reads chunks until exactly `n` bytes have arrived or the socket closes.

---

```python
79:     def send_interested(self):
80:         """Send 'interested' message (id=2) to peer."""
81:         self.socket.send(struct.pack(">IB", 1, MSG_INTERESTED))
82:         self.interested = True
83:         print(f"Sent interested to {self.addr}")
84: 
85:     def send_request(self, piece_index, begin, length):
86:         """Send block request (id=6) to peer."""
87:         self.socket.send(struct.pack(">IBIII", 13, MSG_REQUEST, piece_index, begin, length))
```
- **Line 81**: Packs a message with 4-byte length prefix `1` (`>I`) and 1-byte ID `MSG_INTERESTED` (`B`). Total message length = 5 bytes.
- **Line 87**: Packs a block request:
  - Total payload length = 13 bytes (`>I`).
  - Message ID = 6 (`MSG_REQUEST`) (`B`).
  - Piece index = `piece_index` (`I` = 4-byte unsigned int).
  - Byte offset inside piece = `begin` (`I`).
  - Requested slice length = `length` (`I`).

---

```python
89:     def receive_message(self):
90:         """Receive and parse a peer message. Returns (msg_id, payload) or (None, None)."""
91:         try:
92:             length = struct.unpack(">I", self._recv_exact(4))[0]
93:             if length == 0:  # keep-alive
94:                 return None, None
95: 
96:             msg_id = struct.unpack("B", self._recv_exact(1))[0]
97:             payload = self._recv_exact(length - 1) if length > 1 else b''
98:             return msg_id, payload
99:         except socket.timeout:
100:             return None, None
101:         except Exception as e:
102:             print(f"Error receiving message: {e}")
103:             return None, None
```
- **Line 92**: Reads 4-byte big-endian prefix specifying message length.
- **Lines 93–94**: If length is `0`, it's a keep-alive message.
- **Line 96**: Reads the 1-byte message ID.
- **Line 97**: Reads the remaining `length - 1` bytes as the payload.

---

```python
105:     def handle_message(self, msg_id, payload):
106:         """Process a received message. Returns ('piece', index, begin, data) for piece messages."""
107:         if msg_id is None:
108:             return None
109: 
110:         if msg_id == MSG_CHOKE:
111:             self.peer_choking = True
112:             print(f"Peer {self.addr} choked us")
113:         elif msg_id == MSG_UNCHOKE:
114:             self.peer_choking = False
115:             print(f"Peer {self.addr} unchoked us")
116:         elif msg_id == MSG_HAVE:
117:             print(f"Peer has piece {struct.unpack('>I', payload)[0]}")
118:         elif msg_id == MSG_BITFIELD:
119:             self.bitfield = payload
120:             print(f"Received bitfield from {self.addr} ({len(payload)} bytes)")
121:         elif msg_id == MSG_PIECE:
122:             index, begin = struct.unpack(">II", payload[:8])
123:             return ('piece', index, begin, payload[8:])
124: 
125:         return None
```
- **Lines 110–115**: Updates choking state based on `MSG_CHOKE` and `MSG_UNCHOKE`.
- **Line 118–120**: Stores the bitfield payload.
- **Lines 121–123**: If `MSG_PIECE` (ID=7), extracts 4-byte piece `index`, 4-byte `begin` offset, and slices the remainder `payload[8:]` as raw block data.

---

```python
127:     def has_piece(self, piece_index):
128:         """Check if peer has a specific piece based on its bitfield."""
129:         if self.bitfield is None:
130:             return False
131:         byte_index = piece_index // 8
132:         if byte_index >= len(self.bitfield):
133:             return False
134:         bit_index = 7 - (piece_index % 8)
135:         return bool((self.bitfield[byte_index] >> bit_index) & 1)
```
- **Lines 127–135 (`has_piece`)**: Performs bitwise indexing on the bitfield:
  - `byte_index = piece_index // 8`: Finds which byte contains our bit.
  - `bit_index = 7 - (piece_index % 8)`: In BitTorrent, bit 0 of byte 0 corresponds to piece index 0 (high bit to low bit).
  - `(byte >> bit_index) & 1`: Shifts the bit to the 0th position and masks it.

---

```python
142: def download_piece(peer, piece_index, piece_length, piece_hash, block_size=BLOCK_SIZE):
143:     """Download and verify a complete piece from a connected peer. Returns bytes or None."""
144:     # Drain initial messages (bitfield, etc.)
145:     for _ in range(50):
146:         msg_id, payload = peer.receive_message()
147:         if msg_id is not None:
148:             peer.handle_message(msg_id, payload)
149: 
150:     if not peer.has_piece(piece_index):
151:         print(f"Peer doesn't have piece {piece_index}")
152:         return None
153: 
154:     if not peer.interested:
155:         peer.send_interested()
156: 
157:     # Wait for unchoke
158:     while peer.peer_choking:
159:         msg_id, payload = peer.receive_message()
160:         if msg_id is not None:
161:             peer.handle_message(msg_id, payload)
162:         time.sleep(0.1)
163: 
164:     print(f"Downloading piece {piece_index} ({piece_length} bytes)")
165: 
166:     # Request all blocks
167:     for begin in range(0, piece_length, block_size):
168:         peer.send_request(piece_index, begin, min(block_size, piece_length - begin))
169: 
170:     # Collect response blocks
171:     blocks = {}
172:     timeout_counter = 0
173:     while len(blocks) * block_size < piece_length and timeout_counter < 100:
174:         msg_id, payload = peer.receive_message()
175:         if msg_id is None:
176:             timeout_counter += 1
177:             time.sleep(0.1)
178:             continue
179: 
180:         result = peer.handle_message(msg_id, payload)
181:         if result and result[0] == 'piece' and result[1] == piece_index:
182:             blocks[result[2]] = result[3]
183:             timeout_counter = 0
184: 
185:     # Assemble and verify
186:     if sum(len(b) for b in blocks.values()) < piece_length:
187:         print(f"Failed to download complete piece {piece_index}")
188:         return None
189: 
190:     complete = b''.join(blocks[offset] for offset in sorted(blocks))
191:     if hashlib.sha1(complete).digest() != piece_hash:
192:         print(f"Piece {piece_index} hash verification failed!")
193:         return None
194: 
195:     print(f"Piece {piece_index} verified ✓")
196:     return complete
```
- **Lines 145–148**: Reads incoming messages to populate bitfield/state.
- **Lines 150–152**: Verifies the peer has this piece.
- **Lines 154–162**: Sends `interested` and spins until unchoked.
- **Lines 167–168**: Iterates from `0` to `piece_length` in steps of `block_size` and fires off `MSG_REQUEST` calls.
- **Lines 171–184**: Collects arriving blocks into a dictionary `blocks[begin] = data`.
- **Line 190**: Concatenates blocks sorted by their byte offset.
- **Line 191**: Performs SHA-1 hash check against expected `piece_hash`.

---

```python
206: def download_from_peers(torrent_file_path, peers, output_file):
207:     """Download a complete torrent file by trying each peer sequentially."""
```
- **Lines 206–259 (`download_from_peers`)**: Iterates through each peer sequentially in a blocking manner, downloading pieces one by one until the entire file is downloaded, then writes to `output_file`.

---

## `src/torrender/downloader.py`

This module is the **core asynchronous engine** of Torrender. It uses Python's `asyncio` to connect to dozens of peers concurrently, schedule pieces, handle network timeouts, and verify data integrity in real-time.

```python
1: """Asynchronous multi-peer BitTorrent downloader using asyncio."""
2: 
3: import asyncio
4: import struct
5: import hashlib
6: from .bencode import bdecode, bencode
7: from .protocol import (
8:     MSG_CHOKE, MSG_UNCHOKE, MSG_INTERESTED,
9:     MSG_BITFIELD, MSG_REQUEST, MSG_PIECE,
10:     BLOCK_SIZE, PROTOCOL_STRING,
11: )
```
- **Lines 1–11**: Imports async I/O primitives and protocol constants.

---

```python
14: class AsyncBitTorrentPeer:
15:     """Handles async communication with a single BitTorrent peer."""
16: 
17:     def __init__(self, ip, port, info_hash, peer_id, timeout=10):
18:         self.ip = ip
19:         self.port = port
20:         self.info_hash = info_hash
21:         self.peer_id = peer_id
22:         self.timeout = timeout
23:         self.reader = None
24:         self.writer = None
25:         self.peer_choking = True
26:         self.interested = False
27:         self.bitfield = None
28:         self.connected = False
29: 
30:     @property
31:     def addr(self):
32:         return f"{self.ip}:{self.port}"
```
- **Lines 17–28**: Instead of standard blocking sockets, stores `asyncio.StreamReader` (`self.reader`) and `asyncio.StreamWriter` (`self.writer`).

---

```python
34:     async def connect(self):
35:         """Establish TCP connection to peer."""
36:         try:
37:             self.reader, self.writer = await asyncio.wait_for(
38:                 asyncio.open_connection(self.ip, self.port),
39:                 timeout=self.timeout
40:             )
41:             self.connected = True
42:             return True
43:         except Exception as e:
44:             print(f"Failed to connect to {self.addr} - {e}")
45:             return False
```
- **Lines 37–40**: Uses `asyncio.open_connection` wrapped inside `asyncio.wait_for(..., timeout=10)`. Non-blocking TCP connection creation.

---

```python
47:     async def handshake(self):
48:         """Perform BitTorrent protocol handshake."""
49:         pstrlen = struct.pack("B", len(PROTOCOL_STRING))
50:         msg = pstrlen + PROTOCOL_STRING + b'\x00' * 8 + self.info_hash + self.peer_id
51: 
52:         try:
53:             self.writer.write(msg)
54:             await self.writer.drain()
55: 
56:             response = await asyncio.wait_for(
57:                 self.reader.readexactly(68), timeout=self.timeout
58:             )
59: 
60:             if response[0] != 19 or response[1:20] != PROTOCOL_STRING:
61:                 print(f"Invalid handshake from {self.addr}")
62:                 return False
63:             if response[28:48] != self.info_hash:
64:                 print(f"Info hash mismatch from {self.addr}")
65:                 return False
66: 
67:             print(f"✓ Handshake with {self.addr}")
68:             return True
69:         except Exception as e:
70:             print(f"Handshake failed with {self.addr} - {e}")
71:             return False
```
- **Line 53 (`self.writer.write(msg)`)**: Enqueues handshake bytes into the write buffer.
- **Line 54 (`await self.writer.drain()`)**: Flushes the underlying socket buffer asynchronously.
- **Line 57 (`await self.reader.readexactly(68)`)**: Asynchronously awaits until exactly 68 bytes arrive.
- **Lines 60–65**: Validates protocol magic string and matching `info_hash`.

---

```python
73:     async def _send(self, data):
74:         """Write data and flush."""
75:         self.writer.write(data)
76:         await self.writer.drain()
77: 
78:     async def send_interested(self):
79:         await self._send(struct.pack(">IB", 1, MSG_INTERESTED))
80:         self.interested = True
81: 
82:     async def send_request(self, piece_index, begin, length):
83:         await self._send(struct.pack(">IBIII", 13, MSG_REQUEST, piece_index, begin, length))
```
- **Lines 73–83**: Helper coroutines to asynchronously transmit `interested` and `request` messages.

---

```python
85:     async def receive_message(self):
86:         """Receive and parse a peer message. Returns (msg_id, payload) or (None, None)."""
87:         try:
88:             length_data = await asyncio.wait_for(
89:                 self.reader.readexactly(4), timeout=self.timeout
90:             )
91:             length = struct.unpack(">I", length_data)[0]
92:             if length == 0:  # keep-alive
93:                 return None, None
94: 
95:             msg_data = await asyncio.wait_for(
96:                 self.reader.readexactly(length), timeout=self.timeout
97:             )
98:             return msg_data[0], (msg_data[1:] if length > 1 else b'')
99:         except (asyncio.TimeoutError, Exception):
100:             return None, None
```
- **Lines 85–101 (`receive_message`)**: Reads the 4-byte length prefix followed by `length` bytes of message payload using `readexactly`. If a timeout or disconnect occurs, gracefully returns `(None, None)` without crashing.

---

```python
102:     def handle_message(self, msg_id, payload):
103:         """Process a received message. Returns ('piece', index, begin, data) for piece messages."""
104:         if msg_id is None:
105:             return None
106: 
107:         if msg_id == MSG_CHOKE:
108:             self.peer_choking = True
109:         elif msg_id == MSG_UNCHOKE:
110:             self.peer_choking = False
111:             print(f"✓ {self.addr} unchoked us")
112:         elif msg_id == MSG_BITFIELD:
113:             self.bitfield = payload
114:             print(f"✓ Bitfield from {self.addr}")
115:         elif msg_id == MSG_PIECE:
116:             index, begin = struct.unpack(">II", payload[:8])
117:             return ('piece', index, begin, payload[8:])
118: 
119:         return None
```
- **Lines 102–119**: Updates peer state according to received message ID and returns parsed piece blocks.

---

```python
121:     def has_piece(self, piece_index):
122:         """Check if peer has a specific piece based on its bitfield."""
123:         if self.bitfield is None:
124:             return False
125:         byte_index = piece_index // 8
126:         if byte_index >= len(self.bitfield):
127:             return False
128:         bit_index = 7 - (piece_index % 8)
129:         return bool((self.bitfield[byte_index] >> bit_index) & 1)
130: 
131:     async def close(self):
132:         if self.writer:
133:             try:
134:                 self.writer.close()
135:                 await self.writer.wait_closed()
136:             except (ConnectionError, OSError):
137:                 pass  # Connection already dead
138:         self.connected = False
```
- **Lines 131–139 (`close`)**: Cleanly closes writer and waits for socket teardown, ignoring already dead sockets.

---

```python
141: async def download_piece_from_peer(peer, piece_index, piece_length, block_size=BLOCK_SIZE):
142:     """Download a single piece from a peer. Returns {offset: data} dict or None."""
143:     if not peer.has_piece(piece_index):
144:         return None
145: 
146:     if not peer.interested:
147:         await peer.send_interested()
148: 
149:     # Wait for unchoke (5 second timeout)
150:     wait_time = 0
151:     while peer.peer_choking and wait_time < 5:
152:         msg_id, payload = await peer.receive_message()
153:         if msg_id is not None:
154:             peer.handle_message(msg_id, payload)
155:         await asyncio.sleep(0.1)
156:         wait_time += 0.1
157: 
158:     if peer.peer_choking:
159:         return None
```
- **Lines 143–159**: Checks piece availability, sends `interested`, and awaits unchoke with a 5-second deadline.

---

```python
161:     # Request all blocks for this piece
162:     blocks_needed = []
163:     for begin in range(0, piece_length, block_size):
164:         length = min(block_size, piece_length - begin)
165:         blocks_needed.append((begin, length))
166:         await peer.send_request(piece_index, begin, length)
167: 
168:     # Collect blocks
169:     blocks = {}
170:     timeout_counter = 0
171:     while len(blocks) < len(blocks_needed) and timeout_counter < 100:
172:         msg_id, payload = await peer.receive_message()
173:         if msg_id is None:
174:             timeout_counter += 1
175:             await asyncio.sleep(0.1)
176:             continue
177: 
178:         result = peer.handle_message(msg_id, payload)
179:         if result and result[0] == 'piece' and result[1] == piece_index:
180:             blocks[result[2]] = result[3]
181:             timeout_counter = 0
182: 
183:     return blocks if len(blocks) >= len(blocks_needed) else None
```
- **Lines 161–167**: **Pipelining**. Instead of sending one block request and waiting for its response before sending the next, all block requests for the piece are fired into the socket concurrently.
- **Lines 169–183**: Reads incoming responses until all `blocks_needed` are collected or timeout occurs.

---

```python
186: class TorrentDownloader:
187:     """Manages concurrent downloading from multiple peers."""
188: 
189:     def __init__(self, torrent_file_path, peers, max_peers=5):
190:         self.peers = peers
191:         self.max_peers = max_peers
192: 
193:         with open(torrent_file_path, 'rb') as f:
194:             torrent_data = bdecode(f.read())
195: 
196:         self.info = torrent_data[b'info']
197:         self.info_hash = hashlib.sha1(bencode(self.info)).digest()
198:         self.piece_length = self.info[b'piece length']
199:         self.pieces_hash = self.info[b'pieces']
200:         self.num_pieces = len(self.pieces_hash) // 20
201:         self.total_length = (
202:             self.info[b'length'] if b'length' in self.info
203:             else sum(f[b'length'] for f in self.info[b'files'])
204:         )
205:         self.peer_id = b'-PY0001-' + b'0' * 12
206: 
207:         # Concurrency-safe piece tracking
208:         self.downloaded_pieces = {}
209:         self.piece_locks = {i: asyncio.Lock() for i in range(self.num_pieces)}
210:         self.pieces_in_progress = set()
211:         self.connected_peers = []
212: 
213:         print(f"Torrent: {self.num_pieces} pieces, {self.total_length} bytes")
```
- **Lines 189–213 (`TorrentDownloader.__init__`)**:
  - `self.num_pieces`: Number of 20-byte hashes in `pieces`.
  - `self.downloaded_pieces`: Dictionary `{piece_idx: verified_bytes}` storing completed pieces.
  - `self.piece_locks`: A dedicated `asyncio.Lock` for every piece index to prevent race conditions.
  - `self.pieces_in_progress`: Set of piece indices currently claimed by an active worker.
  - `self.connected_peers`: List of currently connected peers.

---

```python
215:     def get_piece_length(self, idx):
216:         if idx == self.num_pieces - 1:
217:             return self.total_length - (idx * self.piece_length)
218:         return self.piece_length
219: 
220:     def get_piece_hash(self, idx):
221:         return self.pieces_hash[idx * 20:(idx + 1) * 20]
222: 
223:     def verify_piece(self, idx, data):
224:         return hashlib.sha1(data).digest() == self.get_piece_hash(idx)
```
- **Lines 215–218 (`get_piece_length`)**: Calculates size of piece `idx`. The last piece ($idx = N-1$) is almost always shorter than standard `piece_length`.
- **Lines 220–224 (`verify_piece`)**: Computes SHA-1 hash of downloaded data and compares it against the 20-byte slice in `pieces_hash`.

---

```python
226:     async def _claim_piece(self, peer):
227:         """Find and claim the next available piece this peer has. Returns index or None."""
228:         for i in range(self.num_pieces):
229:             if i in self.downloaded_pieces or i in self.pieces_in_progress or not peer.has_piece(i):
230:                 continue
231:             async with self.piece_locks[i]:
232:                 if i not in self.pieces_in_progress:
233:                     self.pieces_in_progress.add(i)
234:                     return i
235:         return None
236: 
237:     async def _release_piece(self, idx):
238:         """Release a piece back to available pool (failed download or verification)."""
239:         async with self.piece_locks[idx]:
240:             self.pieces_in_progress.discard(idx)
```
- **Lines 226–235 (`_claim_piece`)**: Atomically claims a piece for a peer worker:
  - Iterates through piece indices.
  - Checks if piece is already downloaded, in-progress, or unsupported by peer.
  - Acquires `self.piece_locks[i]` and adds `i` to `pieces_in_progress`.
- **Lines 237–241 (`_release_piece`)**: If a worker fails or verification fails, discards `idx` from `pieces_in_progress` under lock so another worker can retry it.

---

```python
242:     async def peer_worker(self, ip, port):
243:         """Worker coroutine: connect to one peer and download pieces from it."""
244:         peer = AsyncBitTorrentPeer(ip, port, self.info_hash, self.peer_id)
245: 
246:         if not await peer.connect() or not await peer.handshake():
247:             await peer.close()
248:             return
249: 
250:         # Wait for bitfield
251:         for _ in range(10):
252:             msg_id, payload = await peer.receive_message()
253:             if msg_id is not None:
254:                 peer.handle_message(msg_id, payload)
255:             if peer.bitfield is not None:
256:                 break
257:             await asyncio.sleep(0.1)
258: 
259:         self.connected_peers.append(peer)
```
- **Lines 242–259**: Initializes connection, handshakes, receives bitfield, and registers peer in `connected_peers`.

---

```python
261:         try:
262:             while len(self.downloaded_pieces) < self.num_pieces:
263:                 piece_idx = await self._claim_piece(peer)
264:                 if piece_idx is None:
265:                     await asyncio.sleep(1)
266:                     continue
267: 
268:                 piece_blocks = await download_piece_from_peer(
269:                     peer, piece_idx, self.get_piece_length(piece_idx)
270:                 )
271: 
272:                 if piece_blocks:
273:                     complete = b''.join(piece_blocks[o] for o in sorted(piece_blocks))
274:                     if self.verify_piece(piece_idx, complete):
275:                         async with self.piece_locks[piece_idx]:
276:                             self.downloaded_pieces[piece_idx] = complete
277:                             self.pieces_in_progress.discard(piece_idx)
278:                         print(f"✓ Piece {piece_idx} from {ip}:{port} "
279:                               f"({len(self.downloaded_pieces)}/{self.num_pieces})")
280:                     else:
281:                         print(f"✗ Piece {piece_idx} failed verification from {ip}:{port}")
282:                         await self._release_piece(piece_idx)
283:                 else:
284:                     await self._release_piece(piece_idx)
285:                     await asyncio.sleep(0.5)
```
- **Lines 261–286**: Worker loop:
  1. Claims an available piece.
  2. Downloads all blocks from peer.
  3. Concatenates blocks.
  4. Runs SHA-1 verification (`self.verify_piece`).
  5. If valid: saves to `downloaded_pieces` and removes from `pieces_in_progress`.
  6. If invalid or failed: releases piece back to the pool via `_release_piece`.

---

```python
287:         except (ConnectionError, OSError):
288:             print(f"✗ Connection lost to {ip}:{port}")
289:         except asyncio.CancelledError:
290:             pass  # Clean shutdown
291:         except Exception as e:
292:             print(f"Error in peer worker {ip}:{port}: {e}")
293:         finally:
294:             await peer.close()
295:             if peer in self.connected_peers:
296:                 self.connected_peers.remove(peer)
```
- **Lines 287–297**: Handles exceptions, cleans up socket, and removes peer from `connected_peers`.

---

```python
298:     async def download(self, output_file):
299:         """Start concurrent download and write completed file."""
300:         # Try 2x max_peers to increase chances of finding good connections
301:         tasks = []
302:         for ip, port in self.peers[:self.max_peers * 2]:
303:             tasks.append(asyncio.create_task(self.peer_worker(ip, port)))
304:             await asyncio.sleep(0.1)  # stagger connections
```
- **Lines 298–305**: Spawns up to `max_peers * 2` background tasks (`asyncio.create_task`), staggering connection attempts by 100ms to avoid SYN flooding local network interface.

---

```python
306:         try:
307:             while len(self.downloaded_pieces) < self.num_pieces and any(not t.done() for t in tasks):
308:                 await asyncio.sleep(1)
309:                 active = sum(1 for p in self.connected_peers if p.connected)
310:                 print(f"Progress: {len(self.downloaded_pieces)}/{self.num_pieces} pieces, "
311:                       f"{active} peers connected")
312:         except asyncio.CancelledError:
313:             pass  # Ctrl+C or shutdown
```
- **Lines 306–313**: Main monitoring loop. Ticks every 1 second, printing live piece progress and active connected peer count.

---

```python
315:         # Cancel remaining tasks and suppress their exceptions
316:         for task in tasks:
317:             if not task.done():
318:                 task.cancel()
319:         results = await asyncio.gather(*tasks, return_exceptions=True)
320:         # Retrieve exceptions to prevent 'Task exception was never retrieved'
321:         for r in results:
322:             if isinstance(r, Exception) and not isinstance(r, (asyncio.CancelledError, ConnectionError, OSError)):
323:                 print(f"Worker error: {r}")
```
- **Lines 315–324**: Teardown sequence. Cancels any unfinished worker tasks, gathers them with `return_exceptions=True`, and cleans up task references.

---

```python
325:         if len(self.downloaded_pieces) == self.num_pieces:
326:             print("\n✓ Download complete! Writing file...")
327:             with open(output_file, 'wb') as f:
328:                 for i in range(self.num_pieces):
329:                     f.write(self.downloaded_pieces[i])
330:             print(f"✓ Saved to {output_file}")
331:             return True
332: 
333:         print(f"\n✗ Incomplete: {len(self.downloaded_pieces)}/{self.num_pieces} pieces")
334:         return False
```
- **Lines 325–335**: If 100% of pieces are verified, writes each piece in index order (`0, 1, 2, ..., N-1`) directly to `output_file` on disk.

---

```python
337: async def download_from_peers_async(torrent_file, peers, output_file, max_peers=5):
338:     """Download a torrent using concurrent peer connections."""
339:     downloader = TorrentDownloader(torrent_file, peers, max_peers)
340:     return await downloader.download(output_file)
```
- **Lines 337–341**: High-level async convenience wrapper.

---

## `src/torrender/cli.py`

This module provides the CLI entry point for running the client.

```python
1: """Main entry point for the Torrender BitTorrent client."""
2: 
3: import asyncio
4: from .tracker import get_peers_from_tracker
5: from .downloader import download_from_peers_async
6: 
7: TORRENT_FILE = 'torrents/ubuntu-25.10-live-server-amd64.iso.torrent'
8: OUTPUT_FILE = 'ubuntu-25.10-live-server-amd64.iso'
9: MAX_PEERS = 50
10: 
11: 
12: async def _run():
13:     try:
14:         peers = get_peers_from_tracker(TORRENT_FILE)
15:     except FileNotFoundError:
16:         print(f"Error: Torrent file not found: {TORRENT_FILE}")
17:         return
18:     except ValueError as e:
19:         print(f"Error: {e}")
20:         return
21: 
22:     if not peers:
23:         print("No peers found. Exiting...")
24:         return
25: 
26:     print(f"Found {len(peers)} peers")
27:     success = await download_from_peers_async(TORRENT_FILE, peers, OUTPUT_FILE, max_peers=MAX_PEERS)
28:     print("Download successful!" if success else "Download failed or incomplete")
29: 
30: 
31: def main():
32:     """CLI entry point."""
33:     try:
34:         asyncio.run(_run())
35:     except KeyboardInterrupt:
36:         print("\nDownload interrupted by user")
```

### Detailed Line Explanation:
- **Lines 7–9**: Configures target torrent file path, output destination filename, and maximum concurrent peer limit (50).
- **Line 14**: Discovers peers via the HTTP tracker.
- **Lines 15–20**: Handles file-not-found or tracker errors.
- **Lines 22–24**: Checks if peer list is empty.
- **Line 27**: Starts async multi-peer download engine.
- **Lines 31–37 (`main`)**: Entry point called by `uv run torrender` or `torrender` command. Executes `asyncio.run(_run())` and catches `KeyboardInterrupt` (Ctrl+C) for graceful termination.

---

## `src/torrender/__init__.py`

```python
1: """Torrender - A lightweight, educational BitTorrent client."""
2: 
3: from .bencode import bdecode, bencode
4: from .tracker import get_peers_from_tracker
5: from .downloader import download_from_peers_async
6: from .peer import download_from_peers
```
- Exposes top-level functions (`bdecode`, `bencode`, `get_peers_from_tracker`, `download_from_peers_async`, `download_from_peers`) as the public Python API.

---

## `pyproject.toml`

```toml
[project]
name = "torrender"
version = "0.1.0"
description = "A lightweight BitTorrent client written in Python from scratch"
readme = "README.md"
requires-python = ">=3.13"
dependencies = []

[project.scripts]
torrender = "torrender.cli:main"

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"
```
- **`dependencies = []`**: Demonstrates zero third-party dependencies.
- **`[project.scripts] torrender = "torrender.cli:main"`**: Registers CLI command `torrender` mapped to `torrender.cli:main`.
- **`build-system`**: Uses standard Hatchling backend.

---

# 4. Deep Dives: Key Concepts & Gotchas

### Why Custom URL Encoding is Required for `info_hash`

A common pitfall in BitTorrent clients is using standard `urllib.parse.urlencode({'info_hash': info_hash})`.
`info_hash` is 20 raw bytes of a SHA-1 digest (e.g. `b'\x12\x34\xab\xcd...'`).
If decoded to a string with UTF-8 or Latin-1, invalid byte sequences cause encoding errors or corrupt byte values.
In `tracker.py`, `_build_announce_url` uses:
```python
urllib.parse.quote(val if isinstance(val, bytes) else str(val), safe='')
```
`safe=''` ensures that characters like `/`, `?`, and `=` inside the binary hash are properly escaped to `%XX` form (e.g., `%12%34%AB%CD`), which trackers require to match swarms.

---

### Binary Packing with `struct` (`>IBIII`, `>I`, etc.)

BitTorrent network messages use **Big-Endian (Network Byte Order)** format. In Python's `struct` module:
- `>` = Big-Endian (most significant byte first).
- `I` = 4-byte unsigned integer (32 bits).
- `B` = 1-byte unsigned char (8 bits).

Examples used in the codebase:
- `struct.pack(">I", 1)` $\to$ 4 bytes: `\x00\x00\x00\x01` (message length prefix).
- `struct.pack(">IB", 1, 2)` $\to$ 5 bytes: Length 1, Message ID 2 (`MSG_INTERESTED`).
- `struct.pack(">IBIII", 13, 6, index, begin, length)` $\to$ 17 bytes:
  - `13`: 4-byte payload length ($1 + 4 + 4 + 4 = 13$).
  - `6`: 1-byte ID (`MSG_REQUEST`).
  - `index`: 4-byte piece index.
  - `begin`: 4-byte byte offset inside the piece.
  - `length`: 4-byte requested block size (16384).

---

### Bitfield Manipulation (Byte and Bit Math)

A bitfield payload is a byte sequence representing all pieces in the torrent.
For example, if a torrent has 12 pieces:
- Bitfield length = 2 bytes (16 bits total, with the last 4 bits ignored as padding).
- If Byte 0 is `0b10110000`:
  - Bit 7 (piece 0) = 1 (has piece 0)
  - Bit 6 (piece 1) = 0 (missing piece 1)
  - Bit 5 (piece 2) = 1 (has piece 2)
  - Bit 4 (piece 3) = 1 (has piece 3)

The code calculates this with:
```python
byte_index = piece_index // 8
bit_index = 7 - (piece_index % 8)
has = (bitfield[byte_index] >> bit_index) & 1
```

---

### Concurrency Management with `asyncio.Lock`

When 50 peer workers are downloading pieces concurrently:
1. Worker A and Worker B might both attempt to download Piece 7 simultaneously.
2. Downloading duplicates wastes bandwidth.
3. If Worker A fails halfway through, Piece 7 must become available again for Worker B.

Torrender solves this with fine-grained locking:
- `self.piece_locks = {i: asyncio.Lock() for i in range(num_pieces)}`
- Before claiming Piece `i`, the worker acquires `async with self.piece_locks[i]:`.
- If successfully claimed, `i` is added to `self.pieces_in_progress`.
- If verification fails, `_release_piece` safely removes `i` from `self.pieces_in_progress` under lock.

---

### Handling the Variable Last Piece Length

A torrent of size $S$ divided into pieces of size $P$:
- Total pieces $N = \lceil S / P \rceil$.
- Pieces $0$ through $N-2$ have length exactly $P$.
- Piece $N-1$ has length:
  $$\text{Last Piece Length} = S - (N - 1) \times P$$

If a client requests $P$ bytes for the last piece, the peer will immediately close the connection or throw an error. In `TorrentDownloader`:
```python
def get_piece_length(self, idx):
    if idx == self.num_pieces - 1:
        return self.total_length - (idx * self.piece_length)
    return self.piece_length
```

---

# 5. Glossary of Terms

- **Announce**: The act of querying a tracker server for peers.
- **BEP (BitTorrent Enhancement Proposal)**: The formal specifications governing BitTorrent features and extensions.
- **Choking**: A mechanism where a peer refuses to send data to another peer (used for congestion control and game-theoretic incentives).
- **Drain**: In `asyncio`, awaiting `writer.drain()` pauses coroutine execution until all buffered socket data is written to the OS network buffer.
- **Pipelining**: Sending multiple block requests ahead of time across TCP without waiting for each response, maximizing throughput over high-latency links.
- **SHA-1 (Secure Hash Algorithm 1)**: A 160-bit cryptographic hash function used by BitTorrent to guarantee data integrity against corrupted or malicious blocks.
