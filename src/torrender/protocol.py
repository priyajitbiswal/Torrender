"""BitTorrent wire protocol constants, bitfield helpers, and message codecs.

This module keeps all low-level binary packing and unpacking in one place so
other modules can work with readable Python objects instead of raw byte offsets.
"""

import asyncio
from dataclasses import dataclass
from enum import IntEnum
import os
import struct
import time

# Standard BitTorrent block size (16 KiB). Peers exchange pieces in blocks of
# this size (except possibly the final block of a piece).
BLOCK_SIZE = 16 * 1024

PROTOCOL_NAME = b"BitTorrent protocol"
# Byte 5 bit 0x10 advertises support for BEP 10 Extension Protocol (PEX / ut_metadata).
HANDSHAKE_RESERVED_BYTES = b"\x00\x00\x00\x00\x00\x10\x00\x00"
HANDSHAKE_LENGTH = 68  # 1 + 19 + 8 + 20 (info_hash) + 20 (peer_id)
PEER_ID_LENGTH = 20
PEER_ID_PREFIX = b"-PY0001-"

# BEP 10 Extension Protocol sub-message IDs advertised in our handshake.
EXT_HANDSHAKE_ID = 0
LOCAL_EXT_UT_PEX = 1
LOCAL_EXT_UT_METADATA = 2


class MessageId(IntEnum):
    """Standard peer wire protocol message IDs (BEP 3 + BEP 10)."""

    CHOKE = 0
    UNCHOKE = 1
    INTERESTED = 2
    NOT_INTERESTED = 3
    HAVE = 4
    BITFIELD = 5
    REQUEST = 6
    PIECE = 7
    CANCEL = 8
    EXTENDED = 20


@dataclass(frozen=True, slots=True)
class PeerMessage:
    """Represents a decoded message from a BitTorrent peer.

    A ``message_id`` of ``None`` represents a keep-alive message (length 0).
    """

    message_id: MessageId | None
    payload: bytes = b""


class Bitfield:
    """Tracks which pieces a peer has available.

    In the BitTorrent protocol, each bit represents one piece. Piece 0 is the
    most significant bit (bit 7) of byte 0, piece 1 is bit 6 of byte 0, and so on.
    """

    def __init__(self, num_pieces: int, raw_bytes: bytes = b"") -> None:
        if num_pieces < 0:
            raise ValueError("num_pieces cannot be negative")
        self.num_pieces = num_pieces
        byte_count = (num_pieces + 7) // 8
        self._data = bytearray(byte_count)
        if raw_bytes:
            self.replace_from_bytes(raw_bytes)

    def replace_from_bytes(self, raw_bytes: bytes) -> None:
        """Load piece availability from a BITFIELD message payload."""
        copy_len = min(len(self._data), len(raw_bytes))
        self._data[:] = bytearray(len(self._data))
        self._data[:copy_len] = raw_bytes[:copy_len]

    def has_piece(self, piece_index: int) -> bool:
        """Return True if the given piece index is marked as available."""
        if not 0 <= piece_index < self.num_pieces:
            return False
        byte_index = piece_index // 8
        bit_offset = 7 - (piece_index % 8)
        return bool((self._data[byte_index] >> bit_offset) & 1)

    def set_piece(self, piece_index: int) -> None:
        """Mark a single piece index as available (used when receiving HAVE)."""
        if not 0 <= piece_index < self.num_pieces:
            return
        byte_index = piece_index // 8
        bit_offset = 7 - (piece_index % 8)
        self._data[byte_index] |= 1 << bit_offset

    def count_available(self) -> int:
        """Return how many pieces are currently marked as available."""
        return sum(1 for idx in range(self.num_pieces) if self.has_piece(idx))

    def to_bytes(self) -> bytes:
        """Return the raw bitfield bytes suitable for a BITFIELD wire message."""
        return bytes(self._data)


def generate_peer_id(prefix: bytes = PEER_ID_PREFIX) -> bytes:
    """Create a 20-byte peer ID starting with ``prefix`` plus random bytes."""
    if len(prefix) > PEER_ID_LENGTH:
        raise ValueError("Peer ID prefix must be at most 20 bytes")
    random_suffix = os.urandom(PEER_ID_LENGTH - len(prefix))
    return prefix + random_suffix


def build_handshake(info_hash: bytes, peer_id: bytes) -> bytes:
    """Build the 68-byte BitTorrent handshake packet.

    Format: <pstrlen=19><pstr="BitTorrent protocol"><8 zero bytes><info_hash><peer_id>
    """
    if len(info_hash) != 20:
        raise ValueError("info_hash must be exactly 20 bytes")
    if len(peer_id) != PEER_ID_LENGTH:
        raise ValueError("peer_id must be exactly 20 bytes")

    pstrlen = struct.pack(">B", len(PROTOCOL_NAME))
    return pstrlen + PROTOCOL_NAME + HANDSHAKE_RESERVED_BYTES + info_hash + peer_id


def parse_handshake_full(data: bytes, expected_info_hash: bytes) -> tuple[bytes, bytes]:
    """Validate a 68-byte handshake and return ``(reserved_bytes, remote_peer_id)``."""
    if len(data) != HANDSHAKE_LENGTH:
        raise ValueError(f"Expected {HANDSHAKE_LENGTH} handshake bytes, got {len(data)}")

    pstrlen = data[0]
    if pstrlen != len(PROTOCOL_NAME) or data[1:20] != PROTOCOL_NAME:
        raise ValueError("Unsupported protocol in peer handshake")

    reserved_bytes = data[20:28]
    remote_info_hash = data[28:48]
    if remote_info_hash != expected_info_hash:
        raise ValueError("Peer info_hash does not match torrent")

    return reserved_bytes, data[48:68]


def parse_handshake(data: bytes, expected_info_hash: bytes) -> bytes:
    """Validate a 68-byte peer handshake and return the remote peer's 20-byte ID."""
    _, remote_peer_id = parse_handshake_full(data, expected_info_hash)
    return remote_peer_id


def peer_supports_extensions(reserved_bytes: bytes) -> bool:
    """Return True if the remote peer's handshake reserved bytes enable BEP 10."""
    return len(reserved_bytes) == 8 and bool(reserved_bytes[5] & 0x10)


def encode_extended_message(ext_id: int, payload: bytes) -> bytes:
    """Encode a BEP 10 extended message (wire ID 20 + 1-byte ext ID + payload)."""
    return encode_message(MessageId.EXTENDED, struct.pack(">B", ext_id) + payload)


def parse_extended_payload(payload: bytes) -> tuple[int, bytes]:
    """Extract ``(ext_id, bencoded_body)`` from an EXTENDED message payload."""
    if not payload:
        raise ValueError("EXTENDED payload cannot be empty")
    return payload[0], payload[1:]


def encode_keep_alive() -> bytes:
    """Encode a 4-byte keep-alive message (length = 0)."""
    return struct.pack(">I", 0)


def encode_message(message_id: MessageId, payload: bytes = b"") -> bytes:
    """Encode a standard length-prefixed BitTorrent message."""
    length = 1 + len(payload)
    return struct.pack(">IB", length, int(message_id)) + payload


def encode_request(piece_index: int, begin: int, length: int) -> bytes:
    """Encode a REQUEST message asking for a specific block within a piece."""
    payload = struct.pack(">III", piece_index, begin, length)
    return encode_message(MessageId.REQUEST, payload)


def encode_have(piece_index: int) -> bytes:
    """Encode a HAVE message announcing completion of ``piece_index``."""
    return encode_message(MessageId.HAVE, struct.pack(">I", piece_index))


def encode_piece(piece_index: int, begin: int, block_data: bytes) -> bytes:
    """Encode a PIECE message carrying one block of data for a remote peer."""
    header = struct.pack(">II", piece_index, begin)
    return encode_message(MessageId.PIECE, header + block_data)


def parse_request_payload(payload: bytes) -> tuple[int, int, int]:
    """Extract ``(piece_index, begin, length)`` from a REQUEST message payload."""
    if len(payload) != 12:
        raise ValueError(f"REQUEST payload must be 12 bytes, got {len(payload)}")
    piece_index, begin, length = struct.unpack(">III", payload)
    return piece_index, begin, length


def parse_have_payload(payload: bytes) -> int:
    """Extract the piece index from a HAVE message payload."""
    if len(payload) != 4:
        raise ValueError(f"HAVE payload must be 4 bytes, got {len(payload)}")
    (piece_index,) = struct.unpack(">I", payload)
    return piece_index


def parse_piece_payload(payload: bytes) -> tuple[int, int, bytes]:
    """Extract ``(piece_index, begin_offset, block_data)`` from a PIECE payload."""
    if len(payload) < 8:
        raise ValueError(f"PIECE payload must be at least 8 bytes, got {len(payload)}")
    piece_index, begin = struct.unpack(">II", payload[:8])
    return piece_index, begin, payload[8:]


def parse_byte_rate(spec: str | int | None) -> int | None:
    """Parse a human-readable byte rate like ``'500K'`` or ``'2M'`` into B/s."""
    if spec is None:
        return None
    if isinstance(spec, int):
        if spec <= 0:
            raise ValueError("Bandwidth limit must be positive")
        return spec

    text = spec.strip().upper()
    if not text:
        return None

    multipliers = {
        "GIB": 1024 ** 3,
        "GB": 1024 ** 3,
        "G": 1024 ** 3,
        "MIB": 1024 ** 2,
        "MB": 1024 ** 2,
        "M": 1024 ** 2,
        "KIB": 1024,
        "KB": 1024,
        "K": 1024,
        "B": 1,
    }
    for suffix, mult in multipliers.items():
        if text.endswith(suffix):
            number_part = text[:-len(suffix)].strip()
            value = int(float(number_part) * mult)
            if value <= 0:
                raise ValueError("Bandwidth limit must be positive")
            return value

    value = int(float(text))
    if value <= 0:
        raise ValueError("Bandwidth limit must be positive")
    return value


class RateLimiter:
    """Async token-bucket limiter for throttling download or upload bandwidth."""

    def __init__(self, bytes_per_second: int) -> None:
        if bytes_per_second <= 0:
            raise ValueError("bytes_per_second must be positive")
        self.rate = float(bytes_per_second)
        self.capacity = max(self.rate, float(BLOCK_SIZE))
        self.tokens = self.capacity
        self._last_refill = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self, num_bytes: int) -> None:
        """Wait if needed until ``num_bytes`` fit within the configured rate."""
        if num_bytes <= 0:
            return

        async with self._lock:
            now = time.monotonic()
            elapsed = max(0.0, now - self._last_refill)
            self._last_refill = now
            self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
            self.tokens -= num_bytes

            if self.tokens < 0:
                delay = -self.tokens / self.rate
                await asyncio.sleep(delay)
                self.tokens = 0.0
                self._last_refill = time.monotonic()
