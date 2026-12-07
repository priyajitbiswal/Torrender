"""Magnet link parser and BEP 9 ``ut_metadata`` exchange.

Supports ``magnet:?xt=urn:btih:...`` URIs (40-char hex or 32-char base32 info
hashes) and downloads the ``info`` dictionary directly from peers supporting
BEP 10 + BEP 9 when no ``.torrent`` file is available.
"""

import asyncio
import base64
from collections.abc import Sequence
from dataclasses import dataclass
import hashlib
import logging
import math
import urllib.parse

from .bencode import BencodeError, bdecode, bencode
from .peer import PeerConnection
from .protocol import encode_extended_message, generate_peer_id
from .torrent import TorrentError, TorrentMetadata, build_metadata_from_info
from .tracker import PeerAddress

logger = logging.getLogger(__name__)

# BEP 9 splits metadata into 16 KiB pieces.
METADATA_PIECE_SIZE = 16 * 1024
UT_METADATA_REQUEST = 0
UT_METADATA_DATA = 1
UT_METADATA_REJECT = 2


class MagnetError(ValueError):
    """Raised when a magnet URI is malformed or metadata exchange fails."""


@dataclass(frozen=True, slots=True)
class MagnetLink:
    """Parsed fields from a ``magnet:?`` URI."""

    info_hash: bytes
    display_name: str | None
    trackers: tuple[str, ...]


def is_magnet_uri(value: str) -> bool:
    """Return True if ``value`` looks like a BitTorrent magnet link."""
    return value.strip().lower().startswith("magnet:?")


def _decode_btih_hash(raw_hash: str) -> bytes:
    """Decode a 40-char hex or 32-char base32 BitTorrent info_hash."""
    candidate = raw_hash.strip()
    if len(candidate) == 40:
        try:
            return bytes.fromhex(candidate)
        except ValueError as exc:
            raise MagnetError(f"Invalid hex info_hash in magnet URI: {raw_hash!r}") from exc

    if len(candidate) == 32:
        try:
            decoded = base64.b32decode(candidate.upper())
            if len(decoded) == 20:
                return decoded
        except Exception as exc:
            raise MagnetError(f"Invalid base32 info_hash in magnet URI: {raw_hash!r}") from exc

    raise MagnetError(
        f"Unsupported btih length ({len(candidate)} chars); expected 40 hex or 32 base32"
    )


def parse_magnet_uri(uri: str) -> MagnetLink:
    """Parse a ``magnet:?xt=urn:btih:...`` URI into a ``MagnetLink``."""
    if not is_magnet_uri(uri):
        raise MagnetError("URI must start with 'magnet:?'")

    parsed = urllib.parse.urlparse(uri.strip())
    params = urllib.parse.parse_qs(parsed.query)

    info_hash: bytes | None = None
    for xt in params.get("xt", []):
        lower = xt.lower()
        if lower.startswith("urn:btih:"):
            info_hash = _decode_btih_hash(xt[9:])
            break

    if info_hash is None:
        raise MagnetError("Magnet URI is missing 'xt=urn:btih:<info_hash>'")

    names = params.get("dn", [])
    display_name = names[0] if names else None
    trackers = tuple(dict.fromkeys(params.get("tr", [])))

    return MagnetLink(
        info_hash=info_hash,
        display_name=display_name,
        trackers=trackers,
    )


async def fetch_metadata_from_peer(
    address: PeerAddress,
    info_hash: bytes,
    peer_id: bytes,
    timeout: float = 8.0,
) -> dict[bytes, object] | None:
    """Connect to one peer and fetch + SHA-1 verify the torrent ``info`` dictionary."""
    peer = PeerConnection(
        address=address,
        info_hash=info_hash,
        peer_id=peer_id,
        num_pieces=1,
        timeout=timeout,
    )

    if not await peer.connect() or not await peer.handshake():
        await peer.close()
        return None

    try:
        await peer.read_initial_messages(duration=1.5)
        remote_meta_id = peer.remote_extensions.get(b"ut_metadata")
        metadata_size = peer.remote_metadata_size
        if remote_meta_id is None or metadata_size is None or metadata_size <= 0:
            return None

        num_chunks = math.ceil(metadata_size / METADATA_PIECE_SIZE)
        for chunk_idx in range(num_chunks):
            req_body = bencode({b"msg_type": UT_METADATA_REQUEST, b"piece": chunk_idx})
            await peer._send_bytes(encode_extended_message(remote_meta_id, req_body))

        chunks: dict[int, bytes] = {}
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout

        while len(chunks) < num_chunks and loop.time() < deadline:
            while peer.metadata_messages:
                header, raw_chunk = peer.metadata_messages.pop(0)
                msg_type = header.get(b"msg_type")
                piece_idx = header.get(b"piece")
                if msg_type == UT_METADATA_REJECT:
                    return None
                if (
                    msg_type == UT_METADATA_DATA
                    and isinstance(piece_idx, int)
                    and 0 <= piece_idx < num_chunks
                ):
                    chunks[piece_idx] = raw_chunk

            if len(chunks) >= num_chunks:
                break

            remaining = max(0.05, deadline - loop.time())
            message = await peer.receive_message(timeout=min(remaining, 1.0))
            if message is None:
                if not peer.connected:
                    break
                continue
            peer.apply_state_message(message)

        if len(chunks) != num_chunks:
            return None

        raw_info_bytes = b"".join(chunks[idx] for idx in range(num_chunks))[:metadata_size]
        if hashlib.sha1(raw_info_bytes).digest() != info_hash:
            logger.warning("Metadata from %s failed info_hash verification", address)
            return None

        decoded = bdecode(raw_info_bytes)
        return decoded if isinstance(decoded, dict) else None
    except (OSError, BencodeError):
        return None
    finally:
        await peer.close()


async def fetch_metadata_from_peers(
    magnet: MagnetLink,
    peers: Sequence[PeerAddress],
    peer_id: bytes | None = None,
    timeout: float = 8.0,
) -> TorrentMetadata:
    """Try ``peers`` until one supplies verified BEP 9 metadata for ``magnet``."""
    effective_peer_id = peer_id or generate_peer_id()
    for address in peers[:20]:
        raw_info = await fetch_metadata_from_peer(
            address=address,
            info_hash=magnet.info_hash,
            peer_id=effective_peer_id,
            timeout=timeout,
        )
        if raw_info is not None:
            try:
                announce = magnet.trackers[0] if magnet.trackers else None
                return build_metadata_from_info(
                    raw_info=raw_info,  # type: ignore[arg-type]
                    announce=announce,
                    announce_list=magnet.trackers,
                )
            except TorrentError as exc:
                logger.debug("Invalid metadata from %s: %s", address, exc)

    raise MagnetError("Could not fetch torrent metadata from any peer")
