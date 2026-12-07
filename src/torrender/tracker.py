"""HTTP, HTTPS, and UDP (BEP 15) BitTorrent tracker client."""

from collections.abc import Sequence
from dataclasses import dataclass
import logging
from pathlib import Path
import random
import socket
import struct
import urllib.error
import urllib.parse
import urllib.request

from .bencode import BencodeError, BencodeValue, bdecode
from .protocol import generate_peer_id
from .torrent import TorrentMetadata, load_torrent

logger = logging.getLogger(__name__)

# BEP 15 UDP tracker constants
UDP_PROTOCOL_ID = 0x41727101980
UDP_ACTION_CONNECT = 0
UDP_ACTION_ANNOUNCE = 1
UDP_ACTION_ERROR = 3
UDP_EVENT_STARTED = 2


class TrackerError(RuntimeError):
    """Raised when peer discovery via trackers fails."""


@dataclass(frozen=True, slots=True)
class PeerAddress:
    """Network endpoint (IP address and TCP port) of a BitTorrent peer."""

    ip: str
    port: int

    def __str__(self) -> str:
        if ":" in self.ip:
            return f"[{self.ip}]:{self.port}"
        return f"{self.ip}:{self.port}"


def build_announce_url(
    announce_url: str,
    params: dict[str, bytes | int | str],
) -> str:
    """Append properly URL-encoded tracker query parameters to ``announce_url``.

    ``info_hash`` and ``peer_id`` are raw 20-byte binary strings, so every
    non-unreserved byte must be percent-encoded (``safe=""``).
    """
    query_parts: list[str] = []
    for key, value in params.items():
        raw_value = value if isinstance(value, bytes) else str(value)
        encoded_value = urllib.parse.quote(raw_value, safe="")
        query_parts.append(f"{key}={encoded_value}")

    separator = "&" if "?" in announce_url else "?"
    return f"{announce_url}{separator}{'&'.join(query_parts)}"


def parse_compact_peers_v4(raw_peers: bytes) -> list[PeerAddress]:
    """Decode compact IPv4 peer bytes (6 bytes per peer: 4-byte IP + 2-byte port)."""
    if len(raw_peers) % 6 != 0:
        raise TrackerError(
            f"Compact IPv4 peers length must be a multiple of 6, got {len(raw_peers)}"
        )

    peers: list[PeerAddress] = []
    for offset in range(0, len(raw_peers), 6):
        ip = socket.inet_ntop(socket.AF_INET, raw_peers[offset:offset + 4])
        port = int.from_bytes(raw_peers[offset + 4:offset + 6], "big")
        if port > 0:
            peers.append(PeerAddress(ip=ip, port=port))
    return peers


def parse_compact_peers_v6(raw_peers: bytes) -> list[PeerAddress]:
    """Decode compact IPv6 peer bytes (18 bytes per peer: 16-byte IP + 2-byte port)."""
    if len(raw_peers) % 18 != 0:
        raise TrackerError(
            f"Compact IPv6 peers length must be a multiple of 18, got {len(raw_peers)}"
        )

    peers: list[PeerAddress] = []
    for offset in range(0, len(raw_peers), 18):
        ip = socket.inet_ntop(socket.AF_INET6, raw_peers[offset:offset + 16])
        port = int.from_bytes(raw_peers[offset + 16:offset + 18], "big")
        if port > 0:
            peers.append(PeerAddress(ip=ip, port=port))
    return peers


def _parse_dict_peers(raw_list: list[BencodeValue]) -> list[PeerAddress]:
    """Decode dictionary-style peer lists (``[{'ip': ..., 'port': ...}]``)."""
    peers: list[PeerAddress] = []
    for item in raw_list:
        if not isinstance(item, dict):
            continue
        raw_ip = item.get(b"ip")
        raw_port = item.get(b"port")
        if isinstance(raw_ip, bytes) and isinstance(raw_port, int) and raw_port > 0:
            peers.append(PeerAddress(ip=raw_ip.decode("utf-8"), port=raw_port))
    return peers


def parse_tracker_peers(response: dict[bytes, BencodeValue]) -> list[PeerAddress]:
    """Extract unique IPv4 and IPv6 peers from a decoded tracker response."""
    discovered: list[PeerAddress] = []

    raw_peers = response.get(b"peers")
    if isinstance(raw_peers, bytes):
        discovered.extend(parse_compact_peers_v4(raw_peers))
    elif isinstance(raw_peers, list):
        discovered.extend(_parse_dict_peers(raw_peers))
    elif raw_peers is not None:
        raise TrackerError(f"Unsupported 'peers' format: {type(raw_peers).__name__}")

    raw_peers6 = response.get(b"peers6")
    if isinstance(raw_peers6, bytes):
        discovered.extend(parse_compact_peers_v6(raw_peers6))

    # Deduplicate while preserving the order returned by the tracker.
    return list(dict.fromkeys(discovered))


def _announce_http(
    tracker_url: str,
    info_hash: bytes,
    total_length: int,
    peer_id: bytes,
    port: int,
    numwant: int,
    timeout: float,
) -> list[PeerAddress]:
    """Send an HTTP/HTTPS announce request to one tracker and return its peers."""
    params: dict[str, bytes | int | str] = {
        "info_hash": info_hash,
        "peer_id": peer_id,
        "port": port,
        "uploaded": 0,
        "downloaded": 0,
        "left": total_length,
        "compact": 1,
        "event": "started",
        "numwant": numwant,
    }

    full_url = build_announce_url(tracker_url, params)
    request = urllib.request.Request(
        full_url,
        headers={"User-Agent": "Torrender/0.2.0 (Python)"},
    )

    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw_body = response.read()
    except urllib.error.HTTPError as exc:
        body_preview = exc.read().decode("utf-8", errors="ignore").strip()
        raise TrackerError(
            f"HTTP {exc.code} from {tracker_url}: {body_preview}"
        ) from exc
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise TrackerError(f"Could not reach {tracker_url}: {exc}") from exc

    try:
        decoded = bdecode(raw_body)
    except BencodeError as exc:
        raise TrackerError(f"Invalid bencode from {tracker_url}: {exc}") from exc

    if not isinstance(decoded, dict):
        raise TrackerError(f"Tracker response from {tracker_url} is not a dictionary")

    if b"failure reason" in decoded:
        reason = decoded[b"failure reason"]
        reason_text = (
            reason.decode("utf-8", errors="replace")
            if isinstance(reason, bytes)
            else str(reason)
        )
        raise TrackerError(f"Tracker rejected announce: {reason_text}")

    if b"peers" not in decoded and b"peers6" not in decoded:
        raise TrackerError(f"Tracker response from {tracker_url} omitted peers")

    return parse_tracker_peers(decoded)


def _announce_udp(
    tracker_url: str,
    info_hash: bytes,
    total_length: int,
    peer_id: bytes,
    port: int,
    numwant: int,
    timeout: float,
) -> list[PeerAddress]:
    """Send a BEP 15 UDP tracker connect + announce handshake."""
    parsed = urllib.parse.urlparse(tracker_url)
    host = parsed.hostname
    udp_port = parsed.port or 80
    if not host:
        raise TrackerError(f"Invalid UDP tracker URL: {tracker_url}")

    try:
        addr_info = socket.getaddrinfo(host, udp_port, type=socket.SOCK_DGRAM)
    except OSError as exc:
        raise TrackerError(f"Could not resolve UDP tracker {tracker_url}: {exc}") from exc

    last_error: Exception | None = None
    for family, socktype, proto, _, sockaddr in addr_info:
        try:
            with socket.socket(family, socktype, proto) as sock:
                sock.settimeout(timeout)

                # Step 1: Send 16-byte connect request.
                tx_id = random.getrandbits(32)
                connect_req = struct.pack(">QII", UDP_PROTOCOL_ID, UDP_ACTION_CONNECT, tx_id)
                sock.sendto(connect_req, sockaddr)

                connect_resp, _ = sock.recvfrom(1024)
                if len(connect_resp) < 16:
                    raise TrackerError("Short UDP connect response")

                action, rx_tx_id, connection_id = struct.unpack(">IIQ", connect_resp[:16])
                if rx_tx_id != tx_id or action != UDP_ACTION_CONNECT:
                    raise TrackerError("Invalid UDP connect response")

                # Step 2: Send 98-byte announce request.
                tx_id = random.getrandbits(32)
                key = random.getrandbits(32)
                announce_req = struct.pack(
                    ">QII20s20sQQQIIIiH",
                    connection_id,
                    UDP_ACTION_ANNOUNCE,
                    tx_id,
                    info_hash,
                    peer_id,
                    0,  # downloaded
                    total_length,  # left
                    0,  # uploaded
                    UDP_EVENT_STARTED,
                    0,  # IP address (0 = let tracker use sender IP)
                    key,
                    numwant,
                    port,
                )
                sock.sendto(announce_req, sockaddr)

                announce_resp, _ = sock.recvfrom(65535)
                if len(announce_resp) < 8:
                    raise TrackerError("Short UDP announce response")

                action, rx_tx_id = struct.unpack(">II", announce_resp[:8])
                if rx_tx_id != tx_id:
                    raise TrackerError("Mismatched UDP transaction ID")
                if action == UDP_ACTION_ERROR:
                    msg = announce_resp[8:].decode("utf-8", errors="replace")
                    raise TrackerError(f"UDP tracker error: {msg}")
                if action != UDP_ACTION_ANNOUNCE or len(announce_resp) < 20:
                    raise TrackerError("Invalid UDP announce response")

                peers_blob = announce_resp[20:]
                if family == socket.AF_INET6:
                    return parse_compact_peers_v6(peers_blob)
                return parse_compact_peers_v4(peers_blob)
        except (OSError, TimeoutError, TrackerError) as exc:
            last_error = exc

    raise TrackerError(f"UDP tracker {tracker_url} failed: {last_error}")


def announce_info_hash(
    tracker_url: str,
    info_hash: bytes,
    total_length: int,
    peer_id: bytes,
    port: int = 6881,
    numwant: int = 50,
    timeout: float = 10.0,
) -> list[PeerAddress]:
    """Announce a raw ``info_hash`` to one HTTP, HTTPS, or UDP tracker."""
    scheme = urllib.parse.urlparse(tracker_url).scheme.lower()
    if scheme in {"http", "https"}:
        return _announce_http(tracker_url, info_hash, total_length, peer_id, port, numwant, timeout)
    if scheme == "udp":
        return _announce_udp(tracker_url, info_hash, total_length, peer_id, port, numwant, timeout)
    raise TrackerError(f"Unsupported tracker protocol '{scheme}' in {tracker_url}")


def announce_to_tracker(
    tracker_url: str,
    metadata: TorrentMetadata,
    peer_id: bytes,
    port: int = 6881,
    numwant: int = 50,
    timeout: float = 10.0,
) -> list[PeerAddress]:
    """Send an announce request to one HTTP, HTTPS, or UDP tracker."""
    return announce_info_hash(
        tracker_url=tracker_url,
        info_hash=metadata.info_hash,
        total_length=metadata.total_length,
        peer_id=peer_id,
        port=port,
        numwant=numwant,
        timeout=timeout,
    )


def discover_peers_from_trackers(
    trackers: Sequence[str],
    info_hash: bytes,
    total_length: int = 0,
    peer_id: bytes | None = None,
    port: int = 6881,
    numwant: int = 50,
    timeout: float = 10.0,
) -> list[PeerAddress]:
    """Query a sequence of tracker URLs until peers are found."""
    effective_peer_id = peer_id or generate_peer_id()
    all_peers: list[PeerAddress] = []
    errors: list[str] = []

    for tracker_url in trackers:
        logger.info("Announcing to tracker: %s", tracker_url)
        try:
            peers = announce_info_hash(
                tracker_url=tracker_url,
                info_hash=info_hash,
                total_length=total_length,
                peer_id=effective_peer_id,
                port=port,
                numwant=numwant,
                timeout=timeout,
            )
            logger.info("Received %d peers from %s", len(peers), tracker_url)
            all_peers.extend(peers)
            if all_peers:
                break
        except TrackerError as exc:
            logger.warning("Tracker failed (%s): %s", tracker_url, exc)
            errors.append(str(exc))

    if not all_peers and errors:
        raise TrackerError("; ".join(errors))

    return list(dict.fromkeys(all_peers))


def discover_peers(
    metadata: TorrentMetadata,
    peer_id: bytes | None = None,
    port: int = 6881,
    numwant: int = 50,
    timeout: float = 10.0,
) -> list[PeerAddress]:
    """Query trackers in ``metadata`` until peers are found, falling back across tiers."""
    return discover_peers_from_trackers(
        trackers=metadata.trackers,
        info_hash=metadata.info_hash,
        total_length=metadata.total_length,
        peer_id=peer_id,
        port=port,
        numwant=numwant,
        timeout=timeout,
    )


def get_peers_from_tracker(
    torrent_file_path: str | Path,
    port: int = 6881,
    numwant: int = 50,
) -> list[tuple[str, int]]:
    """Convenience helper that loads a ``.torrent`` file and returns ``(ip, port)`` pairs."""
    metadata = load_torrent(torrent_file_path)
    peers = discover_peers(metadata, port=port, numwant=numwant)
    return [(peer.ip, peer.port) for peer in peers]
