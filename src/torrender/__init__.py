"""Torrender - A lightweight, educational BitTorrent client."""

from .bencode import BencodeError, bdecode, bencode
from .dht import DHTNode, discover_peers_via_dht, discover_peers_via_dht_async
from .downloader import (
    TorrentDownloader,
    download_from_peers_async,
    download_torrent,
    resolve_source_and_peers,
)
from .magnet import (
    MagnetError,
    MagnetLink,
    fetch_metadata_from_peers,
    is_magnet_uri,
    parse_magnet_uri,
)
from .peer import PeerConnection
from .protocol import Bitfield, MessageId, PeerMessage, RateLimiter, parse_byte_rate
from .storage import PieceStorage
from .torrent import (
    TorrentError,
    TorrentFileEntry,
    TorrentMetadata,
    build_metadata_from_info,
    load_torrent,
)
from .tracker import (
    PeerAddress,
    TrackerError,
    discover_peers,
    discover_peers_from_trackers,
    get_peers_from_tracker,
)
from .web import DashboardServer, DownloadSessionState

__all__ = [
    "BencodeError",
    "Bitfield",
    "DHTNode",
    "DashboardServer",
    "DownloadSessionState",
    "MagnetError",
    "MagnetLink",
    "MessageId",
    "PeerAddress",
    "PeerConnection",
    "PeerMessage",
    "PieceStorage",
    "RateLimiter",
    "TorrentDownloader",
    "TorrentError",
    "TorrentFileEntry",
    "TorrentMetadata",
    "TrackerError",
    "bdecode",
    "bencode",
    "build_metadata_from_info",
    "discover_peers",
    "discover_peers_from_trackers",
    "discover_peers_via_dht",
    "discover_peers_via_dht_async",
    "download_from_peers_async",
    "download_torrent",
    "fetch_metadata_from_peers",
    "get_peers_from_tracker",
    "is_magnet_uri",
    "load_torrent",
    "parse_byte_rate",
    "parse_magnet_uri",
    "resolve_source_and_peers",
]
