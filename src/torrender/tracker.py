"""Fetch peer list from a BitTorrent tracker."""

import urllib.parse
import urllib.request
import urllib.error
import hashlib
import os
from .bencode import bdecode, bencode
from .protocol import PEER_ID_PREFIX


def _read_torrent(path):
    """Read and decode a .torrent file, returning (decoded_dict, info_hash, total_length)."""
    with open(path, 'rb') as f:
        decoded = bdecode(f.read())

    if b'announce' not in decoded:
        raise ValueError("Torrent file missing 'announce' key")

    info = decoded[b'info']
    info_hash = hashlib.sha1(bencode(info)).digest()

    if b'length' in info:
        total_length = info[b'length']
    elif b'files' in info:
        total_length = sum(f[b'length'] for f in info[b'files'])
    else:
        raise ValueError("Invalid info dictionary: missing 'length' or 'files'")

    return decoded, info_hash, total_length


def _build_announce_url(announce_url, params):
    """Build the full tracker announce URL with properly encoded params."""
    query_parts = []
    for key, val in params.items():
        encoded_val = urllib.parse.quote(val if isinstance(val, bytes) else str(val), safe='')
        query_parts.append(f"{key}={encoded_val}")

    query_string = '&'.join(query_parts)
    separator = '&' if '?' in announce_url else '?'
    return f"{announce_url}{separator}{query_string}"


def _parse_peers(peers_data):
    """Parse peer list from tracker response (compact or dict format)."""
    if isinstance(peers_data, bytes):
        # Compact format: 6 bytes per peer (4 IP + 2 port)
        if len(peers_data) % 6 != 0:
            raise ValueError("Invalid compact peers format")
        peers = []
        for i in range(0, len(peers_data), 6):
            ip = '.'.join(map(str, peers_data[i:i + 4]))
            port = int.from_bytes(peers_data[i + 4:i + 6], 'big')
            peers.append((ip, port))
        return peers
    elif isinstance(peers_data, list):
        return [(p[b'ip'].decode('utf-8'), p[b'port']) for p in peers_data]
    else:
        raise ValueError("Unknown peers format")


def get_peers_from_tracker(torrent_file_path, port=6881, numwant=50):
    """Contact the tracker and return a list of (ip, port) tuples."""
    decoded, info_hash, left = _read_torrent(torrent_file_path)
    announce_url = decoded[b'announce'].decode('utf-8')

    # 20-byte peer_id: client prefix + random bytes
    peer_id = PEER_ID_PREFIX + os.urandom(20 - len(PEER_ID_PREFIX))

    params = {
        'info_hash': info_hash,
        'peer_id': peer_id,
        'port': port,
        'uploaded': 0,
        'downloaded': 0,
        'left': left,
        'compact': 1,
        'event': 'started',
        'numwant': numwant,
    }

    full_url = _build_announce_url(announce_url, params)
    print(f"Announce URL: {announce_url}")

    req = urllib.request.Request(full_url)
    req.add_header('User-Agent', 'Python-BitTorrent-Client/1.0')

    try:
        with urllib.request.urlopen(req, timeout=10) as response:
            tracker_data = response.read()
    except urllib.error.HTTPError as e:
        error_body = e.read().decode('utf-8', errors='ignore')
        raise ValueError(f"Tracker HTTP error: {e.code} - {error_body}")
    except urllib.error.URLError as e:
        raise ValueError(f"Tracker unreachable: {e.reason}")

    tracker_decoded = bdecode(tracker_data)

    if b'failure reason' in tracker_decoded:
        raise ValueError(f"Tracker failure: {tracker_decoded[b'failure reason'].decode()}")
    if b'peers' not in tracker_decoded:
        raise ValueError("Tracker response missing 'peers' key")

    return _parse_peers(tracker_decoded[b'peers'])
