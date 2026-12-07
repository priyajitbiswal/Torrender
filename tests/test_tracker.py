"""Unit tests for tracker announce URL construction, HTTP/UDP protocols, and peer parsing."""

import hashlib
from pathlib import Path
import socket
import struct
import tempfile
import threading
import unittest

from torrender.bencode import bencode
from torrender.torrent import load_torrent
from torrender.tracker import (
    UDP_ACTION_ANNOUNCE,
    UDP_ACTION_CONNECT,
    UDP_PROTOCOL_ID,
    PeerAddress,
    TrackerError,
    announce_to_tracker,
    build_announce_url,
    parse_compact_peers_v4,
    parse_compact_peers_v6,
    parse_tracker_peers,
)


class TestTracker(unittest.TestCase):
    """Verify URL encoding, UDP BEP 15 announce, and IPv4/IPv6 peer decoding."""

    def test_build_announce_url_encodes_binary_bytes(self) -> None:
        url = build_announce_url(
            "https://tracker.example.com/announce?passkey=abc",
            {"info_hash": b"\x00\xff ", "port": 6881},
        )
        self.assertIn("announce?passkey=abc&info_hash=%00%FF%20&port=6881", url)

    def test_parse_compact_v4_and_v6_peers(self) -> None:
        raw_v4 = socket.inet_aton("127.0.0.1") + (6881).to_bytes(2, "big")
        self.assertEqual(parse_compact_peers_v4(raw_v4), [PeerAddress("127.0.0.1", 6881)])

        raw_v6 = socket.inet_pton(socket.AF_INET6, "2001:db8::1") + (51413).to_bytes(2, "big")
        self.assertEqual(parse_compact_peers_v6(raw_v6), [PeerAddress("2001:db8::1", 51413)])

    def test_parse_tracker_peers_combines_and_deduplicates(self) -> None:
        raw_v4 = (
            socket.inet_aton("10.0.0.1") + (6881).to_bytes(2, "big")
            + socket.inet_aton("10.0.0.1") + (6881).to_bytes(2, "big")
        )
        raw_v6 = socket.inet_pton(socket.AF_INET6, "::1") + (6882).to_bytes(2, "big")

        peers = parse_tracker_peers({b"peers": raw_v4, b"peers6": raw_v6})
        self.assertEqual(
            peers,
            [PeerAddress("10.0.0.1", 6881), PeerAddress("::1", 6882)],
        )

    def test_rejects_bad_compact_length(self) -> None:
        with self.assertRaises(TrackerError):
            parse_compact_peers_v4(b"\x01\x02\x03")
        with self.assertRaises(TrackerError):
            parse_compact_peers_v6(b"\x01\x02")

    def test_udp_tracker_bep15_announce(self) -> None:
        expected_peers = socket.inet_aton("192.0.2.10") + (51413).to_bytes(2, "big")
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

        def serve_udp_once() -> None:
            with sock:
                conn_req, addr = sock.recvfrom(1024)
                proto_id, action, tx_id = struct.unpack(">QII", conn_req[:16])
                if proto_id == UDP_PROTOCOL_ID and action == UDP_ACTION_CONNECT:
                    conn_id = 0x123456789ABCDEF0
                    sock.sendto(struct.pack(">IIQ", UDP_ACTION_CONNECT, tx_id, conn_id), addr)

                ann_req, addr = sock.recvfrom(1024)
                _, action, tx_id = struct.unpack(">QII", ann_req[:16])
                if action == UDP_ACTION_ANNOUNCE:
                    header = struct.pack(">IIIII", UDP_ACTION_ANNOUNCE, tx_id, 1800, 2, 5)
                    sock.sendto(header + expected_peers, addr)

        thread = threading.Thread(target=serve_udp_once, daemon=True)
        thread.start()

        with tempfile.TemporaryDirectory() as tmp_dir:
            torrent_path = Path(tmp_dir) / "udp.torrent"
            torrent_path.write_bytes(
                bencode(
                    {
                        b"announce": f"udp://127.0.0.1:{port}/announce".encode("ascii"),
                        b"info": {
                            b"name": b"udp.bin",
                            b"piece length": 8,
                            b"pieces": hashlib.sha1(b"12345678").digest(),
                            b"length": 8,
                        },
                    }
                )
            )
            meta = load_torrent(torrent_path)
            peers = announce_to_tracker(
                tracker_url=f"udp://127.0.0.1:{port}/announce",
                metadata=meta,
                peer_id=b"-PY0001-000000000000",
                timeout=2.0,
            )
            self.assertEqual(peers, [PeerAddress("192.0.2.10", 51413)])

        thread.join(timeout=2.0)


if __name__ == "__main__":
    unittest.main()
