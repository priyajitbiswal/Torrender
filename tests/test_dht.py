"""Unit tests for BEP 5 DHT (KRPC) peer discovery."""

import hashlib
import os
import socket
import threading
import unittest

from torrender.bencode import bdecode, bencode
from torrender.dht import (
    build_get_peers_query,
    discover_peers_via_dht,
    parse_compact_nodes,
    parse_krpc_response,
    xor_distance,
)
from torrender.tracker import PeerAddress


class TestDHTDiscovery(unittest.TestCase):
    """Verify KRPC encoding/decoding, XOR distance, and 2-hop iterative lookup."""

    def test_xor_distance_and_compact_nodes(self) -> None:
        id_a = b"\x00" * 19 + b"\x01"
        id_b = b"\x00" * 19 + b"\x03"
        self.assertEqual(xor_distance(id_a, id_b), 2)

        raw_node = (b"\x11" * 20) + socket.inet_aton("127.0.0.1") + (6881).to_bytes(2, "big")
        nodes = parse_compact_nodes(raw_node)
        self.assertEqual(len(nodes), 1)
        self.assertEqual(nodes[0].ip, "127.0.0.1")
        self.assertEqual(nodes[0].port, 6881)

    def test_query_and_response_round_trip(self) -> None:
        info_hash = hashlib.sha1(b"dht-test").digest()
        node_id = b"\x22" * 20
        query = build_get_peers_query(b"aa", node_id, info_hash)
        decoded_q = bdecode(query)
        self.assertEqual(decoded_q[b"q"], b"get_peers")

        compact_peer = socket.inet_aton("203.0.113.5") + (51413).to_bytes(2, "big")
        reply = bencode(
            {
                b"t": b"aa",
                b"y": b"r",
                b"r": {b"id": node_id, b"values": [compact_peer]},
            }
        )
        tx_id, peers, nodes = parse_krpc_response(reply)
        self.assertEqual(tx_id, b"aa")
        self.assertEqual(peers, [PeerAddress("203.0.113.5", 51413)])
        self.assertEqual(nodes, [])

    def test_two_hop_iterative_dht_lookup(self) -> None:
        info_hash = hashlib.sha1(b"dht-lookup-target").digest()
        node1_id = os.urandom(20)
        node2_id = info_hash[:-1] + b"\xff"  # Very close to target info_hash

        sock1 = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock1.bind(("127.0.0.1", 0))
        port1 = sock1.getsockname()[1]

        sock2 = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock2.bind(("127.0.0.1", 0))
        port2 = sock2.getsockname()[1]

        def run_node1() -> None:
            with sock1:
                req, addr = sock1.recvfrom(4096)
                q = bdecode(req)
                compact_node2 = node2_id + socket.inet_aton("127.0.0.1") + port2.to_bytes(2, "big")
                resp = bencode(
                    {
                        b"t": q[b"t"],
                        b"y": b"r",
                        b"r": {b"id": node1_id, b"nodes": compact_node2},
                    }
                )
                sock1.sendto(resp, addr)

        def run_node2() -> None:
            with sock2:
                req, addr = sock2.recvfrom(4096)
                q = bdecode(req)
                peer_bytes = socket.inet_aton("198.51.100.7") + (6881).to_bytes(2, "big")
                resp = bencode(
                    {
                        b"t": q[b"t"],
                        b"y": b"r",
                        b"r": {b"id": node2_id, b"values": [peer_bytes]},
                    }
                )
                sock2.sendto(resp, addr)

        t1 = threading.Thread(target=run_node1, daemon=True)
        t2 = threading.Thread(target=run_node2, daemon=True)
        t1.start()
        t2.start()

        peers = discover_peers_via_dht(
            info_hash=info_hash,
            bootstrap_nodes=[("127.0.0.1", port1)],
            timeout=2.0,
        )
        t1.join(timeout=2.0)
        t2.join(timeout=2.0)

        self.assertEqual(peers, [PeerAddress("198.51.100.7", 6881)])


if __name__ == "__main__":
    unittest.main()
