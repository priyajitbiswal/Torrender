"""BEP 5 Distributed Hash Table (DHT / KRPC) trackerless peer discovery.

Implements iterative Kademlia-style ``get_peers`` queries over UDP so Torrender
can find swarm peers even when a ``.torrent`` or ``magnet:`` link has no
reachable tracker.
"""

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
import logging
import os
import socket

from .bencode import BencodeError, bdecode, bencode
from .tracker import PeerAddress, TrackerError, parse_compact_peers_v4

logger = logging.getLogger(__name__)

DEFAULT_BOOTSTRAP_NODES: tuple[tuple[str, int], ...] = (
    ("router.bittorrent.com", 6881),
    ("dht.transmissionbt.com", 6881),
    ("router.utorrent.com", 6881),
)


@dataclass(frozen=True, slots=True)
class DHTNode:
    """A remote DHT routing table node (20-byte Kademlia ID + UDP endpoint)."""

    node_id: bytes
    ip: str
    port: int

    @property
    def endpoint(self) -> tuple[str, int]:
        return (self.ip, self.port)


def xor_distance(id_a: bytes, id_b: bytes) -> int:
    """Compute the Kademlia XOR distance metric between two 20-byte IDs."""
    return int.from_bytes(id_a, "big") ^ int.from_bytes(id_b, "big")


def parse_compact_nodes(raw_nodes: bytes) -> list[DHTNode]:
    """Decode compact IPv4 DHT nodes (26 bytes each: 20B node_id + 4B IP + 2B port)."""
    if len(raw_nodes) % 26 != 0:
        raise ValueError(
            f"Compact DHT nodes must be a multiple of 26 bytes, got {len(raw_nodes)}"
        )

    nodes: list[DHTNode] = []
    for offset in range(0, len(raw_nodes), 26):
        node_id = raw_nodes[offset:offset + 20]
        ip = socket.inet_ntop(socket.AF_INET, raw_nodes[offset + 20:offset + 24])
        port = int.from_bytes(raw_nodes[offset + 24:offset + 26], "big")
        if port > 0:
            nodes.append(DHTNode(node_id=node_id, ip=ip, port=port))
    return nodes


def build_get_peers_query(tx_id: bytes, node_id: bytes, info_hash: bytes) -> bytes:
    """Encode a BEP 5 KRPC ``get_peers`` query packet."""
    return bencode(
        {
            b"t": tx_id,
            b"y": b"q",
            b"q": b"get_peers",
            b"a": {
                b"id": node_id,
                b"info_hash": info_hash,
            },
        }
    )


def parse_krpc_response(
    raw_packet: bytes,
) -> tuple[bytes, list[PeerAddress], list[DHTNode]]:
    """Decode a KRPC response into ``(tx_id, peers, closer_nodes)``."""
    decoded = bdecode(raw_packet)
    if not isinstance(decoded, dict) or decoded.get(b"y") != b"r":
        return b"", [], []

    tx_id = decoded.get(b"t")
    response = decoded.get(b"r")
    if not isinstance(tx_id, bytes) or not isinstance(response, dict):
        return b"", [], []

    peers: list[PeerAddress] = []
    raw_values = response.get(b"values")
    if isinstance(raw_values, list):
        for entry in raw_values:
            if isinstance(entry, bytes) and len(entry) == 6:
                try:
                    peers.extend(parse_compact_peers_v4(entry))
                except TrackerError:
                    pass

    nodes: list[DHTNode] = []
    raw_nodes = response.get(b"nodes")
    if isinstance(raw_nodes, bytes):
        try:
            nodes.extend(parse_compact_nodes(raw_nodes))
        except ValueError:
            pass

    return tx_id, peers, nodes


def _resolve_bootstrap_endpoints(
    bootstrap_nodes: Sequence[tuple[str, int]],
) -> list[tuple[str, int]]:
    """Resolve hostnames in ``bootstrap_nodes`` to IPv4 ``(ip, port)`` endpoints."""
    endpoints: list[tuple[str, int]] = []
    for host, port in bootstrap_nodes:
        try:
            infos = socket.getaddrinfo(host, port, family=socket.AF_INET, type=socket.SOCK_DGRAM)
            for _, _, _, _, sockaddr in infos:
                endpoints.append((str(sockaddr[0]), int(sockaddr[1])))
        except OSError:
            logger.debug("Could not resolve DHT bootstrap node %s:%d", host, port)
    return list(dict.fromkeys(endpoints))


def discover_peers_via_dht(
    info_hash: bytes,
    bootstrap_nodes: Sequence[tuple[str, int]] = DEFAULT_BOOTSTRAP_NODES,
    max_peers: int = 50,
    max_queries: int = 24,
    timeout: float = 1.5,
) -> list[PeerAddress]:
    """Run an iterative BEP 5 ``get_peers`` lookup and return discovered peers."""
    if len(info_hash) != 20:
        raise ValueError("info_hash must be 20 bytes")

    local_node_id = os.urandom(20)
    frontier: list[DHTNode] = [
        DHTNode(node_id=os.urandom(20), ip=ip, port=port)
        for ip, port in _resolve_bootstrap_endpoints(bootstrap_nodes)
    ]
    if not frontier:
        return []

    queried_endpoints: set[tuple[str, int]] = set()
    discovered_peers: list[PeerAddress] = []
    seen_peers: set[PeerAddress] = set()
    queries_sent = 0

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(timeout)

        while frontier and queries_sent < max_queries and len(discovered_peers) < max_peers:
            # Always query the known node closest by XOR distance to info_hash.
            frontier.sort(key=lambda node: xor_distance(node.node_id, info_hash))
            target = frontier.pop(0)
            if target.endpoint in queried_endpoints:
                continue
            queried_endpoints.add(target.endpoint)

            tx_id = os.urandom(2)
            packet = build_get_peers_query(tx_id, local_node_id, info_hash)
            queries_sent += 1

            try:
                sock.sendto(packet, target.endpoint)
                raw_reply, _ = sock.recvfrom(65535)
                rx_tx_id, peers, closer_nodes = parse_krpc_response(raw_reply)
            except (OSError, TimeoutError, BencodeError):
                continue

            if rx_tx_id != tx_id:
                continue

            for peer in peers:
                if peer not in seen_peers:
                    seen_peers.add(peer)
                    discovered_peers.append(peer)

            for node in closer_nodes:
                if node.endpoint not in queried_endpoints:
                    frontier.append(node)

    logger.info("DHT lookup discovered %d peers (%d queries)", len(discovered_peers), queries_sent)
    return discovered_peers


async def discover_peers_via_dht_async(
    info_hash: bytes,
    bootstrap_nodes: Sequence[tuple[str, int]] = DEFAULT_BOOTSTRAP_NODES,
    max_peers: int = 50,
    max_queries: int = 24,
    timeout: float = 1.5,
) -> list[PeerAddress]:
    """Async wrapper running ``discover_peers_via_dht`` in a worker thread."""
    return await asyncio.to_thread(
        discover_peers_via_dht,
        info_hash,
        bootstrap_nodes,
        max_peers,
        max_queries,
        timeout,
    )
