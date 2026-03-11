"""Synchronous single-peer BitTorrent downloader."""

import socket
import struct
import hashlib
import time
from .bencode import bdecode, bencode
from .protocol import (
    MSG_CHOKE, MSG_UNCHOKE, MSG_INTERESTED, MSG_HAVE,
    MSG_BITFIELD, MSG_REQUEST, MSG_PIECE,
    BLOCK_SIZE, PROTOCOL_STRING,
)


class BitTorrentPeer:
    """Handles communication with a single BitTorrent peer."""

    def __init__(self, ip, port, info_hash, peer_id, timeout=5):
        self.ip = ip
        self.port = port
        self.info_hash = info_hash
        self.peer_id = peer_id
        self.timeout = timeout
        self.socket = None
        self.peer_choking = True
        self.interested = False
        self.bitfield = None

    @property
    def addr(self):
        return f"{self.ip}:{self.port}"

    def connect(self):
        """Establish TCP connection to peer."""
        try:
            self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.socket.settimeout(self.timeout)
            self.socket.connect((self.ip, self.port))
            return True
        except Exception as e:
            print(f"Failed to connect to {self.addr} - {e}")
            return False

    def handshake(self):
        """
        Perform BitTorrent handshake.
        Format: <pstrlen><pstr><reserved 8 bytes><info_hash 20 bytes><peer_id 20 bytes>
        """
        pstrlen = struct.pack("B", len(PROTOCOL_STRING))
        msg = pstrlen + PROTOCOL_STRING + b'\x00' * 8 + self.info_hash + self.peer_id

        try:
            self.socket.send(msg)
            response = self._recv_exact(68)

            if response[0] != 19 or response[1:20] != PROTOCOL_STRING:
                print(f"Invalid handshake from {self.addr}")
                return False
            if response[28:48] != self.info_hash:
                print(f"Info hash mismatch from {self.addr}")
                return False

            print(f"Handshake successful with {self.addr}")
            return True
        except Exception as e:
            print(f"Handshake failed with {self.addr} - {e}")
            return False

    def _recv_exact(self, n):
        """Receive exactly n bytes from socket."""
        data = b''
        while len(data) < n:
            chunk = self.socket.recv(n - len(data))
            if not chunk:
                raise ConnectionError("Connection closed by peer")
            data += chunk
        return data

    def send_interested(self):
        """Send 'interested' message (id=2) to peer."""
        self.socket.send(struct.pack(">IB", 1, MSG_INTERESTED))
        self.interested = True
        print(f"Sent interested to {self.addr}")

    def send_request(self, piece_index, begin, length):
        """Send block request (id=6) to peer."""
        self.socket.send(struct.pack(">IBIII", 13, MSG_REQUEST, piece_index, begin, length))

    def receive_message(self):
        """Receive and parse a peer message. Returns (msg_id, payload) or (None, None)."""
        try:
            length = struct.unpack(">I", self._recv_exact(4))[0]
            if length == 0:  # keep-alive
                return None, None

            msg_id = struct.unpack("B", self._recv_exact(1))[0]
            payload = self._recv_exact(length - 1) if length > 1 else b''
            return msg_id, payload
        except socket.timeout:
            return None, None
        except Exception as e:
            print(f"Error receiving message: {e}")
            return None, None

    def handle_message(self, msg_id, payload):
        """Process a received message. Returns ('piece', index, begin, data) for piece messages."""
        if msg_id is None:
            return None

        if msg_id == MSG_CHOKE:
            self.peer_choking = True
            print(f"Peer {self.addr} choked us")
        elif msg_id == MSG_UNCHOKE:
            self.peer_choking = False
            print(f"Peer {self.addr} unchoked us")
        elif msg_id == MSG_HAVE:
            print(f"Peer has piece {struct.unpack('>I', payload)[0]}")
        elif msg_id == MSG_BITFIELD:
            self.bitfield = payload
            print(f"Received bitfield from {self.addr} ({len(payload)} bytes)")
        elif msg_id == MSG_PIECE:
            index, begin = struct.unpack(">II", payload[:8])
            return ('piece', index, begin, payload[8:])

        return None

    def has_piece(self, piece_index):
        """Check if peer has a specific piece based on its bitfield."""
        if self.bitfield is None:
            return False
        byte_index = piece_index // 8
        if byte_index >= len(self.bitfield):
            return False
        bit_index = 7 - (piece_index % 8)
        return bool((self.bitfield[byte_index] >> bit_index) & 1)

    def close(self):
        if self.socket:
            self.socket.close()


def download_piece(peer, piece_index, piece_length, piece_hash, block_size=BLOCK_SIZE):
    """Download and verify a complete piece from a connected peer. Returns bytes or None."""
    # Drain initial messages (bitfield, etc.)
    for _ in range(50):
        msg_id, payload = peer.receive_message()
        if msg_id is not None:
            peer.handle_message(msg_id, payload)

    if not peer.has_piece(piece_index):
        print(f"Peer doesn't have piece {piece_index}")
        return None

    if not peer.interested:
        peer.send_interested()

    # Wait for unchoke
    while peer.peer_choking:
        msg_id, payload = peer.receive_message()
        if msg_id is not None:
            peer.handle_message(msg_id, payload)
        time.sleep(0.1)

    print(f"Downloading piece {piece_index} ({piece_length} bytes)")

    # Request all blocks
    for begin in range(0, piece_length, block_size):
        peer.send_request(piece_index, begin, min(block_size, piece_length - begin))

    # Collect response blocks
    blocks = {}
    timeout_counter = 0
    while len(blocks) * block_size < piece_length and timeout_counter < 100:
        msg_id, payload = peer.receive_message()
        if msg_id is None:
            timeout_counter += 1
            time.sleep(0.1)
            continue

        result = peer.handle_message(msg_id, payload)
        if result and result[0] == 'piece' and result[1] == piece_index:
            blocks[result[2]] = result[3]
            timeout_counter = 0

    # Assemble and verify
    if sum(len(b) for b in blocks.values()) < piece_length:
        print(f"Failed to download complete piece {piece_index}")
        return None

    complete = b''.join(blocks[offset] for offset in sorted(blocks))
    if hashlib.sha1(complete).digest() != piece_hash:
        print(f"Piece {piece_index} hash verification failed!")
        return None

    print(f"Piece {piece_index} verified ✓")
    return complete


def _get_total_length(info):
    """Calculate total file size from torrent info dict."""
    if b'length' in info:
        return info[b'length']
    return sum(f[b'length'] for f in info[b'files'])


def download_from_peers(torrent_file_path, peers, output_file):
    """Download a complete torrent file by trying each peer sequentially."""
    with open(torrent_file_path, 'rb') as f:
        torrent_data = bdecode(f.read())

    info = torrent_data[b'info']
    info_hash = hashlib.sha1(bencode(info)).digest()
    piece_length = info[b'piece length']
    pieces_hash = info[b'pieces']
    num_pieces = len(pieces_hash) // 20
    total_length = _get_total_length(info)
    peer_id = b'-PY0001-' + b'0' * 12

    print(f"Torrent: {num_pieces} pieces, {total_length} bytes")

    downloaded = [None] * num_pieces

    for ip, port in peers:
        print(f"\nTrying peer {ip}:{port}")
        peer = BitTorrentPeer(ip, port, info_hash, peer_id)

        if not peer.connect() or not peer.handshake():
            peer.close()
            continue

        for idx in range(num_pieces):
            if downloaded[idx] is not None:
                continue

            # Last piece may be smaller
            pl = total_length - (idx * piece_length) if idx == num_pieces - 1 else piece_length
            ph = pieces_hash[idx * 20:(idx + 1) * 20]
            piece_data = download_piece(peer, idx, pl, ph)

            if piece_data:
                downloaded[idx] = piece_data
                done = sum(1 for p in downloaded if p is not None)
                print(f"Progress: {done}/{num_pieces} pieces")

        peer.close()

        if all(p is not None for p in downloaded):
            print("\nDownload complete!")
            break

    if all(p is not None for p in downloaded):
        with open(output_file, 'wb') as f:
            for piece in downloaded:
                f.write(piece)
        print(f"File saved to {output_file}")
    else:
        done = sum(1 for p in downloaded if p is not None)
        print(f"Download incomplete: {done}/{num_pieces} pieces")
