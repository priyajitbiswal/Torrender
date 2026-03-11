"""Asynchronous multi-peer BitTorrent downloader using asyncio."""

import asyncio
import struct
import hashlib
from .bencode import bdecode, bencode
from .protocol import (
    MSG_CHOKE, MSG_UNCHOKE, MSG_INTERESTED,
    MSG_BITFIELD, MSG_REQUEST, MSG_PIECE,
    BLOCK_SIZE, PROTOCOL_STRING,
)


class AsyncBitTorrentPeer:
    """Handles async communication with a single BitTorrent peer."""

    def __init__(self, ip, port, info_hash, peer_id, timeout=10):
        self.ip = ip
        self.port = port
        self.info_hash = info_hash
        self.peer_id = peer_id
        self.timeout = timeout
        self.reader = None
        self.writer = None
        self.peer_choking = True
        self.interested = False
        self.bitfield = None
        self.connected = False

    @property
    def addr(self):
        return f"{self.ip}:{self.port}"

    async def connect(self):
        """Establish TCP connection to peer."""
        try:
            self.reader, self.writer = await asyncio.wait_for(
                asyncio.open_connection(self.ip, self.port),
                timeout=self.timeout
            )
            self.connected = True
            return True
        except Exception as e:
            print(f"Failed to connect to {self.addr} - {e}")
            return False

    async def handshake(self):
        """Perform BitTorrent protocol handshake."""
        pstrlen = struct.pack("B", len(PROTOCOL_STRING))
        msg = pstrlen + PROTOCOL_STRING + b'\x00' * 8 + self.info_hash + self.peer_id

        try:
            self.writer.write(msg)
            await self.writer.drain()

            response = await asyncio.wait_for(
                self.reader.readexactly(68), timeout=self.timeout
            )

            if response[0] != 19 or response[1:20] != PROTOCOL_STRING:
                print(f"Invalid handshake from {self.addr}")
                return False
            if response[28:48] != self.info_hash:
                print(f"Info hash mismatch from {self.addr}")
                return False

            print(f"✓ Handshake with {self.addr}")
            return True
        except Exception as e:
            print(f"Handshake failed with {self.addr} - {e}")
            return False

    async def _send(self, data):
        """Write data and flush."""
        self.writer.write(data)
        await self.writer.drain()

    async def send_interested(self):
        await self._send(struct.pack(">IB", 1, MSG_INTERESTED))
        self.interested = True

    async def send_request(self, piece_index, begin, length):
        await self._send(struct.pack(">IBIII", 13, MSG_REQUEST, piece_index, begin, length))

    async def receive_message(self):
        """Receive and parse a peer message. Returns (msg_id, payload) or (None, None)."""
        try:
            length_data = await asyncio.wait_for(
                self.reader.readexactly(4), timeout=self.timeout
            )
            length = struct.unpack(">I", length_data)[0]
            if length == 0:  # keep-alive
                return None, None

            msg_data = await asyncio.wait_for(
                self.reader.readexactly(length), timeout=self.timeout
            )
            return msg_data[0], (msg_data[1:] if length > 1 else b'')
        except (asyncio.TimeoutError, Exception):
            return None, None

    def handle_message(self, msg_id, payload):
        """Process a received message. Returns ('piece', index, begin, data) for piece messages."""
        if msg_id is None:
            return None

        if msg_id == MSG_CHOKE:
            self.peer_choking = True
        elif msg_id == MSG_UNCHOKE:
            self.peer_choking = False
            print(f"✓ {self.addr} unchoked us")
        elif msg_id == MSG_BITFIELD:
            self.bitfield = payload
            print(f"✓ Bitfield from {self.addr}")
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

    async def close(self):
        if self.writer:
            try:
                self.writer.close()
                await self.writer.wait_closed()
            except (ConnectionError, OSError):
                pass  # Connection already dead
        self.connected = False


async def download_piece_from_peer(peer, piece_index, piece_length, block_size=BLOCK_SIZE):
    """Download a single piece from a peer. Returns {offset: data} dict or None."""
    if not peer.has_piece(piece_index):
        return None

    if not peer.interested:
        await peer.send_interested()

    # Wait for unchoke (5 second timeout)
    wait_time = 0
    while peer.peer_choking and wait_time < 5:
        msg_id, payload = await peer.receive_message()
        if msg_id is not None:
            peer.handle_message(msg_id, payload)
        await asyncio.sleep(0.1)
        wait_time += 0.1

    if peer.peer_choking:
        return None

    # Request all blocks for this piece
    blocks_needed = []
    for begin in range(0, piece_length, block_size):
        length = min(block_size, piece_length - begin)
        blocks_needed.append((begin, length))
        await peer.send_request(piece_index, begin, length)

    # Collect blocks
    blocks = {}
    timeout_counter = 0
    while len(blocks) < len(blocks_needed) and timeout_counter < 100:
        msg_id, payload = await peer.receive_message()
        if msg_id is None:
            timeout_counter += 1
            await asyncio.sleep(0.1)
            continue

        result = peer.handle_message(msg_id, payload)
        if result and result[0] == 'piece' and result[1] == piece_index:
            blocks[result[2]] = result[3]
            timeout_counter = 0

    return blocks if len(blocks) >= len(blocks_needed) else None


class TorrentDownloader:
    """Manages concurrent downloading from multiple peers."""

    def __init__(self, torrent_file_path, peers, max_peers=5):
        self.peers = peers
        self.max_peers = max_peers

        with open(torrent_file_path, 'rb') as f:
            torrent_data = bdecode(f.read())

        self.info = torrent_data[b'info']
        self.info_hash = hashlib.sha1(bencode(self.info)).digest()
        self.piece_length = self.info[b'piece length']
        self.pieces_hash = self.info[b'pieces']
        self.num_pieces = len(self.pieces_hash) // 20
        self.total_length = (
            self.info[b'length'] if b'length' in self.info
            else sum(f[b'length'] for f in self.info[b'files'])
        )
        self.peer_id = b'-PY0001-' + b'0' * 12

        # Concurrency-safe piece tracking
        self.downloaded_pieces = {}
        self.piece_locks = {i: asyncio.Lock() for i in range(self.num_pieces)}
        self.pieces_in_progress = set()
        self.connected_peers = []

        print(f"Torrent: {self.num_pieces} pieces, {self.total_length} bytes")

    def get_piece_length(self, idx):
        if idx == self.num_pieces - 1:
            return self.total_length - (idx * self.piece_length)
        return self.piece_length

    def get_piece_hash(self, idx):
        return self.pieces_hash[idx * 20:(idx + 1) * 20]

    def verify_piece(self, idx, data):
        return hashlib.sha1(data).digest() == self.get_piece_hash(idx)

    async def _claim_piece(self, peer):
        """Find and claim the next available piece this peer has. Returns index or None."""
        for i in range(self.num_pieces):
            if i in self.downloaded_pieces or i in self.pieces_in_progress or not peer.has_piece(i):
                continue
            async with self.piece_locks[i]:
                if i not in self.pieces_in_progress:
                    self.pieces_in_progress.add(i)
                    return i
        return None

    async def _release_piece(self, idx):
        """Release a piece back to available pool (failed download or verification)."""
        async with self.piece_locks[idx]:
            self.pieces_in_progress.discard(idx)

    async def peer_worker(self, ip, port):
        """Worker coroutine: connect to one peer and download pieces from it."""
        peer = AsyncBitTorrentPeer(ip, port, self.info_hash, self.peer_id)

        if not await peer.connect() or not await peer.handshake():
            await peer.close()
            return

        # Wait for bitfield
        for _ in range(10):
            msg_id, payload = await peer.receive_message()
            if msg_id is not None:
                peer.handle_message(msg_id, payload)
            if peer.bitfield is not None:
                break
            await asyncio.sleep(0.1)

        self.connected_peers.append(peer)

        try:
            while len(self.downloaded_pieces) < self.num_pieces:
                piece_idx = await self._claim_piece(peer)
                if piece_idx is None:
                    await asyncio.sleep(1)
                    continue

                piece_blocks = await download_piece_from_peer(
                    peer, piece_idx, self.get_piece_length(piece_idx)
                )

                if piece_blocks:
                    complete = b''.join(piece_blocks[o] for o in sorted(piece_blocks))
                    if self.verify_piece(piece_idx, complete):
                        async with self.piece_locks[piece_idx]:
                            self.downloaded_pieces[piece_idx] = complete
                            self.pieces_in_progress.discard(piece_idx)
                        print(f"✓ Piece {piece_idx} from {ip}:{port} "
                              f"({len(self.downloaded_pieces)}/{self.num_pieces})")
                    else:
                        print(f"✗ Piece {piece_idx} failed verification from {ip}:{port}")
                        await self._release_piece(piece_idx)
                else:
                    await self._release_piece(piece_idx)
                    await asyncio.sleep(0.5)

        except (ConnectionError, OSError):
            print(f"✗ Connection lost to {ip}:{port}")
        except asyncio.CancelledError:
            pass  # Clean shutdown
        except Exception as e:
            print(f"Error in peer worker {ip}:{port}: {e}")
        finally:
            await peer.close()
            if peer in self.connected_peers:
                self.connected_peers.remove(peer)

    async def download(self, output_file):
        """Start concurrent download and write completed file."""
        # Try 2x max_peers to increase chances of finding good connections
        tasks = []
        for ip, port in self.peers[:self.max_peers * 2]:
            tasks.append(asyncio.create_task(self.peer_worker(ip, port)))
            await asyncio.sleep(0.1)  # stagger connections

        try:
            while len(self.downloaded_pieces) < self.num_pieces and any(not t.done() for t in tasks):
                await asyncio.sleep(1)
                active = sum(1 for p in self.connected_peers if p.connected)
                print(f"Progress: {len(self.downloaded_pieces)}/{self.num_pieces} pieces, "
                      f"{active} peers connected")
        except asyncio.CancelledError:
            pass  # Ctrl+C or shutdown

        # Cancel remaining tasks and suppress their exceptions
        for task in tasks:
            if not task.done():
                task.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
        # Retrieve exceptions to prevent 'Task exception was never retrieved'
        for r in results:
            if isinstance(r, Exception) and not isinstance(r, (asyncio.CancelledError, ConnectionError, OSError)):
                print(f"Worker error: {r}")

        if len(self.downloaded_pieces) == self.num_pieces:
            print("\n✓ Download complete! Writing file...")
            with open(output_file, 'wb') as f:
                for i in range(self.num_pieces):
                    f.write(self.downloaded_pieces[i])
            print(f"✓ Saved to {output_file}")
            return True

        print(f"\n✗ Incomplete: {len(self.downloaded_pieces)}/{self.num_pieces} pieces")
        return False


async def download_from_peers_async(torrent_file, peers, output_file, max_peers=5):
    """Download a torrent using concurrent peer connections."""
    downloader = TorrentDownloader(torrent_file, peers, max_peers)
    return await downloader.download(output_file)
