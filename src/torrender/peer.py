"""Asynchronous BitTorrent peer wire protocol client.

Each ``PeerConnection`` manages a single TCP connection to one remote peer:
connecting, performing the 68-byte handshake, tracking piece availability
(via ``BITFIELD`` and ``HAVE``), and downloading individual pieces in 16 KiB
pipelined blocks.
"""

import asyncio
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
import logging
import socket

from .bencode import BencodeError, bdecode, bdecode_prefix, bencode
from .protocol import (
    BLOCK_SIZE,
    EXT_HANDSHAKE_ID,
    HANDSHAKE_LENGTH,
    LOCAL_EXT_UT_METADATA,
    LOCAL_EXT_UT_PEX,
    Bitfield,
    MessageId,
    PeerMessage,
    RateLimiter,
    build_handshake,
    encode_extended_message,
    encode_have,
    encode_message,
    encode_piece,
    encode_request,
    parse_extended_payload,
    parse_handshake_full,
    parse_have_payload,
    parse_piece_payload,
    parse_request_payload,
    peer_supports_extensions,
)
from .tracker import (
    PeerAddress,
    TrackerError,
    parse_compact_peers_v4,
    parse_compact_peers_v6,
)

logger = logging.getLogger(__name__)

# Maximum number of block requests kept in flight to a single peer at once.
MAX_PIPELINED_REQUESTS = 16

# Upper bound on incoming message length (4 MiB) to guard against bad frames.
MAX_MESSAGE_LENGTH = 4 * 1024 * 1024


class PeerConnection:
    """Async wire-protocol session with one BitTorrent peer."""

    def __init__(
        self,
        address: PeerAddress,
        info_hash: bytes,
        peer_id: bytes,
        num_pieces: int,
        timeout: float = 10.0,
    ) -> None:
        self.address = address
        self.info_hash = info_hash
        self.peer_id = peer_id
        self.timeout = timeout

        self.bitfield = Bitfield(num_pieces)
        self.peer_choking = True
        self.am_interested = False
        self.am_choking = True
        self.peer_interested = False
        self.bytes_downloaded_from_peer = 0
        self.bytes_uploaded_to_peer = 0
        self.connected = False
        self.remote_peer_id: bytes | None = None
        self.supports_extensions = False
        self.remote_extensions: dict[bytes, int] = {}
        self.remote_metadata_size: int | None = None
        self.discovered_pex_peers: list[PeerAddress] = []
        self.metadata_messages: list[tuple[dict[bytes, object], bytes]] = []

        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None

    async def accept_incoming(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> bool:
        """Accept an inbound TCP peer connection and validate its handshake."""
        self._reader = reader
        self._writer = writer
        self.connected = True

        try:
            incoming = await asyncio.wait_for(
                reader.readexactly(HANDSHAKE_LENGTH),
                timeout=self.timeout,
            )
            reserved, remote_peer_id = parse_handshake_full(incoming, self.info_hash)
            if remote_peer_id == self.peer_id:
                raise ValueError("Connected to self (peer_id matches our own)")
            self.remote_peer_id = remote_peer_id
            self.supports_extensions = peer_supports_extensions(reserved)

            writer.write(build_handshake(self.info_hash, self.peer_id))
            await writer.drain()
            if self.supports_extensions:
                await self.send_extended_handshake()
            return True
        except (OSError, TimeoutError, asyncio.IncompleteReadError, ValueError) as exc:
            logger.debug("Inbound handshake failed from %s: %s", self.address, exc)
            self.connected = False
            return False

    async def connect(self) -> bool:
        """Open a TCP connection to the peer. Returns True on success."""
        try:
            self._reader, self._writer = await asyncio.wait_for(
                asyncio.open_connection(self.address.ip, self.address.port),
                timeout=self.timeout,
            )
            self.connected = True
            return True
        except (OSError, TimeoutError) as exc:
            logger.debug("Could not connect to %s: %s", self.address, exc)
            return False

    async def handshake(self) -> bool:
        """Exchange and validate the 68-byte BitTorrent handshake."""
        if self._reader is None or self._writer is None:
            return False

        outgoing = build_handshake(self.info_hash, self.peer_id)
        try:
            self._writer.write(outgoing)
            await self._writer.drain()

            incoming = await asyncio.wait_for(
                self._reader.readexactly(HANDSHAKE_LENGTH),
                timeout=self.timeout,
            )
            reserved, remote_peer_id = parse_handshake_full(incoming, self.info_hash)
            if remote_peer_id == self.peer_id:
                raise ValueError("Connected to self (peer_id matches our own)")
            self.remote_peer_id = remote_peer_id
            self.supports_extensions = peer_supports_extensions(reserved)
            if self.supports_extensions:
                await self.send_extended_handshake()
            logger.debug("Handshake succeeded with %s", self.address)
            return True
        except (OSError, TimeoutError, asyncio.IncompleteReadError, ValueError) as exc:
            logger.debug("Handshake failed with %s: %s", self.address, exc)
            return False

    async def _send_bytes(self, data: bytes) -> None:
        """Write raw bytes to the peer socket and flush."""
        if self._writer is None or self._writer.is_closing():
            self.connected = False
            raise ConnectionError("Not connected to peer")
        self._writer.write(data)
        await self._writer.drain()

    async def send_interested(self) -> None:
        """Tell the peer we are interested in downloading pieces from it."""
        if not self.am_interested:
            await self._send_bytes(encode_message(MessageId.INTERESTED))
            self.am_interested = True

    async def send_choke(self) -> None:
        """Tell the peer we will not fulfill its block requests."""
        if not self.am_choking:
            await self._send_bytes(encode_message(MessageId.CHOKE))
            self.am_choking = True

    async def send_unchoke(self) -> None:
        """Tell the peer it may request blocks from us."""
        if self.am_choking:
            await self._send_bytes(encode_message(MessageId.UNCHOKE))
            self.am_choking = False

    async def send_bitfield(self, raw_bitfield: bytes) -> None:
        """Send our piece availability bitfield to the peer."""
        if raw_bitfield:
            await self._send_bytes(encode_message(MessageId.BITFIELD, raw_bitfield))

    async def send_have(self, piece_index: int) -> None:
        """Notify the peer that we now have ``piece_index``."""
        await self._send_bytes(encode_have(piece_index))

    async def send_piece(self, piece_index: int, begin: int, block_data: bytes) -> None:
        """Send one requested block of data to the peer."""
        await self._send_bytes(encode_piece(piece_index, begin, block_data))
        self.bytes_uploaded_to_peer += len(block_data)

    async def send_extended_handshake(self, metadata_size: int | None = None) -> None:
        """Advertise supported BEP 10 extensions (``ut_pex`` and ``ut_metadata``)."""
        payload: dict[bytes, object] = {
            b"m": {
                b"ut_pex": LOCAL_EXT_UT_PEX,
                b"ut_metadata": LOCAL_EXT_UT_METADATA,
            },
            b"v": b"Torrender 0.2",
        }
        if metadata_size is not None:
            payload[b"metadata_size"] = metadata_size
        await self._send_bytes(encode_extended_message(EXT_HANDSHAKE_ID, bencode(payload)))

    async def send_pex(self, peers: Sequence[PeerAddress]) -> None:
        """Send a BEP 11 PEX ``added``/``added6`` message if the peer supports ``ut_pex``."""
        remote_pex_id = self.remote_extensions.get(b"ut_pex")
        if remote_pex_id is None or remote_pex_id == 0:
            return

        added_v4 = bytearray()
        added_v6 = bytearray()
        for peer in peers[:50]:
            port_bytes = peer.port.to_bytes(2, "big")
            if ":" in peer.ip:
                try:
                    added_v6.extend(socket.inet_pton(socket.AF_INET6, peer.ip) + port_bytes)
                except OSError:
                    continue
            else:
                try:
                    added_v4.extend(socket.inet_aton(peer.ip) + port_bytes)
                except OSError:
                    continue

        if not added_v4 and not added_v6:
            return
        body: dict[bytes, bytes] = {}
        if added_v4:
            body[b"added"] = bytes(added_v4)
        if added_v6:
            body[b"added6"] = bytes(added_v6)
        await self._send_bytes(encode_extended_message(remote_pex_id, bencode(body)))

    async def send_request(self, piece_index: int, begin: int, length: int) -> None:
        """Request one block of a piece from the peer."""
        await self._send_bytes(encode_request(piece_index, begin, length))

    async def receive_message(self, timeout: float | None = None) -> PeerMessage | None:
        """Read and decode the next peer message, or return None on timeout/EOF."""
        if self._reader is None:
            return None

        read_timeout = self.timeout if timeout is None else timeout
        try:
            length_prefix = await asyncio.wait_for(
                self._reader.readexactly(4),
                timeout=read_timeout,
            )
            length = int.from_bytes(length_prefix, "big")

            if length == 0:
                return PeerMessage(message_id=None)
            if length > MAX_MESSAGE_LENGTH:
                raise ValueError(f"Message length {length} exceeds limit")

            body = await asyncio.wait_for(
                self._reader.readexactly(length),
                timeout=read_timeout,
            )
        except TimeoutError:
            return None
        except (asyncio.IncompleteReadError, OSError, ValueError):
            self.connected = False
            return None

        raw_id = body[0]
        payload = body[1:]
        try:
            message_id = MessageId(raw_id)
        except ValueError:
            # Ignore extension messages we do not implement (e.g., LTEP/fast ext).
            logger.debug("Ignoring unknown message ID %d from %s", raw_id, self.address)
            return PeerMessage(message_id=None)

        return PeerMessage(message_id=message_id, payload=payload)

    def apply_state_message(self, message: PeerMessage) -> None:
        """Update choking state or piece availability from a received message."""
        if message.message_id == MessageId.CHOKE:
            self.peer_choking = True
        elif message.message_id == MessageId.UNCHOKE:
            self.peer_choking = False
        elif message.message_id == MessageId.INTERESTED:
            self.peer_interested = True
        elif message.message_id == MessageId.NOT_INTERESTED:
            self.peer_interested = False
        elif message.message_id == MessageId.BITFIELD:
            self.bitfield.replace_from_bytes(message.payload)
        elif message.message_id == MessageId.HAVE:
            try:
                piece_index = parse_have_payload(message.payload)
                self.bitfield.set_piece(piece_index)
            except ValueError as exc:
                logger.debug("Malformed HAVE from %s: %s", self.address, exc)
        elif message.message_id == MessageId.EXTENDED:
            self._handle_extended_message(message.payload)

    def _handle_extended_message(self, payload: bytes) -> None:
        """Decode BEP 10 extended handshake, BEP 11 PEX, and BEP 9 metadata replies."""
        try:
            ext_id, raw_body = parse_extended_payload(payload)
        except ValueError:
            return

        if ext_id == EXT_HANDSHAKE_ID:
            try:
                decoded = bdecode(raw_body)
            except BencodeError:
                return
            if not isinstance(decoded, dict):
                return
            m_dict = decoded.get(b"m")
            if isinstance(m_dict, dict):
                for key, val in m_dict.items():
                    if isinstance(key, bytes) and isinstance(val, int):
                        self.remote_extensions[key] = val
            meta_size = decoded.get(b"metadata_size")
            if isinstance(meta_size, int) and meta_size > 0:
                self.remote_metadata_size = meta_size

        elif ext_id == LOCAL_EXT_UT_PEX:
            try:
                decoded = bdecode(raw_body)
            except BencodeError:
                return
            if not isinstance(decoded, dict):
                return
            discovered: list[PeerAddress] = []
            raw_v4 = decoded.get(b"added")
            if isinstance(raw_v4, bytes):
                try:
                    discovered.extend(parse_compact_peers_v4(raw_v4))
                except TrackerError:
                    pass
            raw_v6 = decoded.get(b"added6")
            if isinstance(raw_v6, bytes):
                try:
                    discovered.extend(parse_compact_peers_v6(raw_v6))
                except TrackerError:
                    pass
            for peer in discovered:
                if peer not in self.discovered_pex_peers:
                    self.discovered_pex_peers.append(peer)

        elif ext_id == LOCAL_EXT_UT_METADATA:
            # BEP 9 ut_metadata replies have a bencoded dict followed by raw metadata bytes.
            try:
                header, next_idx = bdecode_prefix(raw_body)
                if isinstance(header, dict):
                    self.metadata_messages.append((header, raw_body[next_idx:]))
            except (BencodeError, IndexError):
                pass

    async def read_initial_messages(self, duration: float = 1.0) -> None:
        """Briefly read post-handshake messages such as BITFIELD or initial UNCHOKE."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + duration

        while loop.time() < deadline:
            remaining = max(0.05, deadline - loop.time())
            message = await self.receive_message(timeout=min(remaining, 0.3))
            if message is None:
                break
            self.apply_state_message(message)
            if self.bitfield.count_available() > 0 and not self.peer_choking:
                break

    async def wait_until_unchoked(self, max_wait: float = 5.0) -> bool:
        """Send INTERESTED and wait up to ``max_wait`` seconds for UNCHOKE."""
        await self.send_interested()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max_wait

        while self.peer_choking and loop.time() < deadline:
            remaining = max(0.05, deadline - loop.time())
            message = await self.receive_message(timeout=remaining)
            if message is None:
                continue
            self.apply_state_message(message)

        return not self.peer_choking

    async def download_piece(
        self,
        piece_index: int,
        piece_size: int,
        block_size: int = BLOCK_SIZE,
        rate_limiter: RateLimiter | None = None,
        on_request: Callable[[int, int, int], Awaitable[None]] | None = None,
    ) -> bytes | None:
        """Download all blocks of ``piece_index`` and assemble them in order."""
        if not self.bitfield.has_piece(piece_index):
            return None

        if not await self.wait_until_unchoked():
            return None

        pending_blocks: deque[tuple[int, int]] = deque(
            (begin, min(block_size, piece_size - begin))
            for begin in range(0, piece_size, block_size)
        )
        total_blocks = len(pending_blocks)
        received_blocks: dict[int, bytes] = {}
        in_flight = 0

        while len(received_blocks) < total_blocks:
            # Keep up to MAX_PIPELINED_REQUESTS requests active at once.
            while pending_blocks and in_flight < MAX_PIPELINED_REQUESTS:
                begin, length = pending_blocks.popleft()
                await self.send_request(piece_index, begin, length)
                in_flight += 1

            message = await self.receive_message(timeout=self.timeout)
            if message is None:
                return None

            if message.message_id == MessageId.PIECE:
                try:
                    msg_index, begin, block_data = parse_piece_payload(message.payload)
                except ValueError:
                    return None
                if msg_index == piece_index and begin not in received_blocks:
                    if rate_limiter is not None:
                        await rate_limiter.acquire(len(block_data))
                    self.bytes_downloaded_from_peer += len(block_data)
                    received_blocks[begin] = block_data
                    in_flight = max(0, in_flight - 1)
            elif message.message_id == MessageId.REQUEST and on_request is not None:
                try:
                    req_idx, req_begin, req_len = parse_request_payload(message.payload)
                    await on_request(req_idx, req_begin, req_len)
                except ValueError:
                    pass
            else:
                self.apply_state_message(message)
                if message.message_id == MessageId.CHOKE:
                    return None

        return b"".join(received_blocks[offset] for offset in sorted(received_blocks))

    async def close(self) -> None:
        """Close the TCP connection cleanly."""
        if self._writer is not None:
            try:
                self._writer.close()
                await self._writer.wait_closed()
            except OSError:
                pass
        self.connected = False
