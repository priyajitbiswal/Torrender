"""End-to-end async download tests for mock peers, reconnects, endgame, and speed/ETA."""

import asyncio
import hashlib
from pathlib import Path
import tempfile
import unittest

from torrender.bencode import bencode
from torrender.downloader import (
    TorrentDownloader,
    download_torrent,
    format_eta,
    format_speed,
)
from torrender.peer import PeerConnection
from torrender.protocol import (
    HANDSHAKE_LENGTH,
    MessageId,
    RateLimiter,
    build_handshake,
    encode_message,
    parse_byte_rate,
    parse_handshake,
)
from torrender.torrent import TorrentMetadata, load_torrent
from torrender.tracker import PeerAddress


def _create_test_torrent(tmp_dir: Path, payload: bytes, piece_length: int) -> TorrentMetadata:
    """Write a temporary .torrent file for ``payload`` and return its metadata."""
    pieces_blob = b"".join(
        hashlib.sha1(payload[i:i + piece_length]).digest()
        for i in range(0, len(payload), piece_length)
    )
    torrent_path = tmp_dir / "loopback.torrent"
    torrent_path.write_bytes(
        bencode(
            {
                b"announce": b"http://127.0.0.1:9999/announce",
                b"info": {
                    b"name": b"loopback.bin",
                    b"piece length": piece_length,
                    b"pieces": pieces_blob,
                    b"length": len(payload),
                },
            }
        )
    )
    return load_torrent(torrent_path)


async def _run_mock_peer(
    info_hash: bytes,
    payload: bytes,
    piece_length: int,
    drop_after_requests: int | None = None,
) -> tuple[asyncio.Server, int]:
    """Start a local BitTorrent peer; optionally drops the first connection mid-way."""
    num_pieces = (len(payload) + piece_length - 1) // piece_length
    bitfield_bytes = bytearray((num_pieces + 7) // 8)
    for idx in range(num_pieces):
        bitfield_bytes[idx // 8] |= 1 << (7 - (idx % 8))

    connections_seen = 0

    async def handle_client(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        nonlocal connections_seen
        connections_seen += 1
        conn_number = connections_seen
        served_requests = 0

        try:
            handshake = await reader.readexactly(HANDSHAKE_LENGTH)
            parse_handshake(handshake, info_hash)

            writer.write(build_handshake(info_hash, b"-MOCK01-000000000000"))
            writer.write(encode_message(MessageId.BITFIELD, bytes(bitfield_bytes)))
            await writer.drain()

            while True:
                prefix = await reader.readexactly(4)
                length = int.from_bytes(prefix, "big")
                if length == 0:
                    continue
                body = await reader.readexactly(length)
                msg_id = MessageId(body[0])
                msg_payload = body[1:]

                if msg_id == MessageId.INTERESTED:
                    writer.write(encode_message(MessageId.UNCHOKE))
                    await writer.drain()
                elif msg_id == MessageId.REQUEST:
                    if (
                        drop_after_requests is not None
                        and conn_number == 1
                        and served_requests >= drop_after_requests
                    ):
                        # Simulate an unexpected mid-download disconnect.
                        break

                    piece_index = int.from_bytes(msg_payload[0:4], "big")
                    begin = int.from_bytes(msg_payload[4:8], "big")
                    req_len = int.from_bytes(msg_payload[8:12], "big")

                    start = piece_index * piece_length + begin
                    block = payload[start:start + req_len]
                    piece_msg = (
                        piece_index.to_bytes(4, "big")
                        + begin.to_bytes(4, "big")
                        + block
                    )
                    writer.write(encode_message(MessageId.PIECE, piece_msg))
                    await writer.drain()
                    served_requests += 1
        except (asyncio.IncompleteReadError, ConnectionError, OSError):
            pass
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    return server, port


class TestDownloaderEndToEnd(unittest.IsolatedAsyncioTestCase):
    """Verify full download flow, reconnects, endgame mode, re-announce, and formatting."""

    def test_format_speed_and_eta(self) -> None:
        self.assertEqual(format_speed(0), "0 B/s")
        self.assertEqual(format_speed(512), "512 B/s")
        self.assertEqual(format_speed(2048), "2.0 KiB/s")
        self.assertEqual(format_speed(2 * 1024 * 1024), "2.00 MiB/s")

        self.assertEqual(format_eta(None), "--")
        self.assertEqual(format_eta(45), "45s")
        self.assertEqual(format_eta(125), "2m 05s")
        self.assertEqual(format_eta(3900), "1h 05m")

    async def test_downloads_from_local_mock_peer(self) -> None:
        payload = (b"TorrenderTestBlock!" * 2200)[:40 * 1024]
        piece_length = 16 * 1024

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            metadata = _create_test_torrent(tmp, payload, piece_length)
            output_path = tmp / "loopback.bin"

            server, port = await _run_mock_peer(metadata.info_hash, payload, piece_length)
            try:
                async with server:
                    ok = await download_torrent(
                        metadata=metadata,
                        peers=[PeerAddress("127.0.0.1", port)],
                        destination=output_path,
                        max_peers=2,
                    )
                self.assertTrue(ok)
                self.assertEqual(output_path.read_bytes(), payload)
            finally:
                server.close()

    async def test_peer_reconnection_after_disconnect(self) -> None:
        payload = (b"ReconnectPayload!" * 2500)[:40 * 1024]
        piece_length = 16 * 1024

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            metadata = _create_test_torrent(tmp, payload, piece_length)
            output_path = tmp / "reconnect.bin"

            # Peer drops after serving 1 block on its first connection, then recovers.
            server, port = await _run_mock_peer(
                metadata.info_hash, payload, piece_length, drop_after_requests=1
            )
            try:
                async with server:
                    downloader = TorrentDownloader(
                        metadata=metadata,
                        peers=[PeerAddress("127.0.0.1", port)],
                        destination=output_path,
                        max_peers=1,
                        reconnect_delay=0.05,
                        allow_reannounce=False,
                    )
                    ok = await downloader.download()
                self.assertTrue(ok)
                self.assertEqual(output_path.read_bytes(), payload)
            finally:
                server.close()

    async def test_endgame_mode_shares_final_in_progress_piece(self) -> None:
        payload = b"EndgamePieceData" * 1024
        piece_length = len(payload) // 2

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            metadata = _create_test_torrent(tmp, payload, piece_length)
            downloader = TorrentDownloader(
                metadata=metadata,
                peers=[],
                destination=tmp / "endgame.bin",
            )
            downloader.completed_pieces = {0}
            downloader._in_progress_counts = {1: 1}

            peer = PeerConnection(
                address=PeerAddress("127.0.0.1", 6881),
                info_hash=metadata.info_hash,
                peer_id=downloader.peer_id,
                num_pieces=metadata.num_pieces,
            )
            peer.bitfield.set_piece(1)

            piece_idx, is_endgame = await downloader._claim_next_piece(peer, set())
            self.assertEqual(piece_idx, 1)
            self.assertTrue(is_endgame)
            self.assertEqual(downloader._in_progress_counts[1], 2)

            # A peer that already tried piece 1 in endgame shouldn't pick it again.
            again_idx, _ = await downloader._claim_next_piece(peer, {1})
            self.assertIsNone(again_idx)

    async def test_reannounce_discovers_fresh_peer(self) -> None:
        payload = (b"ReannounceData!" * 1500)[:20 * 1024]
        piece_length = 16 * 1024

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            metadata = _create_test_torrent(tmp, payload, piece_length)
            output_path = tmp / "reannounce.bin"

            server, live_port = await _run_mock_peer(
                metadata.info_hash, payload, piece_length
            )

            async def reject_client(
                _reader: asyncio.StreamReader,
                writer: asyncio.StreamWriter,
            ) -> None:
                writer.close()
                await writer.wait_closed()

            dead_server = await asyncio.start_server(reject_client, "127.0.0.1", 0)
            dead_port = dead_server.sockets[0].getsockname()[1]

            try:
                async with server, dead_server:
                    downloader = TorrentDownloader(
                        metadata=metadata,
                        peers=[PeerAddress("127.0.0.1", dead_port)],
                        destination=output_path,
                        max_peers=2,
                        allow_reannounce=True,
                        peer_refresher=lambda: [PeerAddress("127.0.0.1", live_port)],
                    )
                    ok = await downloader.download()
                self.assertTrue(ok)
                self.assertEqual(output_path.read_bytes(), payload)
            finally:
                server.close()
                dead_server.close()

    async def test_sequential_selection_and_rate_limiter(self) -> None:
        self.assertEqual(parse_byte_rate("500K"), 500 * 1024)
        self.assertEqual(parse_byte_rate("2M"), 2 * 1024 * 1024)
        self.assertIsNone(parse_byte_rate(None))
        with self.assertRaises(ValueError):
            parse_byte_rate("0")

        limiter = RateLimiter(bytes_per_second=1024 * 1024)
        await limiter.acquire(1024)

        payload = b"SeqTest!" * 4096  # 32 KiB
        piece_length = 8 * 1024  # 4 pieces
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            metadata = _create_test_torrent(tmp, payload, piece_length)
            dl = TorrentDownloader(
                metadata=metadata,
                peers=[],
                destination=tmp / "seq.bin",
                sequential=True,
            )

            # Peer 1 (rarest=2) has pieces 0, 1, 2; Peer 2 has pieces 1, 2, 3.
            # Rarest-first would pick piece 0 or 3; sequential must pick lowest (0, then 1).
            p1 = PeerConnection(PeerAddress("127.0.0.1", 6881), metadata.info_hash, dl.peer_id, 4)
            p2 = PeerConnection(PeerAddress("127.0.0.1", 6882), metadata.info_hash, dl.peer_id, 4)
            for idx in (0, 1, 2):
                p1.bitfield.set_piece(idx)
            for idx in (1, 2, 3):
                p2.bitfield.set_piece(idx)
            dl.active_peers = [p1, p2]

            first, _ = await dl._claim_next_piece(p2, set())
            self.assertEqual(first, 1)  # Lowest index p2 has (ignoring rarity of piece 3)


if __name__ == "__main__":
    unittest.main()
