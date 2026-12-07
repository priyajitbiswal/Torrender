"""Unit and mock-peer tests for BEP 10 Extension Protocol and BEP 11 PEX."""

import asyncio
import hashlib
from pathlib import Path
import socket
import tempfile
import unittest

from torrender.bencode import bdecode, bencode
from torrender.downloader import TorrentDownloader
from torrender.protocol import (
    HANDSHAKE_LENGTH,
    HANDSHAKE_RESERVED_BYTES,
    LOCAL_EXT_UT_PEX,
    MessageId,
    build_handshake,
    encode_extended_message,
    encode_message,
    parse_extended_payload,
    parse_handshake_full,
    peer_supports_extensions,
)
from torrender.torrent import TorrentMetadata, load_torrent
from torrender.tracker import PeerAddress


def _make_torrent(tmp_dir: Path, payload: bytes, piece_length: int) -> TorrentMetadata:
    hashes = b"".join(
        hashlib.sha1(payload[i:i + piece_length]).digest()
        for i in range(0, len(payload), piece_length)
    )
    path = tmp_dir / "pex.torrent"
    path.write_bytes(
        bencode(
            {
                b"announce": b"http://127.0.0.1:9999/announce",
                b"info": {
                    b"name": b"pex.bin",
                    b"piece length": piece_length,
                    b"pieces": hashes,
                    b"length": len(payload),
                },
            }
        )
    )
    return load_torrent(path)


class TestPexExtension(unittest.IsolatedAsyncioTestCase):
    """Verify BEP 10 reserved bit, extension handshake, and BEP 11 PEX peer discovery."""

    def test_reserved_bytes_advertise_bep10(self) -> None:
        self.assertTrue(peer_supports_extensions(HANDSHAKE_RESERVED_BYTES))
        self.assertFalse(peer_supports_extensions(b"\x00" * 8))

    async def test_pex_introduces_second_peer_to_complete_download(self) -> None:
        payload = (b"PEXPeerExchange!" * 1500)[:16 * 1024]
        piece_length = len(payload)

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            meta = _make_torrent(tmp, payload, piece_length)
            out_file = tmp / "pex.bin"

            # Peer B actually holds the piece data.
            async def serve_peer_b(
                reader: asyncio.StreamReader,
                writer: asyncio.StreamWriter,
            ) -> None:
                try:
                    hs = await reader.readexactly(HANDSHAKE_LENGTH)
                    parse_handshake_full(hs, meta.info_hash)
                    writer.write(build_handshake(meta.info_hash, b"-PEERB1-000000000000"))
                    writer.write(encode_message(MessageId.BITFIELD, b"\x80"))
                    await writer.drain()

                    while True:
                        prefix = await reader.readexactly(4)
                        length = int.from_bytes(prefix, "big")
                        if length == 0:
                            continue
                        body = await reader.readexactly(length)
                        msg_id = MessageId(body[0])
                        if msg_id == MessageId.INTERESTED:
                            writer.write(encode_message(MessageId.UNCHOKE))
                            await writer.drain()
                        elif msg_id == MessageId.REQUEST:
                            idx = int.from_bytes(body[1:5], "big")
                            begin = int.from_bytes(body[5:9], "big")
                            req_len = int.from_bytes(body[9:13], "big")
                            piece_msg = (
                                idx.to_bytes(4, "big")
                                + begin.to_bytes(4, "big")
                                + payload[begin:begin + req_len]
                            )
                            writer.write(encode_message(MessageId.PIECE, piece_msg))
                            await writer.drain()
                except (asyncio.IncompleteReadError, ConnectionError, OSError):
                    pass
                finally:
                    writer.close()
                    await writer.wait_closed()

            server_b = await asyncio.start_server(serve_peer_b, "127.0.0.1", 0)
            port_b = server_b.sockets[0].getsockname()[1]

            # Peer A has NO pieces, but introduces Peer B via BEP 11 ut_pex!
            async def serve_peer_a(
                reader: asyncio.StreamReader,
                writer: asyncio.StreamWriter,
            ) -> None:
                try:
                    hs = await reader.readexactly(HANDSHAKE_LENGTH)
                    parse_handshake_full(hs, meta.info_hash)
                    writer.write(build_handshake(meta.info_hash, b"-PEERA1-000000000000"))
                    writer.write(encode_message(MessageId.BITFIELD, b"\x00"))
                    writer.write(
                        encode_extended_message(
                            0, bencode({b"m": {b"ut_pex": 7}})
                        )
                    )
                    compact_b = socket.inet_aton("127.0.0.1") + port_b.to_bytes(2, "big")
                    writer.write(
                        encode_extended_message(
                            LOCAL_EXT_UT_PEX, bencode({b"added": compact_b})
                        )
                    )
                    await writer.drain()

                    # Read client's extended handshake / keep connection open briefly.
                    while True:
                        prefix = await reader.readexactly(4)
                        length = int.from_bytes(prefix, "big")
                        if length:
                            body = await reader.readexactly(length)
                            if body[0] == int(MessageId.EXTENDED):
                                ext_id, ext_body = parse_extended_payload(body[1:])
                                if ext_id == 0:
                                    self.assertIn(b"ut_pex", bdecode(ext_body)[b"m"])
                except (asyncio.IncompleteReadError, ConnectionError, OSError):
                    pass
                finally:
                    writer.close()
                    await writer.wait_closed()

            server_a = await asyncio.start_server(serve_peer_a, "127.0.0.1", 0)
            port_a = server_a.sockets[0].getsockname()[1]

            try:
                async with server_a, server_b:
                    dl = TorrentDownloader(
                        metadata=meta,
                        peers=[PeerAddress("127.0.0.1", port_a)],
                        destination=out_file,
                        max_peers=4,
                        allow_reannounce=False,
                    )
                    ok = await asyncio.wait_for(dl.download(), timeout=6.0)
                self.assertTrue(ok)
                self.assertEqual(out_file.read_bytes(), payload)
            finally:
                server_a.close()
                server_b.close()


if __name__ == "__main__":
    unittest.main()
