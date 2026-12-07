"""Unit and mock-peer tests for magnet URI parsing and BEP 9 metadata exchange."""

import asyncio
import base64
import hashlib
import math
import unittest

from torrender.bencode import bdecode, bencode
from torrender.magnet import (
    METADATA_PIECE_SIZE,
    UT_METADATA_DATA,
    UT_METADATA_REQUEST,
    MagnetError,
    fetch_metadata_from_peers,
    is_magnet_uri,
    parse_magnet_uri,
)
from torrender.protocol import (
    HANDSHAKE_LENGTH,
    LOCAL_EXT_UT_METADATA,
    MessageId,
    build_handshake,
    encode_extended_message,
    parse_extended_payload,
    parse_handshake_full,
)
from torrender.tracker import PeerAddress


class TestMagnetAndMetadata(unittest.IsolatedAsyncioTestCase):
    """Verify hex/base32 magnet parsing and BEP 9 ut_metadata fetching."""

    def test_parse_hex_and_base32_magnet_uris(self) -> None:
        raw_hash = hashlib.sha1(b"sample-info").digest()
        hex_uri = (
            f"magnet:?xt=urn:btih:{raw_hash.hex()}&dn=Example+ISO"
            "&tr=https%3A%2F%2Ftracker.example.com%2Fannounce"
            "&tr=udp%3A%2F%2Fudp.example.com%3A6969%2Fannounce"
        )
        self.assertTrue(is_magnet_uri(hex_uri))
        parsed_hex = parse_magnet_uri(hex_uri)
        self.assertEqual(parsed_hex.info_hash, raw_hash)
        self.assertEqual(parsed_hex.display_name, "Example ISO")
        self.assertEqual(len(parsed_hex.trackers), 2)

        b32_hash = base64.b32encode(raw_hash).decode("ascii")
        parsed_b32 = parse_magnet_uri(f"magnet:?xt=urn:btih:{b32_hash}")
        self.assertEqual(parsed_b32.info_hash, raw_hash)

    def test_rejects_invalid_magnet_uris(self) -> None:
        for bad in ("http://example.com", "magnet:?dn=nohash", "magnet:?xt=urn:btih:123"):
            with self.assertRaises(MagnetError):
                parse_magnet_uri(bad)

    async def test_fetches_multichunk_metadata_via_bep9(self) -> None:
        # Build a >16 KiB info dict so BEP 9 requires 2 metadata chunks.
        pieces_blob = hashlib.sha1(b"A" * 16384).digest() * 900  # 18,000 bytes
        info_dict = {
            b"name": b"magnet-test.bin",
            b"piece length": 16384,
            b"pieces": pieces_blob,
            b"length": 900 * 16384,
        }
        raw_info = bencode(info_dict)
        info_hash = hashlib.sha1(raw_info).digest()
        self.assertGreater(len(raw_info), METADATA_PIECE_SIZE)

        async def serve_metadata_peer(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            try:
                hs = await reader.readexactly(HANDSHAKE_LENGTH)
                parse_handshake_full(hs, info_hash)
                writer.write(build_handshake(info_hash, b"-META01-000000000000"))
                writer.write(
                    encode_extended_message(
                        0,
                        bencode(
                            {
                                b"m": {b"ut_metadata": LOCAL_EXT_UT_METADATA},
                                b"metadata_size": len(raw_info),
                            }
                        ),
                    )
                )
                await writer.drain()

                total_chunks = math.ceil(len(raw_info) / METADATA_PIECE_SIZE)
                while True:
                    prefix = await reader.readexactly(4)
                    length = int.from_bytes(prefix, "big")
                    if length == 0:
                        continue
                    body = await reader.readexactly(length)
                    if body[0] != int(MessageId.EXTENDED):
                        continue
                    ext_id, payload = parse_extended_payload(body[1:])
                    if ext_id == LOCAL_EXT_UT_METADATA:
                        req = bdecode(payload)
                        if req.get(b"msg_type") == UT_METADATA_REQUEST:
                            idx = req[b"piece"]
                            if 0 <= idx < total_chunks:
                                start = idx * METADATA_PIECE_SIZE
                                chunk = raw_info[start:start + METADATA_PIECE_SIZE]
                                header = bencode(
                                    {
                                        b"msg_type": UT_METADATA_DATA,
                                        b"piece": idx,
                                        b"total_size": len(raw_info),
                                    }
                                )
                                writer.write(
                                    encode_extended_message(
                                        LOCAL_EXT_UT_METADATA, header + chunk
                                    )
                                )
                                await writer.drain()
            except (asyncio.IncompleteReadError, ConnectionError, OSError):
                pass
            finally:
                writer.close()
                await writer.wait_closed()

        server = await asyncio.start_server(serve_metadata_peer, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]

        try:
            async with server:
                magnet = parse_magnet_uri(f"magnet:?xt=urn:btih:{info_hash.hex()}")
                meta = await fetch_metadata_from_peers(
                    magnet, [PeerAddress("127.0.0.1", port)], timeout=4.0
                )
            self.assertEqual(meta.name, "magnet-test.bin")
            self.assertEqual(meta.info_hash, info_hash)
            self.assertEqual(meta.num_pieces, 900)
        finally:
            server.close()


if __name__ == "__main__":
    unittest.main()
