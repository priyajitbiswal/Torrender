"""Unit tests for BitTorrent protocol framing and bitfield math."""

import unittest

from torrender.protocol import (
    HANDSHAKE_LENGTH,
    Bitfield,
    MessageId,
    build_handshake,
    encode_keep_alive,
    encode_request,
    generate_peer_id,
    parse_handshake,
    parse_have_payload,
    parse_piece_payload,
)


class TestProtocol(unittest.TestCase):
    """Verify handshake validation, message packing, and bitfield tracking."""

    def test_handshake_round_trip(self) -> None:
        info_hash = b"a" * 20
        peer_id = generate_peer_id()
        packet = build_handshake(info_hash, peer_id)

        self.assertEqual(len(packet), HANDSHAKE_LENGTH)
        parsed_peer_id = parse_handshake(packet, info_hash)
        self.assertEqual(parsed_peer_id, peer_id)

    def test_handshake_rejects_wrong_info_hash(self) -> None:
        packet = build_handshake(b"a" * 20, b"b" * 20)
        with self.assertRaises(ValueError):
            parse_handshake(packet, b"c" * 20)

    def test_bitfield_msb_ordering(self) -> None:
        # 0b10100000 -> pieces 0 and 2 available; piece 9 -> second byte bit 6
        bitfield = Bitfield(num_pieces=10, raw_bytes=bytes([0b10100000, 0b01000000]))

        self.assertTrue(bitfield.has_piece(0))
        self.assertFalse(bitfield.has_piece(1))
        self.assertTrue(bitfield.has_piece(2))
        self.assertTrue(bitfield.has_piece(9))
        self.assertFalse(bitfield.has_piece(10))  # Out of range
        self.assertEqual(bitfield.count_available(), 3)

        bitfield.set_piece(1)
        self.assertTrue(bitfield.has_piece(1))
        self.assertEqual(bitfield.count_available(), 4)

    def test_message_codecs(self) -> None:
        self.assertEqual(encode_keep_alive(), b"\x00\x00\x00\x00")

        req = encode_request(piece_index=3, begin=16384, length=16384)
        self.assertEqual(int.from_bytes(req[:4], "big"), 13)
        self.assertEqual(req[4], int(MessageId.REQUEST))

        self.assertEqual(parse_have_payload((7).to_bytes(4, "big")), 7)

        payload = (2).to_bytes(4, "big") + (512).to_bytes(4, "big") + b"blockdata"
        self.assertEqual(parse_piece_payload(payload), (2, 512, b"blockdata"))


if __name__ == "__main__":
    unittest.main()
