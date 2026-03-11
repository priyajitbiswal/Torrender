"""Shared constants and utilities for the BitTorrent protocol."""

# Message IDs per BitTorrent protocol spec
MSG_CHOKE = 0
MSG_UNCHOKE = 1
MSG_INTERESTED = 2
MSG_HAVE = 4
MSG_BITFIELD = 5
MSG_REQUEST = 6
MSG_PIECE = 7

BLOCK_SIZE = 16384  # 16 KB - standard block size
PROTOCOL_STRING = b"BitTorrent protocol"
PEER_ID_PREFIX = b'-PY0001-'
