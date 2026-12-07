"""Unit tests for direct-to-disk piece storage and resume scanning."""

import hashlib
from pathlib import Path
import tempfile
import unittest

from torrender.bencode import bencode
from torrender.storage import PieceStorage
from torrender.torrent import load_torrent


class TestPieceStorage(unittest.TestCase):
    """Verify single-file, multi-file, and resume behavior in PieceStorage."""

    def test_single_file_write_and_resume_scan(self) -> None:
        payload = b"AAAABBBBCCCCDD"  # 14 bytes, piece_length=4 -> 4 pieces
        piece_length = 4
        pieces_blob = b"".join(
            hashlib.sha1(payload[i:i + piece_length]).digest()
            for i in range(0, len(payload), piece_length)
        )

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            torrent_path = tmp / "single.torrent"
            torrent_path.write_bytes(
                bencode(
                    {
                        b"announce": b"http://tracker.example.com/announce",
                        b"info": {
                            b"name": b"out.bin",
                            b"piece length": piece_length,
                            b"pieces": pieces_blob,
                            b"length": len(payload),
                        },
                    }
                )
            )
            meta = load_torrent(torrent_path)
            out_file = tmp / "out.bin"

            storage = PieceStorage(meta, out_file)
            self.assertEqual(storage.scan_existing_pieces(), set())

            # Write pieces out of order (0 and 2) to simulate partial download.
            storage.write_piece(2, b"CCCC")
            storage.write_piece(0, b"AAAA")

            # Re-open storage and confirm resume detects only pieces 0 and 2.
            resumed = PieceStorage(meta, out_file)
            self.assertEqual(resumed.scan_existing_pieces(), {0, 2})

            resumed.write_piece(1, b"BBBB")
            resumed.write_piece(3, b"DD")
            self.assertEqual(out_file.read_bytes(), payload)
            self.assertEqual(resumed.scan_existing_pieces(), {0, 1, 2, 3})

    def test_multifile_piece_spanning_file_boundary(self) -> None:
        file_a = b"Hello "     # 6 bytes
        file_b = b"World!"     # 6 bytes
        combined = file_a + file_b  # 12 bytes -> 2 pieces of 8 and 4 bytes
        piece_length = 8
        pieces_blob = (
            hashlib.sha1(combined[:8]).digest()
            + hashlib.sha1(combined[8:]).digest()
        )

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            torrent_path = tmp / "multi.torrent"
            torrent_path.write_bytes(
                bencode(
                    {
                        b"announce": b"http://tracker.example.com/announce",
                        b"info": {
                            b"name": b"bundle",
                            b"piece length": piece_length,
                            b"pieces": pieces_blob,
                            b"files": [
                                {b"length": len(file_a), b"path": [b"sub", b"a.txt"]},
                                {b"length": len(file_b), b"path": [b"b.txt"]},
                            ],
                        },
                    }
                )
            )
            meta = load_torrent(torrent_path)
            dest_dir = tmp / "bundle"
            storage = PieceStorage(meta, dest_dir)

            storage.write_piece(0, combined[:8])
            storage.write_piece(1, combined[8:])

            self.assertEqual((dest_dir / "sub" / "a.txt").read_bytes(), file_a)
            self.assertEqual((dest_dir / "b.txt").read_bytes(), file_b)
            self.assertEqual(storage.scan_existing_pieces(), {0, 1})


if __name__ == "__main__":
    unittest.main()
