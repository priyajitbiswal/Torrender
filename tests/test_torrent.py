"""Unit tests for torrent metadata loading and validation."""

import hashlib
from pathlib import Path
import tempfile
import unittest

from torrender.bencode import bencode
from torrender.torrent import TorrentError, load_torrent


def _make_single_file_torrent(path: Path, data: bytes, piece_length: int = 8) -> None:
    """Create a valid single-file .torrent file on disk for testing."""
    hashes = b"".join(
        hashlib.sha1(data[i:i + piece_length]).digest()
        for i in range(0, len(data), piece_length)
    )
    torrent_dict = {
        b"announce": b"https://tracker.example.com/announce",
        b"announce-list": [
            [b"https://tracker.example.com/announce"],
            [b"http://backup.example.com/announce"],
        ],
        b"info": {
            b"name": b"sample.bin",
            b"piece length": piece_length,
            b"pieces": hashes,
            b"length": len(data),
        },
    }
    path.write_bytes(bencode(torrent_dict))


class TestTorrentMetadata(unittest.TestCase):
    """Verify .torrent parsing, piece sizing, and safety checks."""

    def test_single_file_metadata_and_verification(self) -> None:
        content = b"01234567abcdefghXYZ"  # 19 bytes -> 8 + 8 + 3
        with tempfile.TemporaryDirectory() as tmp_dir:
            torrent_path = Path(tmp_dir) / "sample.torrent"
            _make_single_file_torrent(torrent_path, content, piece_length=8)

            meta = load_torrent(torrent_path)

            self.assertEqual(meta.name, "sample.bin")
            self.assertFalse(meta.is_multi_file)
            self.assertEqual(meta.num_pieces, 3)
            self.assertEqual(meta.total_length, 19)
            self.assertEqual(meta.piece_size(0), 8)
            self.assertEqual(meta.piece_size(2), 3)
            self.assertTrue(meta.verify_piece(0, b"01234567"))
            self.assertFalse(meta.verify_piece(0, b"wrongdat"))
            self.assertEqual(
                meta.trackers,
                (
                    "https://tracker.example.com/announce",
                    "http://backup.example.com/announce",
                ),
            )

    def test_rejects_path_traversal_in_multifile_torrent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            torrent_path = Path(tmp_dir) / "bad.torrent"
            torrent_dict = {
                b"announce": b"http://tracker.example.com/announce",
                b"info": {
                    b"name": b"bundle",
                    b"piece length": 8,
                    b"pieces": hashlib.sha1(b"1234").digest(),
                    b"files": [
                        {b"length": 4, b"path": [b"..", b"escape.txt"]},
                    ],
                },
            }
            torrent_path.write_bytes(bencode(torrent_dict))

            with self.assertRaises(TorrentError):
                load_torrent(torrent_path)

    def test_loads_repo_sample_torrents(self) -> None:
        ubuntu = Path("torrents/ubuntu-25.10-live-server-amd64.iso.torrent")
        if ubuntu.exists():
            meta = load_torrent(ubuntu)
            self.assertEqual(meta.num_pieces, 8711)
            self.assertFalse(meta.is_multi_file)

        hiroshima = Path("torrents/TheEffectsOfTheAtomicBombOnHiroshima.torrent")
        if hiroshima.exists():
            meta = load_torrent(hiroshima)
            self.assertEqual(meta.num_pieces, 4691)
            self.assertTrue(meta.is_multi_file)


if __name__ == "__main__":
    unittest.main()
