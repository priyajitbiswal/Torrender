"""Unit tests for the built-in web dashboard server and JSON API."""

import hashlib
import json
from pathlib import Path
import tempfile
import unittest
import urllib.error
import urllib.request

from torrender.bencode import bencode
from torrender.downloader import TorrentDownloader
from torrender.torrent import load_torrent
from torrender.web import DashboardServer, DownloadSessionState


class TestWebDashboard(unittest.TestCase):
    """Verify HTML serving, status snapshots, and input validation."""

    def test_serves_dashboard_and_idle_status(self) -> None:
        state = DownloadSessionState()
        with DashboardServer(state, port=0) as server:
            with urllib.request.urlopen(f"{server.url}/", timeout=3.0) as resp:
                self.assertEqual(resp.status, 200)
                html = resp.read().decode("utf-8")
                self.assertIn("Torrender Dashboard", html)

            with urllib.request.urlopen(f"{server.url}/api/status", timeout=3.0) as resp:
                self.assertEqual(resp.status, 200)
                payload = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(payload["status"], "idle")
                self.assertEqual(payload["num_pieces"], 0)
                self.assertIsInstance(payload["available_torrents"], list)

    def test_status_reflects_attached_downloader(self) -> None:
        raw = b"HelloWorld123456"
        pieces = hashlib.sha1(raw[:8]).digest() + hashlib.sha1(raw[8:]).digest()

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            torrent_path = tmp / "web.torrent"
            torrent_path.write_bytes(
                bencode(
                    {
                        b"announce": b"http://tracker.example.com/announce",
                        b"info": {
                            b"name": b"web.bin",
                            b"piece length": 8,
                            b"pieces": pieces,
                            b"length": len(raw),
                        },
                    }
                )
            )
            metadata = load_torrent(torrent_path)
            downloader = TorrentDownloader(metadata, peers=[], destination=tmp / "web.bin")
            downloader.completed_pieces = {0}
            downloader.completed_bytes = 8

            state = DownloadSessionState()
            state.attach_active_download(metadata, downloader)

            with DashboardServer(state, port=0) as server:
                with urllib.request.urlopen(f"{server.url}/api/status", timeout=3.0) as resp:
                    payload = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(payload["status"], "downloading")
                    self.assertEqual(payload["name"], "web.bin")
                    self.assertEqual(payload["completed_count"], 1)
                    self.assertEqual(payload["num_pieces"], 2)
                    self.assertEqual(payload["piece_states"], [2, 0])

    def test_start_endpoint_rejects_missing_torrent(self) -> None:
        state = DownloadSessionState()
        with DashboardServer(state, port=0) as server:
            for payload in (
                {"torrent_file": ""},
                {"torrent_file": "magnet:?xt=urn:btih:badhash"},
                {"torrent_file": "torrents/ubuntu-25.10-live-server-amd64.iso.torrent", "max_speed": "-5"},
            ):
                req = urllib.request.Request(
                    f"{server.url}/api/start",
                    data=json.dumps(payload).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(req, timeout=3.0)
                self.assertEqual(ctx.exception.code, 400)


if __name__ == "__main__":
    unittest.main()
