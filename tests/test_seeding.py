"""Unit and end-to-end tests for seeding, uploading, and tit-for-tat choking."""

import asyncio
import hashlib
from pathlib import Path
import tempfile
import unittest

from torrender.bencode import bencode
from torrender.downloader import TorrentDownloader, download_torrent
from torrender.peer import PeerConnection
from torrender.protocol import MessageId
from torrender.storage import PieceStorage
from torrender.torrent import TorrentMetadata, load_torrent
from torrender.tracker import PeerAddress


def _make_torrent(tmp_dir: Path, payload: bytes, piece_length: int) -> TorrentMetadata:
    hashes = b"".join(
        hashlib.sha1(payload[i:i + piece_length]).digest()
        for i in range(0, len(payload), piece_length)
    )
    path = tmp_dir / "seed.torrent"
    path.write_bytes(
        bencode(
            {
                b"announce": b"http://127.0.0.1:9999/announce",
                b"info": {
                    b"name": b"seed.bin",
                    b"piece length": piece_length,
                    b"pieces": hashes,
                    b"length": len(payload),
                },
            }
        )
    )
    return load_torrent(path)


class TestSeedingAndChoking(unittest.IsolatedAsyncioTestCase):
    """Verify block serving, full seeder-to-leecher transfer, and tit-for-tat."""

    def test_storage_read_block_and_bounds(self) -> None:
        payload = b"0123456789ABCDEF"
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            meta = _make_torrent(tmp, payload, piece_length=8)
            out = tmp / "seed.bin"
            out.write_bytes(payload)
            storage = PieceStorage(meta, out)

            self.assertEqual(storage.read_block(0, 2, 4), b"2345")
            self.assertEqual(storage.read_block(1, 0, 8), b"89ABCDEF")
            with self.assertRaises(ValueError):
                storage.read_block(1, 4, 8)

    async def test_seeder_serves_leecher_over_tcp(self) -> None:
        payload = (b"SeederPayloadData!" * 2200)[:36 * 1024]
        piece_length = 16 * 1024

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            meta = _make_torrent(tmp, payload, piece_length)

            seed_file = tmp / "seeder.bin"
            seed_file.write_bytes(payload)
            leech_file = tmp / "leecher.bin"

            seeder = TorrentDownloader(
                metadata=meta,
                peers=[],
                destination=seed_file,
                listen_port=0,
                seed=True,
                seed_duration=3.0,
            )
            server = await seeder._start_peer_server()
            self.assertIsNotNone(server)
            assert server is not None
            seed_port = server.sockets[0].getsockname()[1]

            try:
                # Run seeder's choke/seed loop alongside a leecher downloading from it.
                async def seed_task_fn() -> None:
                    await seeder._seed_loop()

                seeder._start_time = 0.0
                seed_task = asyncio.create_task(seed_task_fn())
                try:
                    ok = await download_torrent(
                        metadata=meta,
                        peers=[PeerAddress("127.0.0.1", seed_port)],
                        destination=leech_file,
                        max_peers=2,
                    )
                    self.assertTrue(ok)
                    self.assertEqual(leech_file.read_bytes(), payload)
                    self.assertGreater(seeder.session_uploaded_bytes, 0)
                finally:
                    seed_task.cancel()
                    await asyncio.gather(seed_task, return_exceptions=True)
            finally:
                server.close()
                await server.wait_closed()

    async def test_tit_for_tat_choking_prefers_top_contributors(self) -> None:
        payload = b"ChokeAlgoTest!" * 512
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            meta = _make_torrent(tmp, payload, piece_length=len(payload))
            dl = TorrentDownloader(metadata=meta, peers=[], destination=tmp / "t.bin")

            sent_messages: dict[int, list[bytes]] = {i: [] for i in range(6)}
            peers: list[PeerConnection] = []
            for idx, contrib in enumerate([100, 5000, 3000, 4000, 2000, 50]):
                peer = PeerConnection(
                    PeerAddress("127.0.0.1", 6880 + idx),
                    meta.info_hash,
                    dl.peer_id,
                    meta.num_pieces,
                )
                peer.connected = True
                peer.peer_interested = True
                peer.bytes_downloaded_from_peer = contrib

                async def fake_send(data: bytes, bucket: int = idx) -> None:
                    sent_messages[bucket].append(data)

                peer._send_bytes = fake_send  # type: ignore[method-assign]
                peers.append(peer)

            dl.active_peers = peers
            await dl._rebalance_chokes()

            # Top 4 contributors (indices 1, 3, 2, 4) + 1 optimistic (index 0) -> 5 unchoked,
            # while index 5 (lowest contributor, 50 bytes) stays choked.
            unchoked = [i for i, p in enumerate(peers) if not p.am_choking]
            self.assertEqual(set(unchoked[:4]), {0, 1, 2, 3})
            self.assertIn(4, unchoked)
            self.assertTrue(peers[5].am_choking)
            self.assertTrue(
                any(msg[4] == int(MessageId.UNCHOKE) for msg in sent_messages[1])
            )


if __name__ == "__main__":
    unittest.main()
