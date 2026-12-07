"""Concurrent multi-peer torrent download coordinator.

``TorrentDownloader`` runs a pool of async peer workers that pull addresses from
a shared queue, pick pieces using rarest-first + endgame scheduling, verify
SHA-1 hashes, and write verified pieces straight to disk via ``PieceStorage``.
"""

import asyncio
from collections import deque
from collections.abc import Callable, Sequence
import logging
from pathlib import Path
import time
from typing import Any

from .peer import PeerConnection
from .protocol import RateLimiter, generate_peer_id
from .storage import PieceStorage
from .torrent import TorrentMetadata, load_torrent
from .tracker import PeerAddress, TrackerError, discover_peers

logger = logging.getLogger(__name__)

MAX_RECONNECT_ATTEMPTS = 2
MAX_REANNOUNCE_ATTEMPTS = 2


def format_speed(bytes_per_second: float) -> str:
    """Format a transfer rate in human-readable B/s, KiB/s, or MiB/s."""
    if bytes_per_second <= 0:
        return "0 B/s"
    if bytes_per_second < 1024:
        return f"{bytes_per_second:.0f} B/s"
    if bytes_per_second < 1024 * 1024:
        return f"{bytes_per_second / 1024:.1f} KiB/s"
    return f"{bytes_per_second / (1024 * 1024):.2f} MiB/s"


def format_eta(seconds: float | None) -> str:
    """Format an estimated time remaining in seconds as ``1h 05m`` or ``2m 10s``."""
    if seconds is None or seconds < 0:
        return "--"

    total_seconds = int(seconds)
    hours, remainder = divmod(total_seconds, 3600)
    minutes, secs = divmod(remainder, 60)

    if hours > 0:
        return f"{hours}h {minutes:02d}m"
    if minutes > 0:
        return f"{minutes}m {secs:02d}s"
    return f"{secs}s"


def _normalize_peers(
    peers: Sequence[PeerAddress | tuple[str, int]],
) -> list[PeerAddress]:
    """Convert raw ``(ip, port)`` tuples or ``PeerAddress`` objects uniformly."""
    normalized: list[PeerAddress] = []
    for peer in peers:
        if isinstance(peer, PeerAddress):
            normalized.append(peer)
        else:
            ip, port = peer
            normalized.append(PeerAddress(ip=ip, port=port))
    return list(dict.fromkeys(normalized))


class TorrentDownloader:
    """Coordinates concurrent piece downloads across multiple BitTorrent peers."""

    def __init__(
        self,
        metadata: TorrentMetadata,
        peers: Sequence[PeerAddress | tuple[str, int]],
        destination: str | Path,
        max_peers: int = 50,
        peer_id: bytes | None = None,
        reconnect_delay: float = 2.0,
        allow_reannounce: bool = True,
        peer_refresher: Callable[[], list[PeerAddress]] | None = None,
        sequential: bool = False,
        max_download_rate: int | None = None,
    ) -> None:
        self.metadata = metadata
        self.peers = _normalize_peers(peers)
        self.max_peers = max(1, max_peers)
        self.peer_id = peer_id or generate_peer_id()
        self.reconnect_delay = reconnect_delay
        self.allow_reannounce = allow_reannounce
        self._peer_refresher = peer_refresher
        self.sequential = sequential
        self.max_download_rate = max_download_rate
        self.rate_limiter = RateLimiter(max_download_rate) if max_download_rate else None
        self.storage = PieceStorage(metadata, destination)

        # Shared coordinator state protected by a single lock.
        self._state_lock = asyncio.Lock()
        self.completed_pieces: set[int] = self.storage.scan_existing_pieces()
        self.completed_bytes = sum(
            self.metadata.piece_size(idx) for idx in self.completed_pieces
        )
        self.session_downloaded_bytes = 0
        self._start_time: float | None = None

        self._in_progress_counts: dict[int, int] = {}
        self._persisting_pieces: set[int] = set()
        self.active_peers: list[PeerConnection] = []

        self._peer_queue: deque[PeerAddress] = deque(self.peers)
        self._known_peers: set[PeerAddress] = set(self.peers)
        self._reconnect_attempts: dict[PeerAddress, int] = {}

    @property
    def is_complete(self) -> bool:
        """Return True once every piece has been verified and saved to disk."""
        return len(self.completed_pieces) == self.metadata.num_pieces

    def _is_endgame_locked(self) -> bool:
        """Return True when every remaining piece is already assigned to at least one peer."""
        missing_unassigned = 0
        for piece_index in range(self.metadata.num_pieces):
            if (
                piece_index not in self.completed_pieces
                and self._in_progress_counts.get(piece_index, 0) == 0
            ):
                missing_unassigned += 1
        return missing_unassigned == 0 and not self.is_complete

    async def _claim_next_piece(
        self,
        peer: PeerConnection,
        excluded_endgame: set[int],
    ) -> tuple[int | None, bool]:
        """Select and claim the rarest missing piece, falling back to endgame mode.

        Returns ``(piece_index, is_endgame)``.
        """
        async with self._state_lock:
            # Normal mode: sequential (lowest index) or rarest-first selection.
            best_piece: int | None = None
            lowest_availability = len(self.active_peers) + 1

            for piece_index in range(self.metadata.num_pieces):
                if (
                    piece_index in self.completed_pieces
                    or self._in_progress_counts.get(piece_index, 0) > 0
                    or not peer.bitfield.has_piece(piece_index)
                ):
                    continue

                if self.sequential:
                    best_piece = piece_index
                    break

                availability = sum(
                    1 for active in self.active_peers if active.bitfield.has_piece(piece_index)
                )
                if availability < lowest_availability:
                    lowest_availability = availability
                    best_piece = piece_index
                    if availability == 1:
                        break

            if best_piece is not None:
                self._in_progress_counts[best_piece] = 1
                return best_piece, False

            # Endgame mode: when all remaining pieces are already in flight,
            # allow idle peers to request duplicates so slow peers don't stall us.
            if not self._is_endgame_locked():
                return None, False

            endgame_piece: int | None = None
            fewest_workers = float("inf")
            for piece_index, worker_count in self._in_progress_counts.items():
                if (
                    piece_index in self.completed_pieces
                    or piece_index in self._persisting_pieces
                    or piece_index in excluded_endgame
                    or not peer.bitfield.has_piece(piece_index)
                ):
                    continue
                if worker_count < fewest_workers:
                    fewest_workers = worker_count
                    endgame_piece = piece_index

            if endgame_piece is not None:
                self._in_progress_counts[endgame_piece] += 1
                return endgame_piece, True

            return None, False

    async def _release_piece(self, piece_index: int) -> None:
        """Decrement the active worker count for an unfinished or invalid piece."""
        async with self._state_lock:
            remaining = self._in_progress_counts.get(piece_index, 0) - 1
            if remaining > 0:
                self._in_progress_counts[piece_index] = remaining
            else:
                self._in_progress_counts.pop(piece_index, None)

    async def _save_verified_piece(self, piece_index: int, data: bytes) -> bool:
        """Write ``data`` to disk if not already saved by another worker."""
        async with self._state_lock:
            if (
                piece_index in self.completed_pieces
                or piece_index in self._persisting_pieces
            ):
                self._in_progress_counts.pop(piece_index, None)
                return False
            self._persisting_pieces.add(piece_index)

        try:
            await self.storage.write_piece_async(piece_index, data)
        finally:
            async with self._state_lock:
                self._persisting_pieces.discard(piece_index)

        async with self._state_lock:
            self._in_progress_counts.pop(piece_index, None)
            if piece_index in self.completed_pieces:
                return False
            self.completed_pieces.add(piece_index)
            piece_len = len(data)
            self.completed_bytes += piece_len
            self.session_downloaded_bytes += piece_len
            return True

    async def _next_peer_address(self) -> PeerAddress | None:
        """Pop the next candidate peer address from the pool."""
        async with self._state_lock:
            if self._peer_queue:
                return self._peer_queue.popleft()
            return None

    async def _schedule_reconnect(self, address: PeerAddress) -> None:
        """Re-queue a previously working peer with backoff up to the retry limit."""
        async with self._state_lock:
            attempts = self._reconnect_attempts.get(address, 0)
            if attempts >= MAX_RECONNECT_ATTEMPTS or self.is_complete:
                return
            self._reconnect_attempts[address] = attempts + 1
            delay = self.reconnect_delay * (attempts + 1)

        logger.debug(
            "Re-queuing %s for reconnect in %.1fs (attempt %d/%d)",
            address,
            delay,
            attempts + 1,
            MAX_RECONNECT_ATTEMPTS,
        )
        await asyncio.sleep(delay)

        async with self._state_lock:
            if not self.is_complete:
                self._peer_queue.append(address)

    async def _run_peer_session(self, address: PeerAddress) -> bool:
        """Connect to ``address`` and download pieces.

        Returns True if the handshake succeeded (so reconnects are worthwhile if
        the connection later drops), or False if the peer was unreachable.
        """
        peer = PeerConnection(
            address=address,
            info_hash=self.metadata.info_hash,
            peer_id=self.peer_id,
            num_pieces=self.metadata.num_pieces,
        )

        if not await peer.connect() or not await peer.handshake():
            await peer.close()
            return False

        await peer.read_initial_messages()
        self.active_peers.append(peer)
        logger.info("Connected to peer %s", address)

        attempted_endgame: set[int] = set()
        try:
            while not self.is_complete:
                piece_index, is_endgame = await self._claim_next_piece(peer, attempted_endgame)
                if piece_index is None:
                    # Wait briefly for HAVE updates or remaining endgame pieces.
                    await asyncio.sleep(0.5)
                    message = await peer.receive_message(timeout=0.2)
                    if not peer.connected:
                        break
                    if message is not None:
                        peer.apply_state_message(message)
                    continue

                if is_endgame:
                    attempted_endgame.add(piece_index)

                piece_size = self.metadata.piece_size(piece_index)
                piece_data = await peer.download_piece(
                    piece_index, piece_size, rate_limiter=self.rate_limiter
                )

                if piece_data is None:
                    await self._release_piece(piece_index)
                    if not peer.connected:
                        break
                    await asyncio.sleep(0.5)
                    continue

                if not self.metadata.verify_piece(piece_index, piece_data):
                    logger.warning(
                        "Piece %d from %s failed SHA-1 verification",
                        piece_index,
                        address,
                    )
                    await self._release_piece(piece_index)
                    continue

                saved_new = await self._save_verified_piece(piece_index, piece_data)
                if saved_new:
                    attempted_endgame.discard(piece_index)
                    logger.debug(
                        "Saved piece %d from %s (%d/%d)",
                        piece_index,
                        address,
                        len(self.completed_pieces),
                        self.metadata.num_pieces,
                    )
        except (ConnectionError, OSError):
            logger.debug("Lost connection to %s", address)
        except asyncio.CancelledError:
            raise
        finally:
            if peer in self.active_peers:
                self.active_peers.remove(peer)
            await peer.close()

        return True

    async def _worker_loop(self) -> None:
        """Pull peers from the queue and run sessions until complete or exhausted."""
        while not self.is_complete:
            address = await self._next_peer_address()
            if address is None:
                return

            had_session = await self._run_peer_session(address)
            if had_session and not self.is_complete:
                await self._schedule_reconnect(address)

    async def _try_reannounce(self) -> int:
        """Fetch fresh peers from trackers and enqueue any new endpoints."""
        if not self.allow_reannounce:
            return 0

        try:
            if self._peer_refresher is not None:
                fresh_peers = await asyncio.to_thread(self._peer_refresher)
            else:
                fresh_peers = await asyncio.to_thread(
                    discover_peers,
                    self.metadata,
                    self.peer_id,
                    6881,
                    max(self.max_peers * 2, 50),
                    5.0,
                )
        except TrackerError as exc:
            logger.debug("Tracker re-announce failed: %s", exc)
            return 0

        added = 0
        async with self._state_lock:
            for peer in _normalize_peers(fresh_peers):
                if peer not in self._known_peers:
                    self._known_peers.add(peer)
                    self._peer_queue.append(peer)
                    added += 1

        if added:
            logger.info("Re-announce discovered %d new peers", added)
        return added

    def get_progress_snapshot(self) -> dict[str, Any]:
        """Return a thread-safe snapshot of current progress, speed, ETA, and peers."""
        elapsed = (
            max(0.1, time.monotonic() - self._start_time)
            if self._start_time is not None
            else 0.1
        )
        speed = self.session_downloaded_bytes / elapsed if self._start_time is not None else 0.0
        remaining_bytes = max(0, self.metadata.total_length - self.completed_bytes)
        eta_seconds = (remaining_bytes / speed) if speed > 0 else None

        completed = set(self.completed_pieces)
        in_progress = set(self._in_progress_counts.keys())
        done_count = len(completed)
        percent = (done_count / self.metadata.num_pieces) * 100

        peers_snapshot = [
            {
                "address": str(peer.address),
                "available_pieces": peer.bitfield.count_available(),
                "choking": peer.peer_choking,
            }
            for peer in list(self.active_peers)
        ]

        # Build compact per-piece status codes (0=missing, 1=in_progress, 2=done).
        piece_states = [
            2 if idx in completed else (1 if idx in in_progress else 0)
            for idx in range(self.metadata.num_pieces)
        ]

        return {
            "completed_count": done_count,
            "in_progress_count": len(in_progress),
            "num_pieces": self.metadata.num_pieces,
            "completed_bytes": self.completed_bytes,
            "total_length": self.metadata.total_length,
            "percent": round(percent, 2),
            "speed_bps": speed,
            "speed_text": format_speed(speed),
            "eta_text": format_eta(eta_seconds),
            "active_peers": peers_snapshot,
            "piece_states": piece_states,
        }

    def _log_progress(self) -> None:
        """Log piece progress, percentage, transfer speed, ETA, and active peers."""
        snap = self.get_progress_snapshot()
        logger.info(
            "Progress: %d/%d pieces (%.1f%%) | %s | ETA %s | %d active peers",
            snap["completed_count"],
            snap["num_pieces"],
            snap["percent"],
            snap["speed_text"],
            snap["eta_text"],
            len(snap["active_peers"]),
        )

    async def download(self) -> bool:
        """Download all missing pieces concurrently and return True if complete."""
        total_mb = self.metadata.total_length / (1024 * 1024)
        logger.info(
            "Starting '%s' (%d pieces, %.2f MiB)",
            self.metadata.name,
            self.metadata.num_pieces,
            total_mb,
        )

        if self.is_complete:
            logger.info("All %d pieces are already verified on disk", self.metadata.num_pieces)
            return True

        if not self._peer_queue:
            logger.error("No peers available to download from")
            return False

        self._start_time = time.monotonic()
        reannounce_count = 0

        while not self.is_complete:
            async with self._state_lock:
                queue_size = len(self._peer_queue)
            if queue_size == 0:
                if reannounce_count >= MAX_REANNOUNCE_ATTEMPTS:
                    break
                reannounce_count += 1
                added = await self._try_reannounce()
                if added == 0:
                    break
                queue_size = added

            worker_count = min(self.max_peers, queue_size)
            tasks = [
                asyncio.create_task(self._worker_loop())
                for _ in range(worker_count)
            ]

            try:
                while not self.is_complete and any(not task.done() for task in tasks):
                    await asyncio.sleep(1.0)
                    self._log_progress()
            finally:
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

        if self.is_complete:
            logger.info("Download complete! Saved to '%s'", self.storage.destination)
            return True

        logger.warning(
            "Download incomplete: %d/%d pieces",
            len(self.completed_pieces),
            self.metadata.num_pieces,
        )
        return False


async def download_torrent(
    metadata: TorrentMetadata,
    peers: Sequence[PeerAddress | tuple[str, int]],
    destination: str | Path,
    max_peers: int = 50,
    peer_id: bytes | None = None,
    sequential: bool = False,
    max_download_rate: int | None = None,
) -> bool:
    """Download a parsed ``TorrentMetadata`` into ``destination``."""
    downloader = TorrentDownloader(
        metadata=metadata,
        peers=peers,
        destination=destination,
        max_peers=max_peers,
        peer_id=peer_id,
        sequential=sequential,
        max_download_rate=max_download_rate,
    )
    return await downloader.download()


async def download_from_peers_async(
    torrent_file: str | Path,
    peers: Sequence[PeerAddress | tuple[str, int]],
    output_file: str | Path,
    max_peers: int = 50,
) -> bool:
    """Load ``torrent_file`` and download it concurrently from ``peers``."""
    metadata = load_torrent(torrent_file)
    return await download_torrent(
        metadata=metadata,
        peers=peers,
        destination=output_file,
        max_peers=max_peers,
    )
