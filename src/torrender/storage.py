"""Disk storage and resume verification for downloaded torrent pieces.

Instead of holding an entire multi-gigabyte download in memory, ``PieceStorage``
maps each piece's global byte range onto the output file(s) on disk and writes
verified pieces immediately.
"""

import asyncio
import logging
from pathlib import Path

from .torrent import TorrentFileEntry, TorrentMetadata

logger = logging.getLogger(__name__)


class PieceStorage:
    """Reads and writes verified pieces directly to single- or multi-file targets."""

    def __init__(self, metadata: TorrentMetadata, destination: str | Path) -> None:
        self.metadata = metadata
        self.destination = Path(destination)
        self._write_lock = asyncio.Lock()
        self._targets, self._had_existing_files = self._resolve_and_prepare_targets()

    def _resolve_and_prepare_targets(
        self,
    ) -> tuple[list[tuple[Path, TorrentFileEntry]], bool]:
        """Determine output file paths on disk and ensure they are ready for I/O."""
        targets: list[tuple[Path, TorrentFileEntry]] = []

        if self.metadata.is_multi_file:
            base_dir = self.destination
            for entry in self.metadata.files:
                targets.append((base_dir / entry.relative_path, entry))
        else:
            entry = self.metadata.files[0]
            # If the caller passed an existing directory, place the file inside it.
            target_path = (
                self.destination / entry.relative_path
                if self.destination.is_dir()
                else self.destination
            )
            targets.append((target_path, entry))

        had_existing = any(path.exists() for path, _ in targets)

        for path, entry in targets:
            path.parent.mkdir(parents=True, exist_ok=True)
            if not path.exists():
                with path.open("wb") as handle:
                    handle.truncate(entry.length)
            elif path.stat().st_size < entry.length:
                with path.open("r+b") as handle:
                    handle.truncate(entry.length)

        return targets, had_existing

    def _read_range(self, global_offset: int, length: int) -> bytes:
        """Read ``length`` bytes starting at ``global_offset`` across target files."""
        range_end = global_offset + length
        chunks: list[bytes] = []

        for path, entry in self._targets:
            entry_end = entry.offset + entry.length
            if entry_end <= global_offset or entry.offset >= range_end:
                continue

            overlap_start = max(global_offset, entry.offset)
            overlap_end = min(range_end, entry_end)
            file_offset = overlap_start - entry.offset
            read_size = overlap_end - overlap_start

            with path.open("rb") as handle:
                handle.seek(file_offset)
                chunks.append(handle.read(read_size))

        return b"".join(chunks)

    def _write_range(self, global_offset: int, data: bytes) -> None:
        """Write ``data`` starting at ``global_offset`` across target files."""
        range_end = global_offset + len(data)
        data_cursor = 0

        for path, entry in self._targets:
            entry_end = entry.offset + entry.length
            if entry_end <= global_offset or entry.offset >= range_end:
                continue

            overlap_start = max(global_offset, entry.offset)
            overlap_end = min(range_end, entry_end)
            file_offset = overlap_start - entry.offset
            write_size = overlap_end - overlap_start

            chunk = data[data_cursor:data_cursor + write_size]
            with path.open("r+b") as handle:
                handle.seek(file_offset)
                handle.write(chunk)

            data_cursor += write_size

    def read_piece(self, piece_index: int) -> bytes:
        """Read the bytes currently stored on disk for ``piece_index``."""
        offset = piece_index * self.metadata.piece_length
        size = self.metadata.piece_size(piece_index)
        return self._read_range(offset, size)

    def read_block(self, piece_index: int, begin: int, length: int) -> bytes:
        """Read a slice of a piece from disk for serving a peer's REQUEST."""
        piece_size = self.metadata.piece_size(piece_index)
        if begin < 0 or length <= 0 or begin + length > piece_size:
            raise ValueError(
                f"Invalid block range for piece {piece_index}: begin={begin}, length={length}"
            )
        offset = (piece_index * self.metadata.piece_length) + begin
        return self._read_range(offset, length)

    async def read_block_async(self, piece_index: int, begin: int, length: int) -> bytes:
        """Read a block off the event loop thread for uploading to peers."""
        return await asyncio.to_thread(self.read_block, piece_index, begin, length)

    def write_piece(self, piece_index: int, data: bytes) -> None:
        """Write a verified piece to its exact byte offset on disk."""
        expected_size = self.metadata.piece_size(piece_index)
        if len(data) != expected_size:
            raise ValueError(
                f"Piece {piece_index} size mismatch: expected {expected_size}, got {len(data)}"
            )
        offset = piece_index * self.metadata.piece_length
        self._write_range(offset, data)
        self._had_existing_files = True

    async def write_piece_async(self, piece_index: int, data: bytes) -> None:
        """Serialize disk writes across async workers without blocking the event loop."""
        async with self._write_lock:
            await asyncio.to_thread(self.write_piece, piece_index, data)

    def scan_existing_pieces(self) -> set[int]:
        """Verify pieces already on disk so interrupted downloads can resume cleanly."""
        if not self._had_existing_files:
            return set()

        completed: set[int] = set()
        for piece_index in range(self.metadata.num_pieces):
            existing = self.read_piece(piece_index)
            if len(existing) == self.metadata.piece_size(piece_index) and (
                self.metadata.verify_piece(piece_index, existing)
            ):
                completed.add(piece_index)

        if completed:
            logger.info(
                "Resuming download: %d/%d pieces already verified on disk",
                len(completed),
                self.metadata.num_pieces,
            )
        return completed
