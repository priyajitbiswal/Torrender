"""Torrent metadata loader and piece verification helpers.

Parses ``.torrent`` files once into a clean ``TorrentMetadata`` object so the
tracker client, disk storage, and downloader all share the exact same model.
"""

from dataclasses import dataclass
import hashlib
from pathlib import Path

from .bencode import BencodeError, BencodeValue, bdecode, bencode


class TorrentError(ValueError):
    """Raised when a ``.torrent`` file is missing required or valid fields."""


@dataclass(frozen=True, slots=True)
class TorrentFileEntry:
    """Describes one output file within a torrent's byte stream."""

    relative_path: Path
    length: int
    offset: int


@dataclass(frozen=True, slots=True)
class TorrentMetadata:
    """Parsed metadata from a ``.torrent`` file."""

    name: str
    info_hash: bytes
    piece_length: int
    piece_hashes: tuple[bytes, ...]
    total_length: int
    announce: str | None
    announce_list: tuple[str, ...]
    files: tuple[TorrentFileEntry, ...]
    is_multi_file: bool

    @property
    def num_pieces(self) -> int:
        """Total number of pieces in this torrent."""
        return len(self.piece_hashes)

    @property
    def trackers(self) -> tuple[str, ...]:
        """Ordered, deduplicated tracker URLs to try (primary + announce-list)."""
        urls: list[str] = []
        seen: set[str] = set()

        for candidate in ([self.announce] if self.announce else []) + list(self.announce_list):
            if candidate and candidate not in seen:
                seen.add(candidate)
                urls.append(candidate)

        return tuple(urls)

    def piece_size(self, piece_index: int) -> int:
        """Return the exact byte size of ``piece_index`` (last piece may be smaller)."""
        if not 0 <= piece_index < self.num_pieces:
            raise IndexError(f"Piece index {piece_index} out of range (0..{self.num_pieces - 1})")
        if piece_index == self.num_pieces - 1:
            remainder = self.total_length - (piece_index * self.piece_length)
            return remainder
        return self.piece_length

    def verify_piece(self, piece_index: int, data: bytes) -> bool:
        """Return True if ``data`` matches the expected SHA-1 hash for ``piece_index``."""
        expected_hash = self.piece_hashes[piece_index]
        return hashlib.sha1(data).digest() == expected_hash


def _sanitize_relative_path(parts: list[bytes]) -> Path:
    """Build a safe relative Path from a list of bencoded path segments."""
    if not parts:
        raise TorrentError("File entry has an empty path list")

    clean_parts: list[str] = []
    for raw_part in parts:
        if not isinstance(raw_part, bytes):
            raise TorrentError("File path component must be bytes")
        segment = raw_part.decode("utf-8", errors="replace")
        # Prevent path traversal or writing outside the output folder.
        if not segment or segment in {".", ".."} or "/" in segment or "\\" in segment:
            raise TorrentError(f"Unsafe path component in torrent file: {segment!r}")
        clean_parts.append(segment)

    return Path(*clean_parts)


def _extract_announce_list(raw_torrent: dict[bytes, BencodeValue]) -> tuple[str, ...]:
    """Flatten ``announce-list`` tiers into a tuple of UTF-8 URL strings."""
    raw_tiers = raw_torrent.get(b"announce-list")
    if not isinstance(raw_tiers, list):
        return ()

    urls: list[str] = []
    for tier in raw_tiers:
        if not isinstance(tier, list):
            continue
        for url_bytes in tier:
            if isinstance(url_bytes, bytes):
                urls.append(url_bytes.decode("utf-8", errors="replace"))
    return tuple(urls)


def _extract_files(
    info: dict[bytes, BencodeValue],
    torrent_name: str,
) -> tuple[tuple[TorrentFileEntry, ...], int, bool]:
    """Parse either single-file (``length``) or multi-file (``files``) layout."""
    if b"length" in info:
        length = info[b"length"]
        if not isinstance(length, int) or length <= 0:
            raise TorrentError("Invalid single-file 'length' in info dictionary")
        entry = TorrentFileEntry(relative_path=Path(torrent_name), length=length, offset=0)
        return (entry,), length, False

    if b"files" in info:
        raw_files = info[b"files"]
        if not isinstance(raw_files, list) or not raw_files:
            raise TorrentError("Invalid or empty 'files' list in info dictionary")

        entries: list[TorrentFileEntry] = []
        offset = 0
        for file_dict in raw_files:
            if not isinstance(file_dict, dict):
                raise TorrentError("Each item in 'files' must be a dictionary")
            length = file_dict.get(b"length")
            path_parts = file_dict.get(b"path")
            if not isinstance(length, int) or length < 0:
                raise TorrentError("Invalid file length in multi-file torrent")
            if not isinstance(path_parts, list):
                raise TorrentError("Missing or invalid 'path' in multi-file torrent")

            rel_path = _sanitize_relative_path(path_parts)  # type: ignore[arg-type]
            entries.append(TorrentFileEntry(relative_path=rel_path, length=length, offset=offset))
            offset += length

        if offset <= 0:
            raise TorrentError("Total torrent size must be positive")
        return tuple(entries), offset, True

    raise TorrentError("Info dictionary must contain either 'length' or 'files'")


def build_metadata_from_info(
    raw_info: dict[bytes, BencodeValue],
    announce: str | None = None,
    announce_list: tuple[str, ...] = (),
) -> TorrentMetadata:
    """Validate an ``info`` dictionary and construct a ``TorrentMetadata`` object.

    Shared by both ``.torrent`` file loading and BEP 9 magnet metadata exchange.
    """
    raw_name = raw_info.get(b"name")
    if not isinstance(raw_name, bytes) or not raw_name:
        raise TorrentError("Torrent 'info' dictionary is missing 'name'")
    name = raw_name.decode("utf-8", errors="replace")

    piece_length = raw_info.get(b"piece length")
    if not isinstance(piece_length, int) or piece_length <= 0:
        raise TorrentError("Torrent 'info' dictionary has invalid 'piece length'")

    pieces_blob = raw_info.get(b"pieces")
    if not isinstance(pieces_blob, bytes) or not pieces_blob or len(pieces_blob) % 20 != 0:
        raise TorrentError("Torrent 'pieces' must be a non-empty multiple of 20 bytes")

    piece_hashes = tuple(
        pieces_blob[i:i + 20] for i in range(0, len(pieces_blob), 20)
    )
    files, total_length, is_multi_file = _extract_files(raw_info, name)

    # info_hash is the SHA-1 digest of the bencoded 'info' dictionary itself.
    info_hash = hashlib.sha1(bencode(raw_info)).digest()

    return TorrentMetadata(
        name=name,
        info_hash=info_hash,
        piece_length=piece_length,
        piece_hashes=piece_hashes,
        total_length=total_length,
        announce=announce,
        announce_list=announce_list,
        files=files,
        is_multi_file=is_multi_file,
    )


def load_torrent(path: str | Path) -> TorrentMetadata:
    """Read, validate, and parse a ``.torrent`` file into ``TorrentMetadata``."""
    torrent_path = Path(path)
    try:
        raw_bytes = torrent_path.read_bytes()
    except OSError as exc:
        raise TorrentError(f"Could not read torrent file '{torrent_path}': {exc}") from exc

    try:
        decoded = bdecode(raw_bytes)
    except BencodeError as exc:
        raise TorrentError(f"Invalid bencode in '{torrent_path}': {exc}") from exc

    if not isinstance(decoded, dict):
        raise TorrentError("Top-level torrent data must be a dictionary")

    raw_info = decoded.get(b"info")
    if not isinstance(raw_info, dict):
        raise TorrentError("Torrent file is missing a valid 'info' dictionary")

    raw_announce = decoded.get(b"announce")
    announce = raw_announce.decode("utf-8", errors="replace") if isinstance(raw_announce, bytes) else None
    announce_list = _extract_announce_list(decoded)

    return build_metadata_from_info(
        raw_info=raw_info,
        announce=announce,
        announce_list=announce_list,
    )
