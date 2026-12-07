"""Command-line interface for the Torrender BitTorrent client."""

import argparse
import asyncio
from collections.abc import Sequence
import logging
from pathlib import Path

from .downloader import TorrentDownloader
from .protocol import generate_peer_id
from .torrent import TorrentError, load_torrent
from .tracker import TrackerError, discover_peers
from .web import DashboardServer, DownloadSessionState

logger = logging.getLogger(__name__)


def build_parser() -> argparse.ArgumentParser:
    """Create and configure the CLI argument parser."""
    parser = argparse.ArgumentParser(
        prog="torrender",
        description="Lightweight educational BitTorrent client written in Python.",
    )
    parser.add_argument(
        "torrent_file",
        nargs="?",
        type=Path,
        default=None,
        help="Path to the .torrent file to download (optional when using --web).",
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=None,
        help="Output file or directory (defaults to the torrent's name in current dir).",
    )
    parser.add_argument(
        "-p",
        "--max-peers",
        type=int,
        default=50,
        help="Maximum number of concurrent peer connections (default: 50).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=6881,
        help="TCP port number advertised to the tracker (default: 6881).",
    )
    parser.add_argument(
        "--web",
        action="store_true",
        help="Start the browser-based web dashboard UI.",
    )
    parser.add_argument(
        "--web-port",
        type=int,
        default=8080,
        help="Port for the web dashboard server (default: 8080).",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Enable detailed debug logging.",
    )
    return parser


def _configure_logging(verbose: bool) -> None:
    """Set up clean console logging."""
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%H:%M:%S",
    )


async def _run_download(
    args: argparse.Namespace,
    web_state: DownloadSessionState | None = None,
) -> int:
    """Load metadata, contact trackers, and run the concurrent downloader."""
    try:
        metadata = load_torrent(args.torrent_file)
    except TorrentError as exc:
        logger.error("%s", exc)
        if web_state is not None:
            web_state.set_status("failed", str(exc))
        return 1

    destination = args.output if args.output is not None else Path(metadata.name)
    peer_id = generate_peer_id()

    if web_state is not None:
        web_state.set_status("discovering")

    try:
        peers = discover_peers(
            metadata=metadata,
            peer_id=peer_id,
            port=args.port,
            numwant=max(args.max_peers * 2, 50),
        )
    except TrackerError as exc:
        logger.error("Tracker announce failed: %s", exc)
        if web_state is not None:
            web_state.set_status("failed", str(exc))
        return 1

    if not peers:
        logger.error("No peers returned by any tracker.")
        if web_state is not None:
            web_state.set_status("failed", "No peers returned by any tracker.")
        return 1

    logger.info("Discovered %d unique peers", len(peers))
    downloader = TorrentDownloader(
        metadata=metadata,
        peers=peers,
        destination=destination,
        max_peers=args.max_peers,
        peer_id=peer_id,
    )
    if web_state is not None:
        web_state.attach_active_download(metadata, downloader)

    success = await downloader.download()
    if web_state is not None:
        web_state.set_status("completed" if success else "failed")
    return 0 if success else 1


async def _serve_web_only() -> int:
    """Keep the event loop alive while the user drives downloads from the web UI."""
    logger.info("Dashboard running in interactive mode. Press Ctrl+C to stop.")
    while True:
        await asyncio.sleep(1.0)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point returning a POSIX-style exit code."""
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.torrent_file is None and not args.web:
        parser.error("Provide a torrent_file or pass --web to launch the dashboard.")

    _configure_logging(args.verbose)
    web_state = DownloadSessionState() if args.web else None

    try:
        if args.web and web_state is not None:
            with DashboardServer(web_state, port=args.web_port):
                if args.torrent_file is None:
                    return asyncio.run(_serve_web_only())
                return asyncio.run(_run_download(args, web_state=web_state))
        return asyncio.run(_run_download(args))
    except KeyboardInterrupt:
        print("\nStopped by user. Any verified pieces remain saved on disk.")
        return 130
