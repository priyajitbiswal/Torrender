"""Command-line interface for the Torrender BitTorrent client."""

import argparse
import asyncio
from collections.abc import Sequence
import logging
from pathlib import Path

from .downloader import TorrentDownloader, resolve_source_and_peers
from .magnet import MagnetError
from .protocol import generate_peer_id, parse_byte_rate
from .torrent import TorrentError
from .tracker import TrackerError
from .web import DashboardServer, DownloadSessionState

logger = logging.getLogger(__name__)


def build_parser() -> argparse.ArgumentParser:
    """Create and configure the CLI argument parser."""
    parser = argparse.ArgumentParser(
        prog="torrender",
        description="Lightweight educational BitTorrent client written in Python.",
    )
    parser.add_argument(
        "source",
        nargs="?",
        type=str,
        default=None,
        help="Path to a .torrent file or a magnet:? URI (optional when using --web).",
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
        help="TCP port number for inbound peers and tracker announces (default: 6881).",
    )
    parser.add_argument(
        "--sequential",
        action="store_true",
        help="Download pieces in order (useful for streaming media).",
    )
    parser.add_argument(
        "--max-speed",
        type=str,
        default=None,
        help="Download speed limit, e.g. '2M' or '500K'.",
    )
    parser.add_argument(
        "--max-upload-speed",
        type=str,
        default=None,
        help="Upload speed limit, e.g. '1M' or '250K'.",
    )
    parser.add_argument(
        "--seed",
        action="store_true",
        help="Continue seeding pieces to other peers after download finishes.",
    )
    parser.add_argument(
        "--no-dht",
        action="store_true",
        help="Disable BEP 5 DHT trackerless peer discovery.",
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
    """Resolve metadata & peers (torrent/magnet + trackers/DHT) and start transfer."""
    peer_id = generate_peer_id()
    if web_state is not None:
        web_state.set_status("discovering")

    try:
        max_download_rate = parse_byte_rate(args.max_speed)
        max_upload_rate = parse_byte_rate(args.max_upload_speed)
        metadata, peers = await resolve_source_and_peers(
            source=args.source,
            peer_id=peer_id,
            port=args.port,
            numwant=max(args.max_peers * 2, 50),
            use_dht=not args.no_dht,
        )
    except (TorrentError, MagnetError, TrackerError, ValueError) as exc:
        logger.error("%s", exc)
        if web_state is not None:
            web_state.set_status("failed", str(exc))
        return 1

    if not peers and not args.seed:
        logger.error("No peers found via trackers or DHT.")
        if web_state is not None:
            web_state.set_status("failed", "No peers found via trackers or DHT.")
        return 1

    destination = args.output if args.output is not None else Path(metadata.name)
    logger.info("Discovered %d unique peers for '%s'", len(peers), metadata.name)

    downloader = TorrentDownloader(
        metadata=metadata,
        peers=peers,
        destination=destination,
        max_peers=args.max_peers,
        peer_id=peer_id,
        sequential=args.sequential,
        max_download_rate=max_download_rate,
        max_upload_rate=max_upload_rate,
        listen_port=args.port,
        seed=args.seed,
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

    if args.source is None and not args.web:
        parser.error("Provide a .torrent file or magnet URI, or pass --web for the dashboard.")

    _configure_logging(args.verbose)
    web_state = DownloadSessionState() if args.web else None

    try:
        if args.web and web_state is not None:
            with DashboardServer(web_state, port=args.web_port):
                if args.source is None:
                    return asyncio.run(_serve_web_only())
                return asyncio.run(_run_download(args, web_state=web_state))
        return asyncio.run(_run_download(args))
    except KeyboardInterrupt:
        print("\nStopped by user. Any verified pieces remain saved on disk.")
        return 130
