"""Main entry point for the Torrender BitTorrent client."""

import asyncio
from .tracker import get_peers_from_tracker
from .downloader import download_from_peers_async

TORRENT_FILE = 'torrents/ubuntu-25.10-live-server-amd64.iso.torrent'
OUTPUT_FILE = 'ubuntu-25.10-live-server-amd64.iso'
MAX_PEERS = 50


async def _run():
    try:
        peers = get_peers_from_tracker(TORRENT_FILE)
    except FileNotFoundError:
        print(f"Error: Torrent file not found: {TORRENT_FILE}")
        return
    except ValueError as e:
        print(f"Error: {e}")
        return

    if not peers:
        print("No peers found. Exiting...")
        return

    print(f"Found {len(peers)} peers")
    success = await download_from_peers_async(TORRENT_FILE, peers, OUTPUT_FILE, max_peers=MAX_PEERS)
    print("Download successful!" if success else "Download failed or incomplete")


def main():
    """CLI entry point."""
    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        print("\nDownload interrupted by user")
