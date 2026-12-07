"""Lightweight zero-dependency web dashboard for Torrender.

Uses Python's standard library ``http.server`` to serve a live single-page
dashboard (``static/index.html``) plus JSON endpoints (``/api/status`` and
``/api/start``) for monitoring piece progress, speed, ETA, and connected peers.
"""

import asyncio
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import resources
import json
import logging
from pathlib import Path
import threading
from typing import Any

from .downloader import TorrentDownloader
from .protocol import generate_peer_id
from .torrent import TorrentError, TorrentMetadata, load_torrent
from .tracker import TrackerError, discover_peers

logger = logging.getLogger(__name__)


def _load_dashboard_html() -> bytes:
    """Read the bundled single-page HTML dashboard from package resources."""
    html_file = resources.files("torrender").joinpath("static/index.html")
    return html_file.read_bytes()


def _find_sample_torrents(search_dir: Path = Path("torrents")) -> list[str]:
    """List ``.torrent`` files in ``search_dir`` for quick selection in the UI."""
    if not search_dir.is_dir():
        return []
    return [str(path) for path in sorted(search_dir.glob("*.torrent"))]


class DownloadSessionState:
    """Thread-safe state container shared between the downloader and HTTP server."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.status: str = "idle"
        self.error: str | None = None
        self.metadata: TorrentMetadata | None = None
        self.downloader: TorrentDownloader | None = None
        self._worker_thread: threading.Thread | None = None

    def attach_active_download(
        self,
        metadata: TorrentMetadata,
        downloader: TorrentDownloader,
    ) -> None:
        """Register an already-created ``TorrentDownloader`` with the dashboard."""
        with self._lock:
            self.metadata = metadata
            self.downloader = downloader
            self.status = "downloading"
            self.error = None

    def set_status(self, status: str, error: str | None = None) -> None:
        """Update high-level session state (``idle``, ``discovering``, ``completed``, etc.)."""
        with self._lock:
            self.status = status
            self.error = error

    def start_background_download(
        self,
        torrent_file: str | Path,
        output: str | Path | None = None,
        max_peers: int = 50,
        port: int = 6881,
    ) -> None:
        """Validate ``torrent_file`` and launch a download in a background thread."""
        with self._lock:
            if self.status in {"discovering", "downloading"}:
                raise RuntimeError("A download is already in progress")

        metadata = load_torrent(torrent_file)
        destination = Path(output) if output else Path(metadata.name)

        with self._lock:
            self.metadata = metadata
            self.downloader = None
            self.status = "discovering"
            self.error = None

        def run_job() -> None:
            peer_id = generate_peer_id()
            try:
                peers = discover_peers(
                    metadata=metadata,
                    peer_id=peer_id,
                    port=port,
                    numwant=max(max_peers * 2, 50),
                )
                if not peers:
                    self.set_status("failed", "No peers returned by any tracker.")
                    return

                downloader = TorrentDownloader(
                    metadata=metadata,
                    peers=peers,
                    destination=destination,
                    max_peers=max_peers,
                    peer_id=peer_id,
                )
                self.attach_active_download(metadata, downloader)
                success = asyncio.run(downloader.download())
                self.set_status("completed" if success else "failed")
            except (TorrentError, TrackerError, OSError) as exc:
                self.set_status("failed", str(exc))

        thread = threading.Thread(target=run_job, daemon=True)
        with self._lock:
            self._worker_thread = thread
        thread.start()

    def to_dict(self) -> dict[str, Any]:
        """Build the JSON payload served by ``GET /api/status``."""
        with self._lock:
            status = self.status
            error = self.error
            metadata = self.metadata
            downloader = self.downloader

        files = (
            [
                {"path": str(entry.relative_path), "length": entry.length}
                for entry in metadata.files
            ]
            if metadata is not None
            else []
        )

        if downloader is not None:
            snapshot = downloader.get_progress_snapshot()
        else:
            snapshot = {
                "completed_count": 0,
                "in_progress_count": 0,
                "num_pieces": metadata.num_pieces if metadata else 0,
                "completed_bytes": 0,
                "total_length": metadata.total_length if metadata else 0,
                "percent": 0.0,
                "speed_bps": 0.0,
                "speed_text": "0 B/s",
                "eta_text": "--",
                "active_peers": [],
                "piece_states": [],
            }

        return {
            "status": status,
            "error": error,
            "name": metadata.name if metadata else None,
            "files": files,
            "available_torrents": _find_sample_torrents(),
            **snapshot,
        }


class DashboardServer:
    """Background HTTP server hosting the Torrender web UI and JSON API."""

    def __init__(
        self,
        state: DownloadSessionState,
        host: str = "127.0.0.1",
        port: int = 8080,
    ) -> None:
        self.state = state
        self.host = host
        self._html_bytes = _load_dashboard_html()
        self._server = ThreadingHTTPServer((host, port), self._build_handler())
        self.port = self._server.server_port
        self._thread: threading.Thread | None = None

    @property
    def url(self) -> str:
        """Base HTTP URL where the dashboard can be opened in a browser."""
        return f"http://{self.host}:{self.port}"

    def _build_handler(self) -> type[BaseHTTPRequestHandler]:
        state = self.state
        html_bytes = self._html_bytes

        class DashboardHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                logger.debug("Web %s", format % args)

            def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
                body = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self) -> None:
                if self.path in {"/", "/index.html"}:
                    self.send_response(HTTPStatus.OK)
                    self.send_header("Content-Type", "text/html; charset=utf-8")
                    self.send_header("Content-Length", str(len(html_bytes)))
                    self.end_headers()
                    self.wfile.write(html_bytes)
                elif self.path == "/api/status":
                    self._send_json(HTTPStatus.OK, state.to_dict())
                else:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

            def do_POST(self) -> None:
                if self.path != "/api/start":
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})
                    return

                content_length = int(self.headers.get("Content-Length", "0"))
                raw_body = self.rfile.read(content_length)
                try:
                    payload = json.loads(raw_body.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Invalid JSON body"})
                    return

                torrent_file = payload.get("torrent_file")
                if not isinstance(torrent_file, str) or not torrent_file.strip():
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error": "Missing 'torrent_file' path"},
                    )
                    return

                output = payload.get("output")
                max_peers = int(payload.get("max_peers") or 50)

                try:
                    state.start_background_download(
                        torrent_file=torrent_file.strip(),
                        output=output,
                        max_peers=max_peers,
                    )
                except (TorrentError, RuntimeError, ValueError) as exc:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                    return

                self._send_json(HTTPStatus.ACCEPTED, {"started": True})

        return DashboardHandler

    def start(self) -> None:
        """Start serving HTTP requests in a daemon thread."""
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        logger.info("Web dashboard available at %s", self.url)

    def stop(self) -> None:
        """Shut down the HTTP server cleanly."""
        self._server.shutdown()
        self._server.server_close()

    def __enter__(self) -> "DashboardServer":
        self.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.stop()
