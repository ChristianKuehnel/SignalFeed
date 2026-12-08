"""Minimal HTTP server exposing the generated RSS files.

Uses only the standard library so the image stays small and the attack
surface low. Only the exact, configured output file names are served; any
other path (including traversal attempts) is rejected. TLS is expected to be
handled by an upstream reverse proxy.
"""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

RSS_MEDIA_TYPE = "application/rss+xml"
STATUS_FILENAME = "status.json"


class _ThreadingHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class FeedServer:
    def __init__(
        self,
        host: str,
        port: int,
        feeds: dict[str, Path],
        base_url: str = "",
        status_path: Path | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.feeds = feeds
        self.base_url = base_url
        self.status_path = status_path
        self._httpd: _ThreadingHTTPServer | None = None

    def _handler(self):
        feeds = self.feeds
        base_url = self.base_url
        status_path = self.status_path

        class Handler(BaseHTTPRequestHandler):
            def _send(self, code: int, media_type: str, body: bytes, *, no_cache: bool = False) -> None:
                self.send_response(code)
                self.send_header("Content-Type", media_type)
                self.send_header("Content-Length", str(len(body)))
                if no_cache:
                    self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self) -> None:  # noqa: N802 (stdlib naming)
                path = self.path.split("?", 1)[0]
                if path in ("/health", "/healthz"):
                    self._send(200, "text/plain; charset=utf-8", b"ok")
                    return
                if path == f"/{STATUS_FILENAME}" and status_path is not None:
                    try:
                        body = status_path.read_bytes()
                    except OSError:
                        self._send(503, "application/json", b'{"error":"status unavailable"}',
                                   no_cache=True)
                        return
                    self._send(200, "application/json; charset=utf-8", body, no_cache=True)
                    return
                if path in ("/", "/index.json"):
                    payload = {
                        "base_url": base_url,
                        "feeds": {name: f"/{name}" for name in sorted(feeds)},
                    }
                    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                    self._send(200, "application/json; charset=utf-8", body)
                    return
                name = path.lstrip("/")
                target = feeds.get(name)
                if target is None:
                    self._send(404, "text/plain; charset=utf-8", b"not found")
                    return
                if not target.is_file():
                    self._send(404, "text/plain; charset=utf-8", b"feed not ready yet")
                    return
                self._send(200, RSS_MEDIA_TYPE, target.read_bytes())

            def log_message(self, *args: object) -> None:  # silence default logging
                return

        return Handler

    def start(self) -> None:
        self._httpd = _ThreadingHTTPServer((self.host, self.port), self._handler())
        self.port = self._httpd.server_address[1]

    def start_serving(self) -> None:
        """Bind and serve in a daemon thread; the port is resolved on bind."""
        self.start()
        import threading

        thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        thread.start()

    def serve_forever(self) -> None:
        assert self._httpd is not None, "call start() first"
        self._httpd.serve_forever()

    def shutdown(self) -> None:
        if self._httpd is not None:
            self._httpd.shutdown()
            self._httpd.server_close()
            self._httpd = None
