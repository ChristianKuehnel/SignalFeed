from __future__ import annotations

import urllib.error
import urllib.request

from conftest import NOW
from signalfeed.config import FeedDefinition
from signalfeed.publisher import build_rss
from signalfeed.server import FeedServer


def _write_feed(tmp_path, name="feed_makro.xml"):
    feed = FeedDefinition(title="Makro", description="d", output_filename=name)
    xml = build_rss(feed, "http://x/", [], NOW)
    path = tmp_path / "output" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(xml)
    return path


def test_health_and_feed_listing(tmp_path):
    path = _write_feed(tmp_path)
    server = FeedServer("127.0.0.1", 0, {"feed_makro.xml": path}, base_url="http://x/")
    server.start_serving()
    try:
        base = f"http://127.0.0.1:{server.port}"
        assert urllib.request.urlopen(f"{base}/health").read() == b"ok"
        listing = urllib.request.urlopen(f"{base}/").read().decode()
        assert "feed_makro.xml" in listing
    finally:
        server.shutdown()


def test_serves_rss_with_correct_content_type(tmp_path):
    path = _write_feed(tmp_path)
    server = FeedServer("127.0.0.1", 0, {"feed_makro.xml": path})
    server.start_serving()
    try:
        base = f"http://127.0.0.1:{server.port}"
        resp = urllib.request.urlopen(f"{base}/feed_makro.xml")
        assert resp.headers["Content-Type"] == "application/rss+xml"
        body = resp.read().decode()
        assert "<title>Makro</title>" in body
    finally:
        server.shutdown()


def test_unknown_feed_is_404(tmp_path):
    path = _write_feed(tmp_path)
    server = FeedServer("127.0.0.1", 0, {"feed_makro.xml": path})
    server.start_serving()
    try:
        base = f"http://127.0.0.1:{server.port}"
        try:
            urllib.request.urlopen(f"{base}/other.xml")
            assert False, "expected 404"
        except urllib.error.HTTPError as err:
            assert err.code == 404
    finally:
        server.shutdown()


def test_feed_not_ready_is_404(tmp_path):
    missing = tmp_path / "output" / "feed_makro.xml"
    missing.parent.mkdir(parents=True, exist_ok=True)
    server = FeedServer("127.0.0.1", 0, {"feed_makro.xml": missing})
    server.start_serving()
    try:
        base = f"http://127.0.0.1:{server.port}"
        try:
            urllib.request.urlopen(f"{base}/feed_makro.xml")
            assert False, "expected 404"
        except urllib.error.HTTPError as err:
            assert err.code == 404
    finally:
        server.shutdown()


def test_http_health_is_independent_of_processing_status(tmp_path):
    path = _write_feed(tmp_path)
    status = path.parent / "status.json"
    server = FeedServer("127.0.0.1", 0, {path.name: path}, status_path=status)
    server.start_serving()
    try:
        base = f"http://127.0.0.1:{server.port}"
        assert urllib.request.urlopen(f"{base}/health").read() == b"ok"
        try:
            urllib.request.urlopen(f"{base}/status.json")
            assert False, "expected 503 until the worker writes a status"
        except urllib.error.HTTPError as err:
            assert err.code == 503
        status.write_text('{"model":{"state":"blocked"}}')
        assert urllib.request.urlopen(f"{base}/status.json").read() == status.read_bytes()
        assert urllib.request.urlopen(f"{base}/{path.name}").read() == path.read_bytes()
    finally:
        server.shutdown()
