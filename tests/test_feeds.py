from __future__ import annotations

import re
from io import BytesIO

import httpx
import pytest

from conftest import ATOM_FEED, RSS_FEED
from signalfeed import feeds
from signalfeed.config import SourceDefinition
from signalfeed.feeds import SourceError, fetch_feed, fetch_full_text, items_from_source, normalize_url

SRC = SourceDefinition(
    id="src", name="Source", url="https://news.example.com/rss",
    target_feed="makro",
)


def test_parses_rss_items():
    items = items_from_source(SRC, RSS_FEED.encode())
    assert [i.title for i in items] == [
        "Article one", "Article two urgent", "[heise+] Paywalled piece"
    ]
    first = items[0]
    assert first.link == "https://news.example.com/a/one"
    assert first.summary == "Teaser one"
    assert first.published is not None
    assert first.matches_exclusion is False


def test_passes_feed_bytes_to_parser_as_a_stream(monkeypatch):
    parse = feeds.feedparser.parse

    def parse_stream(stream, **kwargs):
        assert isinstance(stream, BytesIO)
        return parse(stream, **kwargs)

    monkeypatch.setattr(feeds.feedparser, "parse", parse_stream)

    assert len(items_from_source(SRC, RSS_FEED.encode())) == 3


def test_parses_atom_items():
    items = items_from_source(SRC, ATOM_FEED.encode())
    assert len(items) == 1
    assert items[0].title == "Atom entry"
    assert items[0].link == "https://atom.example.com/x"
    assert items[0].summary == "Atom teaser"
    assert items[0].guid is not None


def test_exclusion_patterns_flag_items():
    patterns = [re.compile(r"\[heise\+\]")]
    items = items_from_source(SRC, RSS_FEED.encode(), patterns)
    flags = [i.matches_exclusion for i in items]
    assert flags == [False, False, True]


def test_dedup_key_uses_guid_then_url():
    items = items_from_source(SRC, RSS_FEED.encode())
    # first item has a url-based guid, second has an explicit guid
    assert items[0].dedup_key != items[1].dedup_key
    assert len(items[0].dedup_key) == 64  # sha256 hex


def test_unparseable_feed_raises():
    with pytest.raises(SourceError):
        items_from_source(SRC, b"this is not xml at all")


def test_normalize_url_drops_fragment_and_tracking():
    a = normalize_url("https://Ex.com/Path/?utm_source=x&id=1#frag")
    b = normalize_url("https://ex.com/Path/?id=1")
    assert a == b


def test_empty_feed_yields_no_items():
    xml = b"<?xml version='1.0'?><rss version='2.0'><channel><title>t</title></channel></rss>"
    assert items_from_source(SRC, xml) == []


def test_invalid_entry_url_does_not_discard_other_items(monkeypatch):
    entries = [
        {"title": "Bad port", "link": "https://news.example.com:65536/story"},
        {"title": "Good article", "link": "/story"},
    ]
    monkeypatch.setattr(
        feeds.feedparser, "parse",
        lambda *args, **kwargs: feeds.feedparser.FeedParserDict(version="rss20", entries=entries),
    )

    assert [item.title for item in items_from_source(SRC, b"")] == ["Good article"]


def test_invalid_redirect_is_a_source_error_and_full_text_falls_back():
    def redirect(request):
        assert request.url.host == "news.example.com"
        return httpx.Response(302, headers={"Location": "https://news.example.com:65536/"})

    with httpx.Client(transport=httpx.MockTransport(redirect)) as client:
        with pytest.raises(SourceError, match="keine gültige HTTPS-Adresse"):
            fetch_feed(client, SRC, "test")
        assert fetch_full_text(client, SRC, SRC.url, "test") is None


def test_source_host_policy_checks_start_and_redirect_targets():
    source = SRC.model_copy(update={
        "allowed_feed_hosts": ["feeds.example.com"],
        "allowed_article_hosts": ["*.publisher.example"],
    })
    requests = []

    def respond(request):
        requests.append(request.url.host)
        if request.url.path == "/rss":
            return httpx.Response(302, headers={"Location": "https://feeds.example.com/feed"})
        if request.url.path == "/article":
            return httpx.Response(302, headers={"Location": "https://other.example.com/story"})
        return httpx.Response(200, content=RSS_FEED)

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        assert fetch_feed(client, source, "test")[1] == "https://feeds.example.com/feed"
        assert fetch_full_text(client, source, "https://feeds.example.com/article", "test") is None
        assert fetch_full_text(client, source, "https://news.publisher.example/article", "test") is None
        assert fetch_full_text(client, source, "https://notpublisher.example/article", "test") is None
    assert requests == ["news.example.com", "feeds.example.com", "news.publisher.example"]


def test_pacing_shared_by_feed_full_text_and_redirects():
    from signalfeed.feeds import RequestPacer

    now = 0.0
    starts = []

    def advance(delay):
        nonlocal now
        now += delay

    def respond(request):
        starts.append((request.url.host, now))
        if request.url.path == "/rss":
            return httpx.Response(302, headers={"location": "/feed.xml"})
        if request.url.path == "/feed.xml":
            return httpx.Response(200, text=RSS_FEED)
        return httpx.Response(403)

    pacer = RequestPacer(2, clock=lambda: now, wait=advance)
    source = SRC.model_copy(update={"allowed_article_hosts": ["other.example.com"]})
    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        fetch_feed(http, source, "test", pacer)
        fetch_full_text(http, source, "https://other.example.com/article", "test", pacer)
        fetch_full_text(http, source, "https://news.example.com/article", "test", pacer)
    assert starts == [
        ("news.example.com", 0), ("news.example.com", 2),
        ("other.example.com", 2), ("news.example.com", 4),
    ]
