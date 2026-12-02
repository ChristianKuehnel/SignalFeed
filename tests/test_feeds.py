from __future__ import annotations

import re

import pytest

from conftest import ATOM_FEED, RSS_FEED
from signalfeed.config import SourceDefinition
from signalfeed.feeds import SourceError, items_from_source, normalize_url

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
