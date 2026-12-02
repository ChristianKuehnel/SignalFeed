from __future__ import annotations

from datetime import datetime, timedelta, timezone

from conftest import NOW
from signalfeed.config import FeedDefinition
from signalfeed.db import ArticleRow
from signalfeed.publisher import build_rss, write_atomic

FEED = FeedDefinition(title="Makro", description="d", output_filename="feed_makro.xml")


def row(i: int, **kw) -> ArticleRow:
    base = dict(
        dedup_key=f"k{i}",
        source_id="src",
        target_feed="makro",
        url=f"https://news.example.com/a/{i}",
        feed_guid=None,
        title_original=f"orig {i}",
        published_at=NOW - timedelta(hours=i),
        first_seen_at=NOW,
        status="evaluated",
        keep=True,
        score=8,
        urgent=False,
        title_de=f"Titel {i}",
        summary_html="- Punkt",
        why_it_matters="weil",
        published_at_feed=NOW - timedelta(hours=i),
        source_name=None,
    )
    base.update(kw)
    return ArticleRow(**{k: v for k, v in base.items()})


def test_build_rss_contains_items_and_channel():
    xml = build_rss(FEED, "http://base/", [row(1), row(2)], NOW)
    assert xml.startswith('<?xml version="1.0" encoding="UTF-8"?>')
    assert "<title>Makro</title>" in xml
    assert "Titel 1" in xml and "Titel 2" in xml
    assert "https://news.example.com/a/1" in xml
    assert "<pubDate>" in xml
    assert '<guid isPermaLink="false">urn:signalfeed:k1</guid>' in xml
    # should be well-formed
    import xml.dom.minidom as md
    md.parseString(xml)


def test_item_html_includes_score_and_source():
    r = row(1)
    from signalfeed.publisher import build_item_html
    html = build_item_html(r)
    assert "Relevanz 8/10" in html
    assert "weil" in html


def test_empty_feed_is_valid():
    xml = build_rss(FEED, "", [], NOW)
    import xml.dom.minidom as md
    md.parseString(xml)
    assert "<item>" not in xml


def test_write_atomic(tmp_path):
    target = tmp_path / "out" / "feed.xml"
    write_atomic(target, "hello")
    assert target.read_text() == "hello"
    # no stray temp files
    leftovers = [p for p in target.parent.iterdir() if p.name.endswith(".tmp")]
    assert leftovers == []


def test_escapes_xml_in_title():
    r = row(1, title_de="A <b> & \"c\"")
    xml = build_rss(FEED, "", [r], NOW)
    import xml.dom.minidom as md
    md.parseString(xml)  # must not raise
    assert "&lt;b&gt;" in xml
