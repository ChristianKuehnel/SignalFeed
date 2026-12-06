"""RSS 2.0 generation and atomic publication of feed files."""

from __future__ import annotations

import os
import re
import tempfile
from datetime import datetime, timezone
from email.utils import format_datetime
from pathlib import Path
from xml.sax.saxutils import escape

from markdown_it import MarkdownIt

from .config import FeedDefinition
from .db import ArticleRow

_md = MarkdownIt("commonmark", {"html": False}).enable("table").disable(
    ["image", "link", "autolink"]
)
_INVALID_XML = re.compile(r"[^\x09\x0a\x0d\x20-\ud7ff\ue000-\ufffd\U00010000-\U0010ffff]")


def _to_html(markdown: str) -> str:
    return _md.render(markdown or "")


def _rfc822(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return format_datetime(dt.astimezone(timezone.utc))


def build_item_html(row: ArticleRow) -> str:
    if row.is_error_report:
        entries = "".join(f"<li>{escape(line)}</li>" for line in row.summary_html.splitlines())
        return f"<ul>{entries}</ul>"

    parts = [_to_html(row.summary_html)]
    if row.why_it_matters:
        parts.append(f"<p><em>{escape(row.why_it_matters)}</em></p>")
    parts.append(
        f'<p>Relevanz {row.score}/10 &middot; Quelle: {escape(row.source_name)}</p>'
        if row.source_name
        else f"<p>Relevanz {row.score}/10</p>"
    )
    return "\n".join(p for p in parts if p)


def build_item_title(row: ArticleRow) -> str:
    if row.source_name:
        return escape(f"{row.title_de} · {row.source_name}")
    return escape(row.title_de)


def build_rss(
    feed: FeedDefinition,
    base_url: str,
    items: list[ArticleRow],
    generated_at: datetime,
    language: str = "de",
) -> str:
    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<rss version="2.0">',
        "  <channel>",
        f"    <title>{escape(feed.title)}</title>",
        f"    <link>{escape(base_url or 'http://localhost:8080/')}</link>",
        f"    <description>{escape(feed.description)}</description>",
        f"    <language>{escape(language)}</language>",
        f"    <lastBuildDate>{_rfc822(generated_at)}</lastBuildDate>",
    ]
    for row in items:
        pub = _rfc822(row.published_at or row.published_at_feed or row.first_seen_at)
        lines.append("    <item>")
        lines.append(f"      <title>{build_item_title(row)}</title>")
        if row.url:
            lines.append(f"      <link>{escape(row.url)}</link>")
        lines.append(f'      <guid isPermaLink="false">urn:signalfeed:{row.dedup_key}</guid>')
        if row.is_error_report:
            lines.append("      <category>processing-errors</category>")
        elif row.urgent:
            lines.append("      <category>urgent</category>")
        if pub:
            lines.append(f"      <pubDate>{pub}</pubDate>")
        lines.append(
            "      <description>" + escape(build_item_html(row)) + "</description>"
        )
        lines.append("    </item>")
    lines += ["  </channel>", "</rss>", ""]
    return _INVALID_XML.sub("", "\n".join(lines))


def write_atomic(path: Path, content: str) -> None:
    """Write ``content`` to ``path`` via a temp file + rename so readers never
    observe a partially written feed."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=path.name, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, str(path))
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
