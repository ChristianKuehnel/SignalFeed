"""Feed ingestion: fetch RSS/Atom, normalize items, filter, extract text."""

from __future__ import annotations

import hashlib
import re
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from datetime import datetime, timezone
from html import unescape
from io import BytesIO
from ipaddress import ip_address
from threading import Lock
from time import monotonic, sleep
from typing import Callable, Iterable
from urllib.parse import urljoin, urlsplit

import feedparser
import httpx

from .config import SourceDefinition
from .fetch_transport import FetchConnectionBlocked

_MAX_RESPONSE_BYTES = 5 * 1024 * 1024  # 5 MB guard per feed response


class SourceError(Exception):
    """A single source failed; the rest of the run must continue."""


class FetchPolicyError(SourceError):
    """Fetch rejected with a diagnostic safe to publish in RSS."""


class RequestPacer:
    """Space outbound requests to the same hostname across both workers."""

    def __init__(self, delay: float, *, clock=monotonic, wait=sleep):
        self.delay = delay
        self.clock = clock
        self.wait = wait
        self._lock = Lock()
        self._hosts: dict[str, tuple[Lock, list[float]]] = {}

    @contextmanager
    def request(self, url: str):
        if not self.delay:
            yield
            return
        hostname = _fetch_host(url)
        with self._lock:
            if hostname not in self._hosts:
                self._hosts[hostname] = Lock(), []
            lock, previous = self._hosts[hostname]
        with lock:
            if previous:
                wait = previous[0] + self.delay - self.clock()
                if wait > 0:
                    self.wait(wait)
            previous[:] = [self.clock()]
            yield


@dataclass
class FeedItem:
    source_id: str
    source_name: str
    target_feed: str
    title: str
    link: str
    guid: str | None
    published: datetime | None
    summary: str  # plain-text teaser from the feed (possibly empty)
    dedup_key: str
    matches_exclusion: bool = False

    @property
    def canonical_url(self) -> str:
        return normalize_url(self.link)


def normalize_url(url: str) -> str:
    """Canonicalize a URL for deduplication.

    Lowercases scheme/host, drops the fragment and query-string tracking
    parameters we consider non-identifying, and removes a trailing slash.
    """
    from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode

    parts = urlsplit(url.strip())
    scheme = parts.scheme.lower()
    netloc = parts.netloc.lower()
    query = urlencode(
        [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True)
         if k.lower() not in {"utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content", "ref", "fbclid", "gclid"}]
    )
    path = parts.path or ""
    if len(path) > 1 and path.endswith("/"):
        path = path.rstrip("/")
    return urlunsplit((scheme, netloc, path, query, ""))


def _dedup_key(target_feed: str, url: str) -> str:
    return hashlib.sha256(f"{target_feed}\0{normalize_url(url)}".encode()).hexdigest()


def _entry_text(entry) -> str:
    """Best-available plain-text teaser from a parsed entry."""
    for key in ("summary", "description"):
        value = entry.get(key)
        if value:
            return value
    for content in entry.get("content", []) or []:
        if content.get("value"):
            return content["value"]
    return ""


def _strip_html(text: str) -> str:
    return " ".join(unescape(re.sub(r"<[^>]+>", " ", text)).split())


def _entry_published(entry) -> datetime | None:
    for key in ("published_parsed", "updated_parsed"):
        value = entry.get(key)
        if value:
            try:
                return datetime(*value[:6], tzinfo=timezone.utc)
            except (TypeError, ValueError):
                continue
    return None


def _title(entry) -> str:
    return (entry.get("title") or "").strip()


def _link(entry) -> str:
    return (entry.get("link") or "").strip()


def _guid(entry) -> str | None:
    return (entry.get("id") or "").strip() or None


def items_from_source(
    source: SourceDefinition,
    raw: bytes,
    exclude_patterns: Iterable[re.Pattern[str]] = (),
    feed_url: str | None = None,
    *,
    on_blocked: Callable[[FetchPolicyError], None] | None = None,
) -> list[FeedItem]:
    """Parse already-downloaded feed bytes into normalized items.

    Keeping the download separate from parsing lets tests feed synthetic
    payloads and makes error handling explicit.
    """
    base = feed_url or source.url
    parsed = feedparser.parse(BytesIO(raw), response_headers={
        "content-location": base, "content-type": "application/xml",
    })
    if not parsed.version.startswith(("rss", "atom")):
        raise SourceError(f"unparseable feed for {source.id}")

    items: list[FeedItem] = []
    for entry in parsed.entries:
        title = _strip_html(_title(entry))
        link = _link(entry)
        if not title or not link:
            continue
        try:
            link = _resolve_https_url(link, base)
        except FetchPolicyError as exc:
            if on_blocked is not None:
                on_blocked(exc)
            continue
        guid = _guid(entry)
        items.append(
            FeedItem(
                source_id=source.id,
                source_name=source.name,
                target_feed=source.target_feed,
                title=title,
                link=link,
                guid=guid,
                published=_entry_published(entry),
                summary=_strip_html(_entry_text(entry)),
                dedup_key=_dedup_key(source.target_feed, link),
                matches_exclusion=any(p.search(title) for p in exclude_patterns),
            )
        )
    return items


def _resolve_https_url(url: str, base: str | None = None) -> str:
    try:
        if base is not None:
            url = urljoin(base, url)
        parts = urlsplit(url)
        port = parts.port
        parsed = httpx.URL(url)
        if (parts.scheme == "https" and parts.hostname and parts.username is None
                and (port is None or port > 0) and parsed.scheme == "https" and parsed.host):
            return url
    except (ValueError, httpx.InvalidURL):
        pass
    raise FetchPolicyError(
        "Die URL ist keine gültige HTTPS-Adresse ohne Zugangsdaten. "
        "Prüfe die Feed-Adresse, den Artikellink oder die Weiterleitung beim Anbieter."
    )


def _fetch_host(url: str) -> str:
    host = httpx.URL(url).raw_host.decode("ascii").lower().removesuffix(".")
    try:
        return str(ip_address(host))
    except ValueError:
        return host


def _download(
    client: httpx.Client, url: str, user_agent: str, pacer: RequestPacer | None,
    allowed_hosts: tuple[str, ...], host_setting: str,
) -> tuple[bytes, str]:
    url = _resolve_https_url(url)
    for _ in range(6):
        host = _fetch_host(url)
        if not any(host == pattern or (
            pattern.startswith("*.") and host.endswith(pattern[1:])
        ) for pattern in allowed_hosts):
            if re.fullmatch(r"[a-z0-9._:-]{1,253}", host):
                raise FetchPolicyError(
                    f"Der Zielhost {host} ist für diese Quelle nicht freigegeben. "
                    "Prüfe den Host; wenn er zum Anbieter gehört und vertrauenswürdig ist, "
                    f"trage ihn für diese Quelle in {host_setting} in config.yaml ein."
                )
            raise FetchPolicyError(
                "Der Zielhost ist für diese Quelle nicht freigegeben. "
                "Verwende die offizielle HTTPS-Adresse des Anbieters."
            )
        pace = pacer.request(url) if pacer else nullcontext()
        with pace, client.stream("GET", url, headers={"User-Agent": user_agent},
                                 follow_redirects=False) as response:
            if response.is_redirect and response.headers.get("location"):
                url = _resolve_https_url(response.headers["location"], str(response.url))
                continue
            response.raise_for_status()
            body = bytearray()
            for chunk in response.iter_bytes(chunk_size=65536):
                body.extend(chunk)
                if len(body) > _MAX_RESPONSE_BYTES:
                    raise FetchPolicyError(
                        "Die Antwort überschreitet das Größenlimit von 5 MiB. "
                        "Verwende einen kleineren Feed oder deaktiviere den Volltextabruf "
                        "für diese Quelle, falls ein Artikel betroffen ist."
                    )
            return bytes(body), str(response.url)
    raise FetchPolicyError(
        "Zu viele Weiterleitungen. Prüfe die Weiterleitungskette oder verwende "
        "die direkte HTTPS-Adresse des Anbieters."
    )


def fetch_feed(
    client: httpx.Client, source: SourceDefinition, user_agent: str,
    pacer: RequestPacer | None = None,
) -> tuple[bytes, str]:
    host = _fetch_host(_resolve_https_url(source.url))
    return _download(client, source.url, user_agent, pacer,
                     (host, *source.allowed_feed_hosts), "allowed_feed_hosts")


def fetch_full_text(
    client: httpx.Client, source: SourceDefinition, url: str, user_agent: str,
    pacer: RequestPacer | None = None,
    *,
    on_blocked: Callable[[FetchPolicyError | FetchConnectionBlocked], None] | None = None,
) -> str | None:
    """Extract main article text; returns None on any failure so callers can
    fall back to the feed teaser."""
    try:
        host = _fetch_host(_resolve_https_url(source.url))
        body, final_url = _download(client, url, user_agent, pacer,
                                    (host, *source.allowed_article_hosts), "allowed_article_hosts")
    except (FetchPolicyError, FetchConnectionBlocked) as exc:
        if on_blocked is not None:
            on_blocked(exc)
        return None
    except (httpx.HTTPError, SourceError):
        return None
    try:
        from trafilatura import extract

        text = extract(body, url=final_url, include_comments=False, include_tables=True)
    except Exception:
        return None
    return (text or "").strip() or None
