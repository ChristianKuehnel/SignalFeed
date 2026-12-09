"""SQLite persistence for articles and run state.

Only operational state lives here: deduplication keys, evaluated items and
their German summaries, publication timestamps, and a small key/value table
for schedule bookkeeping. Configuration never enters the database.
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from datetime import date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Iterator

from .feeds import FeedItem

_SCHEMA = """
CREATE TABLE IF NOT EXISTS articles (
    dedup_key        TEXT PRIMARY KEY,
    source_id        TEXT NOT NULL,
    source_name      TEXT NOT NULL DEFAULT '',
    target_feed      TEXT NOT NULL,
    url              TEXT NOT NULL,
    canonical_url    TEXT NOT NULL,
    feed_guid        TEXT,
    title_original   TEXT NOT NULL,
    published_at     TEXT,          -- feed-provided publish time (UTC ISO)
    first_seen_at    TEXT NOT NULL, -- when we first observed the item (UTC ISO)
    last_attempt_at  TEXT,
    status           TEXT NOT NULL, -- 'evaluated' | 'failed'
    keep             INTEGER,
    score            INTEGER,
    urgent           INTEGER,
    title_de         TEXT,
    summary_html     TEXT,
    why_it_matters   TEXT,
    published_at_feed TEXT          -- when it entered an RSS feed (UTC ISO)
);

CREATE INDEX IF NOT EXISTS idx_articles_feed
    ON articles (target_feed, published_at_feed);
CREATE INDEX IF NOT EXISTS idx_articles_url ON articles (target_feed, canonical_url);
CREATE INDEX IF NOT EXISTS idx_articles_guid ON articles (target_feed, source_id, feed_guid);

CREATE TABLE IF NOT EXISTS state (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS pending_articles (
    dedup_key TEXT PRIMARY KEY,
    teaser TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS model_retries (
    dedup_key TEXT PRIMARY KEY,
    invalid_attempts INTEGER NOT NULL,
    next_attempt_at TEXT,
    reason TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS processing_errors (
    target_feed TEXT NOT NULL,
    message     TEXT NOT NULL,
    count       INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (target_feed, message)
);
"""


@dataclass
class ArticleRow:
    dedup_key: str
    source_id: str
    source_name: str
    target_feed: str
    url: str
    feed_guid: str | None
    title_original: str
    published_at: datetime | None
    first_seen_at: datetime
    status: str
    keep: bool
    score: int
    urgent: bool
    title_de: str
    summary_html: str
    why_it_matters: str
    published_at_feed: datetime | None

    @property
    def is_error_report(self) -> bool:
        return self.dedup_key.startswith("errors:")


def _iso(value: datetime | None) -> str | None:
    return value.isoformat(timespec="seconds") if value else None


def _from_iso(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None


class Database:
    def __init__(self, path: Path, *, initialize: bool = True):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.path))
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA busy_timeout=5000")
        if initialize:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.executescript(_SCHEMA)
        # A committed in-flight marker must survive a crash before the next start.
        self._conn.execute("PRAGMA synchronous=FULL")

    def close(self) -> None:
        self._conn.close()

    # -- articles ----------------------------------------------------------

    def article_exists(self, dedup_key: str) -> bool:
        row = self._conn.execute(
            "SELECT 1 FROM articles WHERE dedup_key = ?", (dedup_key,)
        ).fetchone()
        return row is not None

    def status_of(self, dedup_key: str) -> str | None:
        row = self._conn.execute(
            "SELECT status FROM articles WHERE dedup_key = ?", (dedup_key,)
        ).fetchone()
        return row["status"] if row else None

    def existing_key(self, item: FeedItem) -> str | None:
        row = self._conn.execute(
            """SELECT dedup_key FROM articles WHERE target_feed = ? AND
               (canonical_url = ? OR (source_id = ? AND feed_guid = ?))
               ORDER BY status = 'evaluated' DESC LIMIT 1""",
            (item.target_feed, item.canonical_url, item.source_id, item.guid),
        ).fetchone()
        return row["dedup_key"] if row else None

    def published_at_feed_of(self, dedup_key: str) -> datetime | None:
        row = self._conn.execute(
            "SELECT published_at_feed FROM articles WHERE dedup_key = ?",
            (dedup_key,),
        ).fetchone()
        return _from_iso(row["published_at_feed"]) if row else None

    def insert_first_seen(
        self,
        dedup_key: str,
        source_id: str,
        source_name: str,
        target_feed: str,
        url: str,
        canonical_url: str,
        feed_guid: str | None,
        title_original: str,
        published_at: datetime | None,
        first_seen_at: datetime,
        teaser: str = "",
    ) -> bool:
        """Record an item we have never seen. Returns False if it already
        existed (i.e. this is a repeat, not a first sight)."""
        cur = self._conn.execute(
            """
            INSERT OR IGNORE INTO articles (
                dedup_key, source_id, source_name, target_feed, url, canonical_url, feed_guid,
                title_original, published_at, first_seen_at, status
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'failed')
            """,
            (
                dedup_key,
                source_id,
                source_name,
                target_feed,
                url,
                canonical_url,
                feed_guid,
                title_original,
                _iso(published_at),
                _iso(first_seen_at),
            ),
        )
        self._conn.execute(
            """INSERT OR IGNORE INTO pending_articles (dedup_key, teaser)
               SELECT dedup_key, ? FROM articles WHERE dedup_key=? AND status='failed'""",
            (teaser[:12000], dedup_key),
        )
        self._conn.commit()
        return cur.rowcount > 0

    def pending(self, cutoff: datetime, now: datetime, retry_before: datetime) -> Iterator[FeedItem]:
        rows = self._conn.execute(
            """SELECT a.*, p.teaser FROM pending_articles p JOIN articles a USING (dedup_key)
               LEFT JOIN model_retries r USING (dedup_key)
               WHERE a.status='failed' AND COALESCE(a.published_at, a.first_seen_at) >= ?
                 AND ((r.dedup_key IS NULL AND (a.last_attempt_at IS NULL OR a.last_attempt_at <= ?))
                      OR r.next_attempt_at <= ?)
               ORDER BY COALESCE(r.next_attempt_at, a.first_seen_at), a.rowid""",
            (_iso(cutoff), _iso(retry_before), _iso(now)),
        )
        try:
            for row in rows:
                yield FeedItem(
                    source_id=row["source_id"], source_name=row["source_name"],
                    target_feed=row["target_feed"], title=row["title_original"], link=row["url"],
                    guid=row["feed_guid"], published=_from_iso(row["published_at"]),
                    summary=row["teaser"], dedup_key=row["dedup_key"],
                )
        finally:
            rows.close()

    def mark_evaluated(
        self,
        dedup_key: str,
        keep: bool,
        score: int,
        urgent: bool,
        title_de: str,
        summary_html: str,
        why_it_matters: str,
        last_attempt_at: datetime,
    ) -> None:
        row = self._conn.execute(
            """
            UPDATE articles SET
                status='evaluated', keep=?, score=?, urgent=?,
                title_de=?, summary_html=?, why_it_matters=?, last_attempt_at=?
            WHERE dedup_key=? RETURNING target_feed
            """,
            (
                int(keep),
                score,
                int(urgent),
                title_de,
                summary_html,
                why_it_matters,
                _iso(last_attempt_at),
                dedup_key,
            ),
        ).fetchone()
        self._conn.execute("DELETE FROM pending_articles WHERE dedup_key=?", (dedup_key,))
        self._conn.execute("DELETE FROM model_retries WHERE dedup_key=?", (dedup_key,))
        self._delete_state("model:in_flight", "model:backoff")
        self._put_state(f"last_evaluated:{row['target_feed']}", _iso(last_attempt_at))
        self._conn.commit()

    def begin_model_request(self, dedup_key: str, now: datetime) -> bool:
        with self._conn:
            cur = self._conn.execute(
                "INSERT OR IGNORE INTO state VALUES ('model:in_flight', ?)",
                (json.dumps({"article": dedup_key, "started_at": _iso(now)}),),
            )
        return cur.rowcount == 1

    def model_state(self) -> dict:
        return {
            key.removeprefix("model:"): json.loads(value)
            for key, value in self._conn.execute(
                "SELECT key, value FROM state WHERE key IN ('model:in_flight', 'model:backoff')"
            )
        }

    def invalid_attempts(self, dedup_key: str) -> int | None:
        """Return the invalid-reply count, or None for a never-deferred article."""
        row = self._conn.execute(
            "SELECT invalid_attempts FROM model_retries WHERE dedup_key=?", (dedup_key,)
        ).fetchone()
        return row[0] if row else None

    def defer_model_request(
        self, dedup_key: str, now: datetime, reason: str, next_attempt: datetime | None,
        *, invalid_attempts: int, uncertain: bool = False, backoff: dict | None = None,
    ) -> None:
        with self._conn:
            self._conn.execute(
                "UPDATE articles SET last_attempt_at=? WHERE dedup_key=?", (_iso(now), dedup_key)
            )
            self._conn.execute(
                """INSERT INTO model_retries VALUES (?, ?, ?, ?)
                   ON CONFLICT(dedup_key) DO UPDATE SET
                   invalid_attempts=excluded.invalid_attempts, next_attempt_at=excluded.next_attempt_at,
                   reason=excluded.reason""",
                (dedup_key, invalid_attempts, _iso(next_attempt), reason),
            )
            if not uncertain:
                self._delete_state("model:in_flight", "model:backoff")
            if backoff is not None:
                self._put_state("model:backoff", json.dumps(backoff))

    def resume_model(self) -> bool:
        with self._conn:
            if not self._delete_state("model:in_flight"):
                return False
            self._delete_state("model:backoff")
        return True

    def unpublished_kept(
        self, target_feed: str, only_urgent: bool, *, evaluated_by: datetime | None = None,
    ) -> Iterator[ArticleRow]:
        query = """SELECT * FROM articles WHERE target_feed = ? AND status='evaluated'
                   AND keep=1 AND urgent=? AND published_at_feed IS NULL"""
        params = (target_feed, int(only_urgent))
        if evaluated_by is not None:
            query += " AND last_attempt_at <= ?"
            params += (_iso(evaluated_by),)
        for row in self._conn.execute(query, params):
            yield self._row(row)

    def drop_unpublished_urgency(self, dedup_key: str) -> None:
        with self._conn:
            self._conn.execute(
                "UPDATE articles SET urgent=0 WHERE dedup_key=? AND published_at_feed IS NULL",
                (dedup_key,),
            )

    def publish(self, dedup_key: str, published_at_feed: datetime, target_feed: str) -> None:
        with self._conn:
            self._conn.execute(
                "UPDATE articles SET published_at_feed=? WHERE dedup_key=?",
                (_iso(published_at_feed), dedup_key),
            )
            self._put_state(f"rss_pending:{target_feed}", "1")

    def record_feed_write(self, target_feed: str, now: datetime) -> None:
        with self._conn:
            self._put_state(f"last_feed_write:{target_feed}", _iso(now))
            self._delete_state(f"write_error:{target_feed}")
            if self._delete_state(f"rss_pending:{target_feed}"):
                self._put_state(f"last_publication:{target_feed}", _iso(now))

    def feed_items(
        self,
        target_feed: str,
        since: datetime,
        until: datetime,
        limit: int,
    ) -> list[ArticleRow]:
        rows = self._conn.execute(
            """
            SELECT * FROM articles
            WHERE target_feed=? AND status='evaluated' AND keep=1
              AND published_at_feed IS NOT NULL
              AND COALESCE(published_at, first_seen_at) >= ? AND published_at_feed <= ?
            ORDER BY published_at_feed DESC, first_seen_at DESC, rowid DESC
            LIMIT ?
            """,
            (target_feed, _iso(since), _iso(until), limit),
        ).fetchall()
        return [self._row(r) for r in rows]

    def record_errors(self, errors: list[tuple[str, str]]) -> None:
        if errors:
            with self._conn:
                self._conn.executemany(
                    """INSERT INTO processing_errors (target_feed, message) VALUES (?, ?)
                       ON CONFLICT(target_feed, message) DO UPDATE SET count = count + 1""",
                    errors,
                )

    def publish_error_report(self, target_feed: str, slot: date, now: datetime) -> bool:
        """Move buffered errors into a published item without losing concurrent additions."""
        if not self._conn.execute(
            "SELECT 1 FROM processing_errors WHERE target_feed = ? LIMIT 1", (target_feed,)
        ).fetchone():
            return False
        with self._conn:
            rows = self._conn.execute(
                "DELETE FROM processing_errors WHERE target_feed = ? RETURNING message, count",
                (target_feed,),
            ).fetchall()
            count = sum(row["count"] for row in rows)
            title = f"SignalFeed: Verarbeitungsfehler ({count})"
            body = "\n".join(
                f"{row['count']}× {row['message']}"
                for row in sorted(rows, key=lambda row: row["message"])
            )
            feed_id = sha256(target_feed.encode()).hexdigest()
            self._conn.execute(
                """INSERT INTO articles (
                       dedup_key, source_id, target_feed, url, canonical_url, title_original,
                       first_seen_at, status, keep, urgent, title_de, summary_html, published_at_feed
                   ) VALUES (?, '', ?, '', '', ?, ?, 'evaluated', 1, 0, ?, ?, ?)""",
                (f"errors:{feed_id}:{slot}", target_feed, title, _iso(now), title, body, _iso(now)),
            )
            self._put_state(f"error_report_date:{target_feed}", slot.isoformat())
            self._put_state(f"rss_pending:{target_feed}", "1")
        return True

    def prune_summaries(self, older_than: datetime) -> int:
        """Clear old summaries while retaining deduplication state."""
        cur = self._conn.execute(
            """
            UPDATE articles SET summary_html=NULL, title_de=NULL,
                why_it_matters=NULL
            WHERE status='evaluated' AND summary_html IS NOT NULL
              AND COALESCE(published_at, first_seen_at) < ?
            """,
            (_iso(older_than),),
        )
        self._conn.execute(
            """DELETE FROM pending_articles WHERE dedup_key IN (
                   SELECT dedup_key FROM articles
                   WHERE COALESCE(published_at, first_seen_at) < ?)""",
            (_iso(older_than),),
        )
        self._conn.commit()
        return cur.rowcount

    @staticmethod
    def _row(row: sqlite3.Row) -> ArticleRow:
        return ArticleRow(
            dedup_key=row["dedup_key"],
            source_id=row["source_id"],
            source_name=row["source_name"] or "",
            target_feed=row["target_feed"],
            url=row["url"],
            feed_guid=row["feed_guid"],
            title_original=row["title_original"],
            published_at=_from_iso(row["published_at"]),
            first_seen_at=_from_iso(row["first_seen_at"]),
            status=row["status"],
            keep=bool(row["keep"]),
            score=row["score"] or 0,
            urgent=bool(row["urgent"]),
            title_de=row["title_de"] or "",
            summary_html=row["summary_html"] or "",
            why_it_matters=row["why_it_matters"] or "",
            published_at_feed=_from_iso(row["published_at_feed"]),
        )

    # -- key/value state ---------------------------------------------------

    def get_state(self, key: str) -> str | None:
        row = self._conn.execute(
            "SELECT value FROM state WHERE key=?", (key,)
        ).fetchone()
        return row["value"] if row else None

    def set_state(self, key: str, value: str) -> None:
        with self._conn:
            self._put_state(key, value)

    def _put_state(self, key: str, value: str) -> None:
        self._conn.execute(
            "INSERT INTO state (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )

    def _delete_state(self, *keys: str) -> int:
        placeholders = ", ".join("?" for _ in keys)
        return self._conn.execute(f"DELETE FROM state WHERE key IN ({placeholders})", keys).rowcount
