from __future__ import annotations

from datetime import datetime, time, timedelta, timezone

import httpx
import pytest

from signalfeed.config import AppConfig, Settings
from signalfeed.db import Database
from signalfeed.llm import LLMEvaluation

RSS_FEED = (
    '<?xml version="1.0" encoding="UTF-8"?>'
    "<rss version='2.0'><channel><title>Test</title>"
    "<item><title>Article one</title>"
    "<link>https://news.example.com/a/one</link>"
    "<guid isPermaLink='true'>https://news.example.com/a/one</guid>"
    "<pubDate>Wed, 02 Dec 2026 06:00:00 GMT</pubDate>"
    "<description>&lt;p&gt;Teaser one&lt;/p&gt;</description></item>"
    "<item><title>Article two urgent</title>"
    "<link>https://news.example.com/a/two</link>"
    "<guid>two-guid</guid>"
    "<pubDate>Wed, 02 Dec 2026 05:00:00 GMT</pubDate>"
    "<description>Teaser two</description></item>"
    "<item><title>[heise+] Paywalled piece</title>"
    "<link>https://news.example.com/a/three</link>"
    "<guid>three-guid</guid>"
    "<description>teaser three</description></item>"
    "</channel></rss>"
)

ATOM_FEED = (
    "<?xml version='1.0' encoding='UTF-8'?><feed xmlns='http://www.w3.org/2005/Atom'>"
    "<title>Atom Test</title>"
    "<entry><title>Atom entry</title>"
    "<link href='https://atom.example.com/x'/>"
    "<id>tag:atom.example.com,2026:x</id>"
    "<published>2026-12-02T06:00:00Z</published>"
    "<summary>Atom teaser</summary></entry>"
    "</feed>"
)

ARTICLE_HTML = (
    b"<html><head><title>One</title></head><body>"
    b"<article><h1>Headline</h1>"
    b"<p>This is the extracted main body of article one. It is long enough "
    b"for a content extractor to return a meaningful passage for evaluation.</p>"
    b"</article></body></html>"
)


class Clock:
    def __init__(self, dt: datetime):
        self.dt = dt

    def __call__(self) -> datetime:
        return self.dt

    def advance(self, **kwargs) -> datetime:
        self.dt = self.dt + timedelta(**kwargs)
        return self.dt


class FakeLLM:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls: list[tuple[str, str]] = []

    def evaluate(self, system_prompt: str, user_prompt: str) -> LLMEvaluation:
        self.calls.append((system_prompt, user_prompt))
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def ev(keep=True, score=8, urgent=False, title="T", summary="- bullet", why="w") -> LLMEvaluation:
    return LLMEvaluation(
        keep=keep, score=score, urgent=urgent,
        title_de=title, summary_markdown=summary, why_it_matters=why,
    )


NOW = datetime(2026, 12, 2, 12, 0, 0, tzinfo=timezone.utc)


@pytest.fixture
def settings(tmp_path):
    return Settings(
        config_path=tmp_path / "config.yaml",
        data_dir=tmp_path / "data",
        output_dir=tmp_path / "output",
        llm_base_url="http://llm.test/v1",
        llm_api_key="",
        llm_model="default",
        llm_timeout_seconds=600,
        poll_interval_minutes=30,
        digest_time=time(7, 0),
        timezone_name="Europe/Madrid",
        http_host="127.0.0.1",
        http_port=0,
        user_agent="test-agent",
        retention_days=7,
        max_feed_items=100,
    )


@pytest.fixture
def app_config():
    return AppConfig.model_validate(
        {
            "global_config": {
                "min_relevance_score": 7,
                "target_language": "de",
                "feeds": {
                    "makro": {
                        "title": "Makro",
                        "description": "Makro feed",
                        "output_filename": "feed_makro.xml",
                    }
                },
                "base_system_prompt": "base prompt",
            },
            "sources": [
                {
                    "id": "src",
                    "name": "Source",
                    "url": "https://news.example.com/rss",
                    "type": "rss",
                    "target_feed": "makro",
                    "fetch_full_text": False,
                    "exclude_title_patterns": ["\\[heise\\+\\]"],
                    "prompt": "source prompt",
                }
            ],
        }
    )


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "data" / "signalfeed.db")
    yield database
    database.close()


@pytest.fixture
def http():
    client = httpx.Client(timeout=5)
    yield client
    client.close()


@pytest.fixture
def clock():
    return Clock(NOW)
