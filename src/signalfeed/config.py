"""Configuration models and runtime settings.

Content configuration (feeds, sources, prompts, thresholds) lives in
``config.yaml``. Secrets and operational settings (LLM endpoint, schedules,
ports, paths) are read from the environment. The two are deliberately kept
apart so a private ``config.yaml`` never needs to leave the host while the
service image stays generic.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from datetime import time
from ipaddress import ip_address
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import httpx

import yaml
from pydantic import BaseModel, Field, ValidationError, field_validator, model_validator


# ---------------------------------------------------------------------------
# config.yaml schema
# ---------------------------------------------------------------------------

class FeedDefinition(BaseModel):
    title: str
    description: str = ""
    output_filename: str

    @field_validator("output_filename")
    @classmethod
    def _safe_filename(cls, value: str) -> str:
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*\.xml", value):
            raise ValueError("output_filename must be a plain file name, e.g. 'feed_makro.xml'")
        return value


class SourceDefinition(BaseModel):
    id: str
    name: str
    url: str
    type: Literal["rss", "atom", "scraper_or_rss_bridge"] = "rss"
    target_feed: str
    fetch_full_text: bool = False
    allow_urgent: bool = False
    allowed_feed_hosts: list[str] = Field(default_factory=list)
    allowed_article_hosts: list[str] = Field(default_factory=list)
    exclude_title_patterns: list[str] = Field(default_factory=list)
    prompt: str = ""

    @field_validator("url")
    @classmethod
    def _valid_url(cls, value: str) -> str:
        parts = urlsplit(value)
        if parts.scheme != "https" or not parts.hostname or parts.username is not None:
            raise ValueError("feed URL must be HTTPS without credentials")
        return value

    @field_validator("allowed_feed_hosts", "allowed_article_hosts")
    @classmethod
    def _valid_host_patterns(cls, values: list[str]) -> list[str]:
        patterns = []
        for value in values:
            pattern = value.lower().removesuffix(".")
            host = pattern.removeprefix("*.")
            if host == pattern:
                try:
                    patterns.append(str(ip_address(host)))
                    continue
                except ValueError:
                    pass
            labels = host.split(".")
            if any(not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
                   for label in labels) or (host != pattern and len(labels) < 2):
                raise ValueError("use a hostname, IP address, or *.example.com")
            patterns.append(pattern)
        return patterns

    @field_validator("exclude_title_patterns")
    @classmethod
    def _valid_patterns(cls, values: list[str]) -> list[str]:
        for value in values:
            try:
                re.compile(value)
            except re.error as exc:
                raise ValueError(f"invalid title regex: {exc}") from exc
        return values


class GlobalConfig(BaseModel):
    min_relevance_score: int = Field(default=7, ge=1, le=10)
    target_language: str = "de"
    feeds: dict[str, FeedDefinition] = Field(min_length=1)
    base_system_prompt: str = ""


class AppConfig(BaseModel):
    global_config: GlobalConfig
    sources: list[SourceDefinition] = Field(default_factory=list)

    @model_validator(mode="after")
    def _check_references(self) -> AppConfig:
        feeds = self.global_config.feeds
        if len({feed.output_filename for feed in feeds.values()}) != len(feeds):
            raise ValueError("duplicate output_filename")
        if len({source.id for source in self.sources}) != len(self.sources):
            raise ValueError("duplicate source id")
        for source in self.sources:
            if source.target_feed not in feeds:
                raise ValueError(f"source {source.id}: unknown target_feed {source.target_feed}")
        return self

    def compiled_filters(self) -> dict[str, list[re.Pattern[str]]]:
        return {
            src.id: [re.compile(p) for p in src.exclude_title_patterns]
            for src in self.sources
        }

    def feed_names(self) -> set[str]:
        return set(self.global_config.feeds)


def load_app_config(path: Path) -> AppConfig:
    """Parse and validate ``config.yaml``.

    Raises ``ConfigError`` on any structural problem so the caller can keep
    the last known-good configuration.
    """
    try:
        return AppConfig.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))
    except (OSError, UnicodeError, yaml.YAMLError, ValidationError) as exc:
        raise ConfigError(f"{path}: {exc}") from exc


class ConfigError(Exception):
    """Raised when ``config.yaml`` is missing or invalid."""


# ---------------------------------------------------------------------------
# runtime settings (environment)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Settings:
    config_path: Path
    data_dir: Path
    output_dir: Path
    llm_base_url: str
    llm_api_key: str
    llm_model: str
    llm_timeout_seconds: int
    poll_interval_minutes: int
    digest_time: time
    timezone_name: str
    http_host: str
    http_port: int
    user_agent: str
    retention_days: int
    max_feed_items: int
    public_base_url: str = ""
    source_request_delay_seconds: int = 1
    llm_json_schema: bool = False
    llm_max_tokens: int = 4096
    llm_disable_reasoning: bool = False

    @property
    def http_enabled(self) -> bool:
        return self.http_port > 0


def settings_from_env(environ: dict[str, str] | None = None) -> Settings:
    env = os.environ if environ is None else environ

    def number(name: str, default: int, minimum: int = 1, maximum: int | None = None) -> int:
        value = int(env.get(name) or default)
        if value < minimum or (maximum is not None and value > maximum):
            raise ValueError(f"invalid {name}: {value}")
        return value

    base_url = env.get("LLM_BASE_URL", "https://localhost:8080/v1")
    llm_url = httpx.URL(base_url)
    if not llm_url.host or llm_url.userinfo or llm_url.query or llm_url.fragment:
        raise ValueError("LLM_BASE_URL must be an absolute URL without credentials, query or fragment")
    if llm_url.scheme != "https" and not (
        llm_url.scheme == "http" and env.get("LLM_ALLOW_HTTP") == "1"
    ):
        raise ValueError("LLM_BASE_URL requires HTTPS (set LLM_ALLOW_HTTP=1 only on a trusted network)")
    timezone_name = env.get("TIMEZONE", "UTC")
    ZoneInfo(timezone_name)
    return Settings(
        config_path=Path(env.get("CONFIG_PATH", "config.yaml")),
        data_dir=Path(env.get("DATA_DIR", "data")),
        output_dir=Path(env.get("OUTPUT_DIR", "output")),
        llm_base_url=base_url,
        llm_api_key=env.get("LLM_API_KEY", ""),
        llm_model=env.get("LLM_MODEL", "default"),
        llm_timeout_seconds=number("LLM_TIMEOUT_SECONDS", 600),
        poll_interval_minutes=number("POLL_INTERVAL_MINUTES", 30),
        digest_time=datetime_digest(env.get("DIGEST_TIME", "07:00")),
        timezone_name=timezone_name,
        http_host=env.get("HTTP_HOST", "127.0.0.1"),
        http_port=number("HTTP_PORT", 8080, 0, 65535),
        user_agent=env.get(
            "USER_AGENT", "SignalFeed/0.1 (+self-hosted rss aggregator)"
        ),
        retention_days=number("RETENTION_DAYS", 7),
        max_feed_items=number("MAX_FEED_ITEMS", 100),
        public_base_url=env.get("PUBLIC_BASE_URL", ""),
        source_request_delay_seconds=number("SOURCE_REQUEST_DELAY_SECONDS", 1, 0),
        llm_json_schema=env.get("LLM_JSON_SCHEMA") == "1",
        llm_max_tokens=number("LLM_MAX_TOKENS", 4096),
        llm_disable_reasoning=env.get("LLM_DISABLE_REASONING") == "1",
    )


def datetime_digest(value: str) -> time:
    if not re.fullmatch(r"\d{2}:\d{2}", value):
        raise ValueError("DIGEST_TIME must be HH:MM")
    hour, minute = map(int, value.split(":"))
    return time(hour, minute)
