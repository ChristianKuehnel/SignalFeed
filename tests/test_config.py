from __future__ import annotations

import pytest

from signalfeed.config import AppConfig, ConfigError, load_app_config, settings_from_env


VALID = """
global_config:
  min_relevance_score: 7
  target_language: de
  feeds:
    makro:
      title: Makro
      description: d
      output_filename: feed_makro.xml
  base_system_prompt: base
sources:
  - id: src
    name: Source
    url: https://news.example.com/rss
    target_feed: makro
    exclude_title_patterns: ["x"]
    prompt: p
"""


def test_load_valid(tmp_path):
    path = tmp_path / "config.yaml"
    path.write_text(VALID)
    config = load_app_config(path)
    assert config.global_config.min_relevance_score == 7
    assert "makro" in config.global_config.feeds
    assert config.sources[0].id == "src"
    assert config.compiled_filters()["src"]


def test_missing_file(tmp_path):
    with pytest.raises(ConfigError):
        load_app_config(tmp_path / "nope.yaml")


def test_invalid_top_level(tmp_path):
    path = tmp_path / "config.yaml"
    path.write_text("- just\n- a\n- list\n")
    with pytest.raises(ConfigError):
        load_app_config(path)


def test_rejects_bad_feed_filename(tmp_path):
    path = tmp_path / "config.yaml"
    path.write_text(
        VALID.replace("feed_makro.xml", "../escape.xml")
    )
    with pytest.raises(ConfigError):
        load_app_config(path)


def test_rejects_bad_score(tmp_path):
    path = tmp_path / "config.yaml"
    path.write_text(VALID.replace("min_relevance_score: 7", "min_relevance_score: 0"))
    with pytest.raises(ConfigError):
        load_app_config(path)


def test_rejects_non_http_url(tmp_path):
    path = tmp_path / "config.yaml"
    path.write_text(VALID.replace("https://news.example.com/rss", "ftp://news.example.com"))
    with pytest.raises(ConfigError):
        load_app_config(path)


def test_settings_defaults_and_env(monkeypatch):
    monkeypatch.setenv("POLL_INTERVAL_MINUTES", "5")
    monkeypatch.setenv("DIGEST_TIME", "08:30")
    monkeypatch.setenv("HTTP_PORT", "9090")
    monkeypatch.setenv("LLM_MODEL", "qwen")
    monkeypatch.setenv("LLM_MAX_TOKENS", "8192")
    settings = settings_from_env()
    assert settings.poll_interval_minutes == 5
    assert settings.digest_time.hour == 8 and settings.digest_time.minute == 30
    assert settings.http_port == 9090
    assert settings.llm_model == "qwen"
    assert settings.llm_max_tokens == 8192
    assert settings.retention_days == 7


def test_http_disabled_when_port_zero(monkeypatch):
    monkeypatch.setenv("HTTP_PORT", "0")
    assert not settings_from_env().http_enabled
