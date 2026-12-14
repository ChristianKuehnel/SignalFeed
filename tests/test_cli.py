from __future__ import annotations

import json

import respx
from signalfeed import cli
from conftest import NOW

from conftest import RSS_FEED
from signalfeed.cli import main


CONFIG = """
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
    exclude_title_patterns: ["\\\\[heise\\\\+\\\\]"]
    prompt: p
"""

MODEL_REPLY = {
    "keep": True,
    "score": 8,
    "urgent": False,
    "title_de": "Titel",
    "summary_markdown": "- Punkt",
    "why_it_matters": "weil",
}


def test_once_writes_feed_file(tmp_path, monkeypatch):
    class FixedClock:
        now = staticmethod(lambda _tz: NOW)

    monkeypatch.setattr(cli, "datetime", FixedClock)
    cfg = tmp_path / "config.yaml"
    cfg.write_text(CONFIG)
    monkeypatch.setenv("CONFIG_PATH", str(cfg))
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OUTPUT_DIR", str(tmp_path / "output"))
    monkeypatch.setenv("LLM_BASE_URL", "http://llm.test/v1")
    monkeypatch.setenv("LLM_ALLOW_HTTP", "1")
    monkeypatch.setenv("LLM_MODEL", "default")
    monkeypatch.setenv("LLM_DISABLE_REASONING", "1")
    monkeypatch.setenv("HTTP_PORT", "0")

    with respx.mock:
        respx.get("https://news.example.com/rss").respond(200, content=RSS_FEED)
        respx.get("http://llm.test/props?model=default").respond(
            200, json={"default_generation_settings": {"n_ctx": 4096}},
        )
        counter = respx.post("http://llm.test/v1/chat/completions/input_tokens").respond(
            200, json={"input_tokens": 1000},
        )
        completions = respx.post("http://llm.test/v1/chat/completions").respond(
            200,
            json={"choices": [{"message": {"role": "assistant",
                                           "content": json.dumps(MODEL_REPLY)}}]},
        )
        rc = main(["once"])

    assert rc == 0
    request = json.loads(completions.calls.last.request.content)
    assert request["max_tokens"] == 3080
    assert request["reasoning_effort"] == "none"
    assert json.loads(counter.calls.last.request.content)["reasoning_effort"] == "none"
    feed = tmp_path / "output" / "feed_makro.xml"
    assert feed.exists()
    body = feed.read_text()
    assert "<title>Makro</title>" in body
    assert "Titel" in body


def test_check_config_valid(tmp_path, monkeypatch):
    cfg = tmp_path / "config.yaml"
    cfg.write_text(CONFIG)
    monkeypatch.setenv("CONFIG_PATH", str(cfg))
    monkeypatch.setenv("HTTP_PORT", "0")
    import io
    from contextlib import redirect_stdout

    buf = io.StringIO()
    with redirect_stdout(buf):
        rc = main(["check-config"])
    assert rc == 0
    assert "config OK" in buf.getvalue()
    assert "makro" in buf.getvalue()


def test_check_config_invalid(tmp_path, monkeypatch):
    cfg = tmp_path / "config.yaml"
    cfg.write_text(
        "global_config:\n"
        "  min_relevance_score: 99\n"
        "  feeds:\n"
        "    makro:\n"
        "      title: M\n"
        "      output_filename: feed.xml\n"
    )
    monkeypatch.setenv("CONFIG_PATH", str(cfg))
    monkeypatch.setenv("HTTP_PORT", "0")
    import io
    from contextlib import redirect_stderr

    buf = io.StringIO()
    with redirect_stderr(buf):
        rc = main(["check-config"])
    assert rc == 1
    assert "INVALID" in buf.getvalue()


def test_once_refuses_to_overlap_running_worker(tmp_path, monkeypatch):
    state = tmp_path / "data"
    monkeypatch.setenv("DATA_DIR", str(state))
    with cli._instance_lock(state):
        assert main(["once"]) == 1
    assert not (state / "signalfeed.db").exists()
