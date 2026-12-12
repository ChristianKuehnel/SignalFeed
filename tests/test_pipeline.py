from __future__ import annotations

import json
from dataclasses import replace
from datetime import timedelta
from xml.etree import ElementTree

import httpx
import pytest
import respx

from conftest import ARTICLE_HTML, FakeLLM, RSS_FEED, ev
from signalfeed import __version__
from signalfeed.config import AppConfig, FeedDefinition, SourceDefinition
from signalfeed.db import Database
from signalfeed.feeds import items_from_source
from signalfeed.llm import LLMError, LLMRequestUncertain, OpenAICompatibleClient
from signalfeed.pipeline import CycleSummary, Pipeline


def feed_config(fetch_full_text=False, *, allow_urgent=False):
    return AppConfig.model_validate(
        {
            "global_config": {
                "min_relevance_score": 7,
                "target_language": "de",
                "feeds": {
                    "makro": {
                        "title": "Makro", "description": "d",
                        "output_filename": "feed_makro.xml",
                    }
                },
                "base_system_prompt": "base prompt",
            },
            "sources": [
                {
                    "id": "src", "name": "Source",
                    "url": "https://news.example.com/rss", "type": "rss",
                    "target_feed": "makro", "fetch_full_text": fetch_full_text,
                    "allow_urgent": allow_urgent,
                    "exclude_title_patterns": ["\\[heise\\+\\]"],
                    "prompt": "source prompt",
                }
            ],
        }
    )


def make(settings, config, db, llm, http, clock):
    return Pipeline(settings, config, db, llm, http, now_fn=clock)


def third_dedup(config):
    items = items_from_source(config.sources[0], RSS_FEED.encode())
    return [i.dedup_key for i in items if i.title.startswith("[heise+]")][0]


def test_first_cycle_registers_excludes_and_evaluates(settings, db, http, clock):
    config = feed_config()
    llm = FakeLLM([ev(urgent=False, score=8), ev(urgent=True, score=9)])
    with respx.mock:
        respx.get("https://news.example.com/rss").respond(200, content=RSS_FEED)
        summary = make(settings, config, db, llm, http, clock).run_cycle()

    assert summary.new_items == 2
    assert summary.excluded == 1
    assert summary.evaluated == 2
    assert summary.kept == 2
    assert summary.failed == 0
    # excluded item is never stored
    assert not db.article_exists(third_dedup(config))
    # Operator instructions and article data go to separate message roles.
    sys_prompt, user_prompt = llm.calls[0]
    assert sys_prompt.startswith("base prompt\n")
    assert "source prompt" in sys_prompt
    assert "source prompt" not in user_prompt
    article = json.loads(user_prompt)
    assert article["title"] == "Article one"
    assert article["text"] == "Teaser one"


def test_restart_does_not_reinvoke_model(settings, db, http, clock):
    config = feed_config()
    first = FakeLLM([ev(), ev()])
    with respx.mock:
        respx.get("https://news.example.com/rss").respond(200, content=RSS_FEED)
        make(settings, config, db, first, http, clock).run_cycle()
        assert len(first.calls) == 2

    second = FakeLLM([])
    reopened = Database(db.path)
    try:
        with respx.mock:
            respx.get("https://news.example.com/rss").respond(200, content=RSS_FEED)
            make(settings, config, reopened, second, http, clock).run_cycle()
            assert second.calls == []  # no model calls for already-evaluated items
    finally:
        reopened.close()


def test_urgent_published_immediately_standard_waits_for_next_slot(
    settings, db, http, clock
):
    config = feed_config(allow_urgent=True)
    # Cycle 1 at 12:00 UTC (13:00 Madrid) -> digest slot is due, both publish.
    first = FakeLLM([ev(urgent=False, score=8), ev(urgent=True, score=9)])
    with respx.mock:
        respx.get("https://news.example.com/rss").respond(200, content=RSS_FEED)
        s1 = make(settings, config, db, first, http, clock).run_cycle()
    assert s1.urgent_published >= 1
    assert s1.digest_published >= 1

    # A new standard item appears on the next poll, same day (slot consumed).
    clock.advance(hours=1)  # 13:00 UTC
    new_item = (
        "<item><title>Article four standard</title>"
        "<link>https://news.example.com/a/four</link>"
        "<guid>four-guid</guid><pubDate>Wed, 02 Dec 2026 12:00:00 GMT</pubDate>"
        "<description>Teaser four</description></item>"
    )
    feed2 = RSS_FEED.replace("</channel></rss>", new_item + "</channel></rss>")
    second = FakeLLM([ev(urgent=False, score=8)])  # only the new item
    with respx.mock:
        respx.get("https://news.example.com/rss").respond(200, content=feed2)
        s2 = make(settings, config, db, second, http, clock).run_cycle()
    # the new standard item is kept but NOT published yet (slot already used)
    four = [i for i in items_from_source(config.sources[0], feed2.encode())
            if i.title.startswith("Article four")][0]
    assert db.status_of(four.dedup_key) == "evaluated"
    assert db.published_at_feed_of(four.dedup_key) is None
    assert s2.urgent_published == 0

    # Cross the midnight/07:00 boundary -> next slot, digest releases it.
    clock.advance(hours=16)  # ~05:00 UTC next day -> 06:00 Madrid (pre-digest)
    third = FakeLLM([])
    with respx.mock:
        respx.get("https://news.example.com/rss").respond(200, content=feed2)
        make(settings, config, db, third, http, clock).run_cycle()
    # Still before 07:00 local, so the new slot is not yet due.
    assert db.published_at_feed_of(four.dedup_key) is None

    clock.advance(hours=2)  # 07:00 UTC -> 08:00 Madrid, slot due
    fourth = FakeLLM([])
    with respx.mock:
        respx.get("https://news.example.com/rss").respond(200, content=feed2)
        s4 = make(settings, config, db, fourth, http, clock).run_cycle()
    assert db.published_at_feed_of(four.dedup_key) is not None
    assert s4.digest_published >= 1


@pytest.mark.parametrize("previously_allowed", [False, True])
def test_urgent_output_waits_for_digest_without_permission(
    settings, db, http, clock, previously_allowed,
):
    source = feed_config(allow_urgent=previously_allowed).sources[0]
    with respx.mock:
        respx.get(source.url).respond(200, content=RSS_FEED)
        pipeline = make(settings, feed_config(allow_urgent=previously_allowed), db,
                        FakeLLM([ev(title="Pending", urgent=True)]), http, clock)
        summary = pipeline.collect()
    assert pipeline.evaluate_next(summary)
    db.set_state("digest_date:makro", clock().date().isoformat())

    # The current configuration has no opt-in, including for previously queued items.
    publisher = make(settings, feed_config(), db, FakeLLM([]), http, clock)
    publisher.publish(summary)
    path = settings.output_dir / "feed_makro.xml"
    assert not ElementTree.parse(path).findall("./channel/item")
    assert summary.urgent_published == 0

    clock.advance(days=1)
    publisher.publish(summary)
    article, = ElementTree.parse(path).findall("./channel/item")
    assert article.findtext("title") == "Pending · Source"
    assert article.find("category") is None
    assert summary.digest_published == 1


def test_restart_before_todays_digest_catches_up_the_first_missed_slot(settings, db, http, clock):
    config = feed_config()
    clock.advance(hours=-6, minutes=-1)  # 06:59 Madrid, before the first digest.
    llm = FakeLLM([ev(title="Ready before digest"), ev(title="Ready after digest")])
    pipeline = make(settings, config, db, llm, http, clock)
    with respx.mock:
        respx.get(config.sources[0].url).respond(200, content=RSS_FEED)
        summary = pipeline.collect()
    assert pipeline.evaluate_next(summary)
    pipeline.publish(summary, bootstrap=True)
    assert summary.digest_published == 0

    # Persist a late result without running publication at the missed slot.
    clock.advance(minutes=2)
    assert pipeline.evaluate_next(summary)
    assert db.get_state("digest_date:makro") is None

    clock.advance(hours=23, minutes=29)  # 06:30 Madrid the next day.
    reopened = Database(db.path)
    try:
        pipeline = make(settings, config, reopened, FakeLLM([]), http, clock)
        path = settings.output_dir / "feed_makro.xml"

        def titles():
            return [item.findtext("title") for item in ElementTree.parse(path).findall("./channel/item")]

        caught_up = CycleSummary()
        pipeline.publish(caught_up, bootstrap=True)
        assert caught_up.digest_published == 1
        assert reopened.get_state("digest_date:makro") == "2026-12-02"
        assert titles() == ["Ready before digest · Source"]
        repeat = CycleSummary()
        pipeline.publish(repeat, refresh=False, bootstrap=True)
        assert repeat.digest_published == 0

        clock.advance(minutes=30)
        next_digest = CycleSummary()
        pipeline.publish(next_digest, refresh=False, bootstrap=True)
        assert next_digest.digest_published == 1
        assert titles() == ["Ready after digest · Source", "Ready before digest · Source"]
    finally:
        reopened.close()


def test_failed_item_is_retried_next_cycle(settings, db, http, clock):
    config = feed_config()
    one = FakeLLM([LLMError("boom"), ev(urgent=False, score=8)])
    with respx.mock:
        respx.get("https://news.example.com/rss").respond(200, content=RSS_FEED)
        s1 = make(settings, config, db, one, http, clock).run_cycle()
    assert s1.failed == 1
    assert s1.evaluated == 1  # only "two" succeeded

    clock.advance(minutes=30)
    retry = FakeLLM([ev(urgent=False, score=8)])  # only "one" is retried
    with respx.mock:
        respx.get("https://news.example.com/rss").respond(200, content=RSS_FEED)
        s2 = make(settings, config, db, retry, http, clock).run_cycle()
    assert s2.failed == 0
    assert len(retry.calls) == 1  # "one" again; "two" was already evaluated


def error_reports(settings, filename="feed_makro.xml"):
    return ElementTree.parse(settings.output_dir / filename).findall(
        "./channel/item[category='processing-errors']"
    )


def test_daily_error_report_aggregates_cycle_and_survives_restart(settings, db, http, clock):
    config = feed_config()
    config.global_config.feeds["other"] = FeedDefinition(
        title="Other", output_filename="other.xml"
    )
    config.sources.append(config.sources[0].model_copy(update={
        "id": "offline", "url": "https://offline.example.com/rss?token=private",
    }))
    with respx.mock:
        respx.get(config.sources[0].url).respond(200, content=RSS_FEED)
        offline = respx.get(config.sources[1].url).respond(503)
        llm = FakeLLM([LLMError("private reply"), LLMError("another private reply")])
        summary = make(settings, config, db, llm, http, clock).run_cycle()
        assert len(summary.errors) == 3
        report, = error_reports(settings)
        first_guid = report.findtext("guid")
        assert report.findtext("title") == "SignalFeed: Verarbeitungsfehler (3)"
        body = report.findtext("description")
        assert f"2× Quelle src – Modellbewertung: LLMError (SignalFeed v{__version__})" in body
        assert f"1× Quelle offline – Feed-Abruf: HTTP 503 (SignalFeed v{__version__})" in body
        assert "private" not in body
        assert not error_reports(settings, "other.xml")

        clock.advance(minutes=30)
        make(settings, config, db, FakeLLM([ev(), ev()]), http, clock).run_cycle()
        assert [r.findtext("guid") for r in error_reports(settings)] == [first_guid]

        # The next day's run has no new errors; it still publishes the buffered failure.
        offline.respond(200, content="<rss version='2.0'><channel><title>ok</title></channel></rss>")
        clock.advance(hours=17)  # 06:30 local, still in the previous slot
        restarted = Database(db.path)
        try:
            pipeline = make(settings, config, restarted, FakeLLM([]), http, clock)
            pipeline.run_cycle()
            assert len(error_reports(settings)) == 1
            clock.advance(minutes=30)  # 07:00 local
            assert not pipeline.run_cycle().errors
            latest, previous = error_reports(settings)
            assert latest.findtext("title") == "SignalFeed: Verarbeitungsfehler (1)"
            assert latest.findtext("guid") != first_guid
            assert previous.findtext("guid") == first_guid
            clock.advance(days=1)
            pipeline.run_cycle()
            assert len(error_reports(settings)) == 2
        finally:
            restarted.close()


def test_interrupted_model_is_reported_without_continuing_evaluation(settings, db, http, clock):
    llm = FakeLLM([LLMRequestUncertain("request may still be running"), ev()])
    with respx.mock:
        respx.get("https://news.example.com/rss").respond(200, content=RSS_FEED)
        pipeline = make(settings, feed_config(), db, llm, http, clock)
        assert pipeline.run_cycle().failed == 1
        assert pipeline.progress()["model"]["state"] == "blocked"

    assert len(llm.calls) == 1
    report, = error_reports(settings)
    body = report.findtext("description")
    assert "Schutzstopp:" in body
    assert "Verarbeitung angehalten" in body
    assert "signalfeed resume-model --backend-idle" in body


def test_fetch_blocks_show_the_right_config_action(settings, db, http, clock, caplog):
    config = feed_config(fetch_full_text=True)
    config.sources.append(config.sources[0].model_copy(update={
        "id": "redirected", "url": "https://redirected.example/rss",
    }))
    llm = FakeLLM([ev(), ev()])
    with respx.mock:
        respx.get("https://redirected.example/rss").respond(301, headers={
            "Location": "https://feeds.publisher.example/feed?token=private",
        })
        respx.get("https://news.example.com/rss").respond(200, content=RSS_FEED)
        respx.get("https://news.example.com/a/one").respond(301, headers={
            "Location": "https://articles.publisher.example/story?token=private",
        })
        respx.get("https://news.example.com/a/two").respond(403)
        pipeline = make(settings, config, db, llm, http, clock)
        assert pipeline.run_cycle().evaluated == 2
        assert pipeline.progress()["feeds"]["makro"]["last_poll"]["failed"] == 1

    report, = error_reports(settings)
    body = report.findtext("description")
    assert "Quelle redirected – Feed-Abruf: Sicherheitsblockade:" in body
    assert "feeds.publisher.example" in body
    assert "allowed_feed_hosts" in body
    assert "Quelle src – Volltextabruf (Feed-Teaser verwendet): Sicherheitsblockade:" in body
    assert "articles.publisher.example" in body
    assert "allowed_article_hosts" in body
    assert "allowed_article_hosts" in caplog.text
    assert "private" not in body
    assert "private" not in caplog.text
    assert "Teaser one" in {json.loads(user)["text"] for _, user in llm.calls}


def test_model_errors_are_distinguished_in_rss_and_logs(settings, db, http, clock, caplog):
    with respx.mock, httpx.Client() as model_http:
        respx.get("https://news.example.com/rss").respond(200, content=RSS_FEED)
        route = respx.post("https://llm.test/v1/chat/completions")
        route.side_effect = [
            httpx.Response(200, json={"choices": [{
                "message": {"content": '{"keep": false, "score": "private value"}'},
            }]}),
            httpx.Response(200, json={
                "choices": [{
                    "message": {"content": '{"private reply'}, "finish_reason": "length",
                }],
                "usage": {
                    "prompt_tokens": 900, "completion_tokens": 8192,
                    "completion_tokens_details": {"reasoning_tokens": 8100},
                    "other_field": "private value",
                },
            }),
        ]
        llm = OpenAICompatibleClient("https://llm.test/v1", "model", http_client=model_http,
                                     max_tokens=8192)
        assert make(settings, feed_config(), db, llm, http, clock).run_cycle().failed == 2
        assert json.loads(route.calls.last.request.content)["max_tokens"] == 8192

    report, = error_reports(settings)
    body = report.findtext("description")
    assert (
        "1× Quelle src – Modellbewertung: Modellantwort entspricht nicht dem Bewertungsschema"
        in body
    )
    assert "1× Quelle src – Modellbewertung: Modellantwort wegen Tokenlimit abgeschnitten" in body
    assert "source src" in caplog.text
    assert "score:int_type" in caplog.text
    assert (
        "max_tokens=8192, prompt_tokens=900, completion_tokens=8192, reasoning_tokens=8100"
        in caplog.text
    )
    assert "score:int_type" not in body
    assert "private" not in body
    assert "private" not in caplog.text


def test_invalid_output_exhausts_only_one_articles_retry_budget(settings, db, http, clock):
    llm = FakeLLM([LLMError("private output"), ev(urgent=True), LLMError("bad"), LLMError("bad")])
    config = feed_config(allow_urgent=True)
    pipeline = make(settings, config, db, llm, http, clock)
    with respx.mock:
        respx.get(config.sources[0].url).respond(200, content=RSS_FEED)
        assert pipeline.run_cycle().evaluated == 1
        clock.advance(minutes=30)
        assert pipeline.run_cycle().failed == 1
        clock.advance(minutes=60)
        assert pipeline.run_cycle().failed == 1
        clock.advance(hours=4)
        assert pipeline.run_cycle().failed == 0

    assert len(llm.calls) == 4
    rss = ElementTree.parse(settings.output_dir / "feed_makro.xml")
    assert len(rss.findall("./channel/item[category='urgent']")) == 1
    assert "private output" not in (settings.output_dir / "feed_makro.xml").read_text()


def test_failed_rss_write_keeps_previous_file_and_retries(settings, db, http, clock, monkeypatch):
    config = feed_config(allow_urgent=True)
    llm = FakeLLM([ev(urgent=True), ev(keep=False)])
    pipeline = make(settings, config, db, llm, http, clock)
    pipeline.publish(CycleSummary())
    path = settings.output_dir / "feed_makro.xml"
    original = path.read_bytes()
    write = pipeline._write_feed

    def fail(*args):
        raise OSError("private path")

    monkeypatch.setattr(pipeline, "_write_feed", fail)
    with respx.mock:
        respx.get(config.sources[0].url).respond(200, content=RSS_FEED)
        assert pipeline.run_cycle().feeds_written == 0
    assert path.read_bytes() == original
    feed = pipeline.progress()["feeds"]["makro"]
    assert feed["last_publication_at"] is None
    assert feed["write_error"] == "OSError"

    clock.advance(seconds=30)
    monkeypatch.setattr(pipeline, "_write_feed", write)
    assert pipeline.publish(CycleSummary(), refresh=False) == 1
    assert pipeline.publish(CycleSummary(), refresh=False) == 0
    feed = pipeline.progress()["feeds"]["makro"]
    assert feed["last_publication_at"] == clock().isoformat()
    assert feed["write_error"] is None
    assert len(ElementTree.parse(path).findall("./channel/item[category='urgent']")) == 1


def test_http_500_backoff_recovers_without_duplicate_items(settings, db, http, clock):
    config = feed_config(allow_urgent=True)
    calls = []

    def respond(request):
        assert "in_flight" in db.model_state()
        calls.append(request)
        if len(calls) <= 2:
            return httpx.Response(500)
        return httpx.Response(200, json={
            "choices": [{"message": {"content": '{"keep":true,"score":8,"urgent":true}'}}],
        })

    with httpx.Client(transport=httpx.MockTransport(respond)) as backend, respx.mock:
        llm = OpenAICompatibleClient(settings.llm_base_url, settings.llm_model, http_client=backend)
        respx.get(config.sources[0].url).respond(200, content=RSS_FEED)
        pipeline = make(settings, config, db, llm, http, clock)
        assert pipeline.run_cycle().failed == 1
        assert pipeline.progress()["model"]["state"] == "backoff"
        clock.advance(seconds=4)
        pipeline.run_cycle()
        assert len(calls) == 1
        clock.advance(seconds=1)
        assert pipeline.run_cycle().failed == 1
        clock.advance(seconds=9)
        pipeline.run_cycle()
        assert len(calls) == 2
        clock.advance(seconds=1)
        assert pipeline.run_cycle().evaluated == 2
        assert pipeline.progress()["model"]["state"] == "ready"
        pipeline.run_cycle()

    assert len(calls) == 4
    rss = ElementTree.parse(settings.output_dir / "feed_makro.xml")
    guids = [item.findtext("guid") for item in rss.findall("./channel/item[category='urgent']")]
    assert len(guids) == len(set(guids)) == 2


def test_prolonged_model_outage_caps_backoff_and_preserves_rss(settings, db, http, clock):
    settings = replace(settings, source_request_delay_seconds=0)
    config = feed_config(allow_urgent=True)
    calls = []
    outage = True
    rss_path = settings.output_dir / "feed_makro.xml"

    def respond(request):
        calls.append(request)
        if outage and len(calls) > 1:
            return httpx.Response(500)
        title = "Existing article" if len(calls) == 1 else "Recovered article"
        return httpx.Response(200, json={
            "choices": [{"message": {"content": ev(title=title, urgent=True).model_dump_json()}}],
        })

    def urgent_items():
        return ElementTree.parse(rss_path).findall("./channel/item[category='urgent']")

    with httpx.Client(transport=httpx.MockTransport(respond)) as backend, respx.mock:
        llm = OpenAICompatibleClient(settings.llm_base_url, settings.llm_model, http_client=backend)
        respx.get(config.sources[0].url).respond(200, content=RSS_FEED)
        pipeline = make(settings, config, db, llm, http, clock)
        first = pipeline.run_cycle()
        assert first.evaluated == first.failed == 1
        existing, = urgent_items()
        existing_guid = existing.findtext("guid")

        # Stay down for another attempt after reaching the cap: it must stay at 300 seconds.
        delays = (5, 10, 20, 40, 80, 160, 300, 300)
        for failures, delay in enumerate(delays, start=1):
            assert len(calls) == failures + 1  # Includes the initial successful evaluation.
            state = pipeline.progress()["model"]
            assert state["state"] == "backoff"
            assert state["retry_at"] == (clock() + timedelta(seconds=delay)).isoformat()

            clock.advance(seconds=delay - 1)
            waiting = pipeline.run_cycle()
            assert waiting.sources == 1
            assert waiting.evaluated == waiting.failed == 0
            assert len(calls) == failures + 1
            assert [item.findtext("guid") for item in urgent_items()] == [existing_guid]

            if failures < len(delays):
                clock.advance(seconds=1)
                assert pipeline.run_cycle().failed == 1

        outage = False
        clock.advance(seconds=1)
        assert pipeline.run_cycle().evaluated == 1
        assert pipeline.progress()["model"]["state"] == "ready"
        assert pipeline.run_cycle().evaluated == 0

    assert len(calls) == len(delays) + 2
    items = urgent_items()
    assert {item.findtext("title") for item in items} == {
        "Existing article · Source", "Recovered article · Source",
    }
    guids = [item.findtext("guid") for item in items]
    assert len(guids) == len(set(guids)) == 2
    assert existing_guid in guids


def test_unknown_target_feed_is_reported(settings, db, http, clock):
    config = feed_config()
    config.sources[0] = SourceDefinition(
        id="src", name="Source", url="https://news.example.com/rss",
        target_feed="missing",
    )
    llm = FakeLLM([])
    with respx.mock:
        respx.get("https://news.example.com/rss").respond(200, content=RSS_FEED)
        summary = make(settings, config, db, llm, http, clock).run_cycle()
    assert any("missing" in e for e in summary.errors)
    assert summary.new_items == 0


def test_low_score_does_not_publish_even_if_marked_urgent(settings, db, http, clock):
    llm = FakeLLM([ev(score=4, urgent=True), ev(score=8, urgent=True)])
    with respx.mock:
        respx.get("https://news.example.com/rss").respond(200, content=RSS_FEED)
        summary = make(settings, feed_config(allow_urgent=True), db, llm, http, clock).run_cycle()
    assert summary.urgent_published == 1
    assert summary.digest_published == 0
    rss = (settings.output_dir / "feed_makro.xml").read_text()
    assert "/a/two" in rss and "/a/one" not in rss


def test_duplicate_url_across_sources_is_not_evaluated_twice(settings, db, http, clock):
    config = feed_config()
    config.sources.append(config.sources[0].model_copy(update={
        "id": "secondary", "url": "https://news.example.com/second",
    }))
    with respx.mock:
        respx.get("https://news.example.com/rss").respond(200, content=RSS_FEED)
        respx.get("https://news.example.com/second").respond(
            200, content=RSS_FEED.replace("/a/one", "/a/one?utm_source=other"))
        llm = FakeLLM([ev(), ev()])
        summary = make(settings, config, db, llm, http, clock).run_cycle()
    assert summary.evaluated == summary.duplicates == 2


def test_full_text_and_paywall_fallback(settings, db, http, clock):
    with respx.mock:
        respx.get("https://news.example.com/rss").respond(200, content=RSS_FEED)
        respx.get("https://news.example.com/a/one").respond(200, content=ARTICLE_HTML)
        respx.get("https://news.example.com/a/two").respond(403)
        llm = FakeLLM([ev(), ev()])
        make(settings, feed_config(fetch_full_text=True), db, llm, http, clock).run_cycle()
    assert "extracted main body" in llm.calls[0][1]
    assert "Teaser two" in llm.calls[1][1]


def test_queued_items_survive_restart_and_source_outage(settings, http, clock):
    config = feed_config()
    path = settings.data_dir / "signalfeed.db"
    first = Database(path)
    try:
        with respx.mock:
            respx.get("https://news.example.com/rss").respond(200, content=RSS_FEED)
            pipeline = make(settings, config, first, FakeLLM([]), http, clock)
            assert pipeline.collect().new_items == 2
    finally:
        first.close()

    restarted = Database(path)
    try:
        llm = FakeLLM([ev(), ev()])
        with respx.mock:
            respx.get("https://news.example.com/rss").respond(503)
            result = make(settings, config, restarted, llm, http, clock).run_cycle()
        assert result.sources == 0
        assert result.evaluated == result.digest_published == 2
        assert "Teaser one" in llm.calls[0][1]
    finally:
        restarted.close()
