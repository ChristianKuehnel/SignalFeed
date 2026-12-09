import json
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from threading import Event, Thread
from time import monotonic
from xml.etree import ElementTree

import httpx

from conftest import RSS_FEED, ev
from signalfeed import cli
from signalfeed.llm import LLMError, OpenAICompatibleClient


def test_poll_and_digest_progress_while_model_is_blocked(settings, app_config, monkeypatch):
    wall = datetime(2026, 12, 2, 5, 59, tzinfo=timezone.utc)
    elapsed = 0
    monkeypatch.setattr(cli, "monotonic", lambda: elapsed)

    class Clock:
        now = staticmethod(lambda _tz: wall)

    monkeypatch.setattr(cli, "datetime", Clock)
    settings = replace(settings, source_request_delay_seconds=0)
    settings.config_path.write_text(app_config.model_dump_json())
    second_call = Event()
    release = Event()
    second_poll = Event()
    stop = Event()
    calls = []
    requests = []
    errors = []

    class Model:
        def evaluate(self, system, prompt):
            calls.append(prompt)
            if len(calls) == 1:
                return ev(title="Daily item")
            second_call.set()
            assert release.wait(10)
            raise LLMError("unusable model response")

        def close(self):
            pass

    def fetch(request):
        requests.append(request)
        if len(requests) == 2:
            second_poll.set()
        return httpx.Response(200, content=RSS_FEED)

    def run():
        service = cli._Service(settings)
        service.http.close()
        service.llm.close()
        service.http = httpx.Client(transport=httpx.MockTransport(fetch))
        service.llm = Model()
        try:
            service.run(stop)
        except Exception as exc:
            errors.append(exc)
        finally:
            service.close()

    worker = Thread(target=run)
    worker.start()
    try:
        assert second_call.wait(5)
        path = settings.output_dir / "feed_makro.xml"
        assert ElementTree.parse(path).findall("./channel/item") == []
        # Cross 07:00 Madrid and make the next poll due while the model is busy.
        wall = wall.replace(hour=6, minute=0)
        elapsed = settings.poll_interval_minutes * 60
        assert second_poll.wait(5)
        deadline = monotonic() + 5
        while not ElementTree.parse(path).findall("./channel/item"):
            assert monotonic() < deadline
            Event().wait(0.01)
        titles = [item.findtext("title") for item in ElementTree.parse(path).findall("./channel/item")]
        assert titles == ["Daily item · Source"]
        assert len(calls) == 2
    finally:
        stop.set()
        release.set()
        worker.join(timeout=5)
    assert not worker.is_alive()
    assert not errors
    report, = ElementTree.parse(path).findall("./channel/item[category='processing-errors']")
    assert "1× Quelle src – Modellbewertung" in report.findtext("description")


def test_disconnect_pauses_only_model_and_survives_restart(settings, app_config, monkeypatch):
    wall = datetime(2026, 12, 2, 5, 59, tzinfo=timezone.utc)
    elapsed = 0
    settings = replace(settings, source_request_delay_seconds=0)
    app_config.sources[0].allow_urgent = True
    settings.config_path.write_text(app_config.model_dump_json())
    monkeypatch.setattr(cli, "datetime", type("Clock", (), {"now": staticmethod(lambda _tz: wall)}))
    monkeypatch.setattr(cli, "monotonic", lambda: elapsed)
    monkeypatch.setattr(cli, "settings_from_env", lambda: settings)
    status_path = settings.output_dir / "status.json"
    rss_path = settings.output_dir / "feed_makro.xml"
    model_calls = []
    errors = []

    def respond(request):
        model_calls.append(request)
        if len(model_calls) == 2:
            raise httpx.RemoteProtocolError("disconnected", request=request)
        first = len(model_calls) == 1
        reply = ev(title="Daily item" if first else "Recovered item", urgent=not first)
        return httpx.Response(200, json={"choices": [{"message": {"content": reply.model_dump_json()}}]})

    @contextmanager
    def worker():
        stop = Event()

        def run():
            with cli._instance_lock(settings.data_dir), httpx.Client(
                transport=httpx.MockTransport(respond)
            ) as backend:
                service = cli._Service(settings)
                service.http.close()
                service.llm.close()
                service.http = httpx.Client(transport=httpx.MockTransport(
                    lambda _: httpx.Response(200, content=RSS_FEED)
                ))
                service.llm = OpenAICompatibleClient(settings.llm_base_url, "test", http_client=backend)
                try:
                    service.run(stop)
                except Exception as exc:
                    errors.append(exc)
                finally:
                    service.close()

        thread = Thread(target=run)
        thread.start()
        try:
            yield
        finally:
            stop.set()
            thread.join(5)
            assert not thread.is_alive()
            assert not errors

    def wait_for_status(predicate):
        deadline = monotonic() + 5
        while monotonic() < deadline:
            if status_path.exists():
                status = json.loads(status_path.read_text())
                if predicate(status):
                    return status
            Event().wait(0.01)
        raise AssertionError(f"status not reached: {status_path.read_text()}")

    with worker():
        wait_for_status(lambda s: s["model"]["state"] == "blocked")
        # A digest and a successful, empty poll still complete while model work is paused.
        elapsed += settings.poll_interval_minutes * 60
        wall += timedelta(minutes=settings.poll_interval_minutes)
        status = wait_for_status(lambda s: s["feeds"]["makro"]["last_publication_at"]
                                 and s["feeds"]["makro"]["last_successful_poll_at"] == wall.isoformat())
        assert status["feeds"]["makro"]["last_poll"]["new_items"] == 0
        assert "Daily item" in rss_path.read_text()
        assert len(model_calls) == 2
        assert cli.main(["resume-model", "--backend-idle"]) == 1  # Worker still owns the lock.

    wall += timedelta(hours=1)
    with worker():
        status = wait_for_status(lambda s: s["feeds"]["makro"]["last_successful_poll_at"]
                                 == wall.isoformat())
        assert status["model"]["state"] == "blocked"
        assert len(model_calls) == 2

    assert cli.main(["resume-model", "--backend-idle"]) == 0
    with worker():
        wait_for_status(lambda s: s["model"]["state"] == "ready"
                        and s["feeds"]["makro"]["last_publication_at"] == wall.isoformat())
        items = ElementTree.parse(rss_path).findall("./channel/item")
        article_titles = [item.findtext("title") for item in items
                          if item.findtext("category") != "processing-errors"]
        assert sorted(article_titles) == ["Daily item · Source", "Recovered item · Source"]
        assert len(model_calls) == 3
