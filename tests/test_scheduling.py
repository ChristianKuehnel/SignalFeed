from dataclasses import replace
from datetime import datetime, timezone
from threading import Event, Thread
from time import monotonic
from xml.etree import ElementTree

import httpx

from conftest import RSS_FEED, ev
from signalfeed import cli
from signalfeed.llm import LLMError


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
