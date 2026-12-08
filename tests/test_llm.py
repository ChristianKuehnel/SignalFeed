from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import httpx
import pytest

from signalfeed.llm import LLMError, LLMRequestUncertain, OpenAICompatibleClient, parse_evaluation


def test_parse_plain_json():
    ev = parse_evaluation('{"keep": true, "score": 9, "urgent": true, "title_de": "T", "summary_markdown": "- a", "why_it_matters": "w"}')
    assert ev.keep and ev.urgent and ev.score == 9


def test_parse_strips_code_fence():
    raw = 'Here you go:\n```json\n{"keep": false, "score": 3}\n```\ndone'
    ev = parse_evaluation(raw)
    assert ev.keep is False and ev.score == 3


def test_parse_prose_around_json():
    raw = 'Sure. {"keep": true, "score": 8, "title_de": "x"} Thanks.'
    ev = parse_evaluation(raw)
    assert ev.title_de == "x"


def test_parse_missing_object_raises():
    with pytest.raises(LLMError):
        parse_evaluation("no json here at all")


def test_parse_invalid_schema_raises():
    with pytest.raises(LLMError):
        parse_evaluation('{"keep": true, "score": 99}')  # score out of range


@pytest.mark.parametrize("score", ["0", '"8"', "true"])
def test_parse_does_not_coerce_score(score):
    with pytest.raises(LLMError, match="schema validation"):
        parse_evaluation(f'{{"keep": false, "score": {score}}}')


def test_client_can_request_json_schema(respx_mock):
    route = respx_mock.post("http://llm.test/v1/chat/completions").respond(
        200, json={"choices": [{"message": {"content": '{"keep": false, "score": 1}'}}]}
    )
    with httpx.Client() as http:
        client = OpenAICompatibleClient("http://llm.test/v1", "model", http_client=http,
                                        json_schema=True)
        assert client.evaluate("sys", "usr").score == 1
    fmt = json.loads(route.calls.last.request.content)["response_format"]
    assert fmt["type"] == "json_schema"
    score = fmt["json_schema"]["schema"]["properties"]["score"]
    assert (score["minimum"], score["maximum"]) == (1, 10)


def test_client_posts_and_parses(respx_mock):
    respx_mock.post("http://llm.test/v1/chat/completions").respond(
        200,
        json={
            "choices": [
                {"message": {"role": "assistant",
                             "content": '{"keep": true, "score": 8, "urgent": false, "title_de": "T", "summary_markdown": "- a", "why_it_matters": "w"}'}}
            ]
        },
    )
    client = OpenAICompatibleClient("http://llm.test/v1", "model")
    ev = client.evaluate("sys", "usr")
    assert ev.keep is True
    assert client._client is not None


def test_client_handles_error_status(respx_mock):
    respx_mock.post("http://llm.test/v1/chat/completions").respond(500)
    client = OpenAICompatibleClient("http://llm.test/v1", "model")
    with pytest.raises(LLMError):
        client.evaluate("sys", "usr")


def test_client_handles_bad_shape(respx_mock):
    respx_mock.post("http://llm.test/v1/chat/completions").respond(200, json={"unexpected": 1})
    client = OpenAICompatibleClient("http://llm.test/v1", "model")
    with pytest.raises(LLMError):
        client.evaluate("sys", "usr")


def test_model_requests_never_overlap():
    first_entered, release_first = Event(), Event()
    second_started, second_entered = Event(), Event()
    calls = []

    def respond(request):
        calls.append(request)
        if len(calls) == 1:
            first_entered.set()
            assert release_first.wait(5)
        else:
            second_entered.set()
        return httpx.Response(200, json={
            "choices": [{"message": {"content": '{"keep": false, "score": 2}'}}],
        })

    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        model = OpenAICompatibleClient("https://llm.test/v1", "default", http_client=http)

        def second_call():
            second_started.set()
            return model.evaluate("system", "second")

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(model.evaluate, "system", "first")
            try:
                assert first_entered.wait(5)
                second = pool.submit(second_call)
                assert second_started.wait(5)
                assert not second_entered.wait(0.1)
            finally:
                release_first.set()
            assert first.result(timeout=5).score == second.result(timeout=5).score == 2
    assert len(calls) == 2


def test_interrupted_request_halts_client():
    calls = []

    def timeout(request):
        calls.append(request)
        raise httpx.ReadTimeout("response not received", request=request)

    with httpx.Client(transport=httpx.MockTransport(timeout)) as http:
        model = OpenAICompatibleClient("https://llm.test/v1", "default", http_client=http)
        for _ in range(2):
            with pytest.raises(LLMRequestUncertain):
                model.evaluate("sys", "usr")
    assert len(calls) == 1


def test_gateway_timeout_halts_client(respx_mock):
    route = respx_mock.post("https://llm.test/v1/chat/completions").respond(504)
    model = OpenAICompatibleClient("https://llm.test/v1", "default")
    try:
        for _ in range(2):
            with pytest.raises(LLMRequestUncertain):
                model.evaluate("sys", "usr")
        assert route.call_count == 1
    finally:
        model.close()
