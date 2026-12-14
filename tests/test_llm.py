from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from unittest.mock import patch

import httpx
import pytest

from signalfeed.llm import (
    LLMError, LLMOutputError, LLMRequestUncertain, OpenAICompatibleClient, OutputProblem,
    parse_evaluation,
)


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
    with pytest.raises(LLMOutputError) as error:
        parse_evaluation(f'{{"keep": false, "score": {score}}}')
    assert error.value.problem is OutputProblem.SCHEMA
    assert error.value.details[0].startswith("score:")


def test_excessively_nested_json_is_an_invalid_reply():
    with patch("signalfeed.llm.json.loads", side_effect=RecursionError):
        with pytest.raises(LLMOutputError) as error:
            parse_evaluation('{"extra":[0]}')
    assert error.value.problem is OutputProblem.INVALID_JSON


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
    route = respx_mock.post("http://llm.test/v1/chat/completions").respond(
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
    assert "reasoning_effort" not in json.loads(route.calls.last.request.content)


def test_context_budget_uses_each_prompt_and_caches_server_limit(respx_mock):
    base = "https://llm.test/proxy"
    props = respx_mock.get(f"{base}/props?model=model").respond(
        200, json={"default_generation_settings": {"n_ctx": 8192}},
    )
    counter = respx_mock.post(f"{base}/v1/chat/completions/input_tokens")
    counter.side_effect = [
        httpx.Response(200, json={"input_tokens": size}) for size in (7000, 100, 8000)
    ]
    completions = respx_mock.post(f"{base}/v1/chat/completions").respond(
        200, json={"choices": [{"message": {"content": '{"keep":false,"score":1}'}}]},
    )
    with httpx.Client() as http:
        client = OpenAICompatibleClient(f"{base}/v1", "model", api_key="key",
                                        http_client=http, detect_context=True)
        client.evaluate("system", "long article")
        client.evaluate("system", "short article")
        with pytest.raises(LLMOutputError) as error:
            client.evaluate("system", "very long article")
    assert error.value.problem is OutputProblem.CONTEXT_LIMIT
    assert props.call_count == 1
    assert props.calls.last.request.headers["Authorization"] == "Bearer key"
    assert [json.loads(call.request.content)["max_tokens"] for call in completions.calls] == [
        1176, 4096,
    ]
    assert json.loads(counter.calls[0].request.content)["messages"] == [
        {"role": "system", "content": "system"}, {"role": "user", "content": "long article"},
    ]


@pytest.mark.parametrize(("props_status", "expected_limit"), [(404, 4096), (200, 3072)])
def test_context_budget_falls_back_on_older_or_unsupported_backends(
    respx_mock, props_status, expected_limit,
):
    base = "https://llm.test"
    respx_mock.get(f"{base}/props?model=model").respond(
        props_status, json={"default_generation_settings": {"n_ctx": 4096}},
    )
    if props_status == 200:
        respx_mock.post(f"{base}/v1/chat/completions/input_tokens").respond(404)
        respx_mock.post(f"{base}/apply-template").respond(200, json={"prompt": "formatted prompt"})
        respx_mock.post(f"{base}/tokenize").respond(200, json={"tokens": [1] * 1008})
    completions = respx_mock.post(f"{base}/v1/chat/completions").respond(
        200, json={"choices": [{"message": {"content": '{"keep":false,"score":1}'}}]},
    )
    with httpx.Client() as http:
        client = OpenAICompatibleClient(f"{base}/v1", "model", http_client=http, detect_context=True)
        client.evaluate("system", "article")
    assert json.loads(completions.calls.last.request.content)["max_tokens"] == expected_limit


def test_client_handles_error_status(respx_mock):
    respx_mock.post("http://llm.test/v1/chat/completions").respond(500)
    client = OpenAICompatibleClient("http://llm.test/v1", "model")
    with pytest.raises(LLMError):
        client.evaluate("sys", "usr")


@pytest.mark.parametrize(("body", "problem"), [
    (b"<html>Error</html>", OutputProblem.API_JSON),
    (b'{"unexpected": 1}', OutputProblem.API_SHAPE),
    (b'{"choices":[{"message":{"content":null}}]}', OutputProblem.NO_TEXT),
    (b'{"choices":[{"message":{"content":"{"},"finish_reason":"length"}]}',
     OutputProblem.TOKEN_LIMIT),
    (b'{"choices":[{"message":{"refusal":"private reply"}}]}', OutputProblem.REFUSAL),
    (b'{"choices":[{"message":{},"finish_reason":"content_filter"}]}',
     OutputProblem.CONTENT_FILTER),
])
def test_client_classifies_bad_responses(respx_mock, body, problem):
    respx_mock.post("http://llm.test/v1/chat/completions").respond(200, content=body)
    with httpx.Client() as http:
        client = OpenAICompatibleClient("http://llm.test/v1", "model", http_client=http)
        with pytest.raises(LLMOutputError) as error:
            client.evaluate("sys", "usr")
    assert error.value.problem is problem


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
