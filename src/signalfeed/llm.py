"""OpenAI-compatible model client and structured-output handling."""

from __future__ import annotations

import json
import logging
import re
import threading
from enum import Enum
from time import monotonic
from typing import Protocol

import httpx
from pydantic import BaseModel, Field, ValidationError

log = logging.getLogger("signalfeed")
_CONTEXT_REFRESH_SECONDS = 300
_CONTEXT_RESERVE = 16
_MIN_REPLY_TOKENS = 256

class LLMEvaluation(BaseModel):
    keep: bool
    score: int = Field(ge=1, le=10)
    urgent: bool = False
    title_de: str = ""
    summary_markdown: str = ""
    why_it_matters: str = ""


class LLMError(Exception):
    """Raised when the model is unreachable or produced unusable output."""


class OutputProblem(Enum):
    API_JSON = "API-Antwort ist kein lesbares JSON"
    API_SHAPE = "Unerwartete Struktur der API-Antwort"
    NO_TEXT = "Modellantwort enthält keinen Text"
    NO_OBJECT = "Modellantwort enthält kein vollständiges JSON-Objekt"
    INVALID_JSON = "Modellantwort enthält ungültiges oder nicht lesbares JSON"
    SCHEMA = "Modellantwort entspricht nicht dem Bewertungsschema"
    TOKEN_LIMIT = "Modellantwort wegen Tokenlimit abgeschnitten"
    CONTEXT_LIMIT = (
        "Kontextfenster lässt zu wenig Platz für die Bewertung. "
        "Kürze den Prompt, deaktiviere den Volltextabruf oder vergrößere das Kontextfenster am Modellserver"
    )
    REFUSAL = "Modell hat die Antwort verweigert"
    CONTENT_FILTER = "Modellantwort wurde vom Inhaltsfilter gestoppt"


class LLMOutputError(LLMError):
    """Unusable response with a fixed reason and optional safe log details."""

    def __init__(self, problem: OutputProblem, details: tuple[str, ...] = ()):
        super().__init__(problem.value)
        self.problem = problem
        self.details = details


class LLMRequestUncertain(LLMError):
    """The request may still be running remotely."""


class LLMBackendError(LLMError):
    """The request ended or did not start, but the backend is unavailable."""

    def __init__(self, reason: str, *, retryable: bool = True):
        super().__init__(reason)
        self.reason = reason
        self.retryable = retryable


def _first_balanced_object(text: str) -> str | None:
    """Return the first balanced top-level ``{...}`` object in ``text``."""
    start = text.find("{")
    if start < 0:
        return None
    depth = 0
    in_string = False
    escaped = False
    for i in range(start, len(text)):
        ch = text[i]
        if in_string:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_string = False
            continue
        if ch == '"':
            in_string = True
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return text[start : i + 1]
    return None


def parse_evaluation(raw: object) -> LLMEvaluation:
    """Parse a model reply into a validated evaluation.

    Tolerates markdown code fences and surrounding prose by locating the
    first balanced JSON object in the reply.
    """
    if not isinstance(raw, str):
        raise LLMOutputError(OutputProblem.NO_TEXT)
    text = raw.strip()
    if not text:
        raise LLMOutputError(OutputProblem.NO_TEXT)
    fenced = re.search(r"```(?:json)?\s*(.+?)\s*```", text, re.DOTALL)
    if fenced:
        text = fenced.group(1).strip()
    candidate = _first_balanced_object(text)
    if candidate is None:
        raise LLMOutputError(OutputProblem.NO_OBJECT)
    try:
        payload = json.loads(candidate)
    except (ValueError, RecursionError):
        raise LLMOutputError(OutputProblem.INVALID_JSON) from None
    try:
        return LLMEvaluation.model_validate(payload, strict=True)
    except ValidationError as exc:
        issues = tuple(
            f"{error['loc'][0]}:{error['type']}"
            for error in exc.errors(include_input=False, include_context=False, include_url=False)
            if error["loc"] and error["loc"][0] in LLMEvaluation.model_fields
        )
        raise LLMOutputError(OutputProblem.SCHEMA, issues) from None


def _token_limit_details(max_tokens: int, usage: object) -> tuple[str, ...]:
    details = [f"max_tokens={max_tokens}"]
    if isinstance(usage, dict):
        counts = {name: usage.get(name) for name in ("prompt_tokens", "completion_tokens")}
        completion_details = usage.get("completion_tokens_details")
        if isinstance(completion_details, dict):
            counts["reasoning_tokens"] = completion_details.get("reasoning_tokens")
        details.extend(f"{name}={count}" for name, count in counts.items()
                       if type(count) is int and 0 <= count < 2**31)
    return tuple(details)


class LLMClient(Protocol):
    def evaluate(self, system_prompt: str, user_prompt: str) -> LLMEvaluation: ...


class OpenAICompatibleClient:
    def __init__(
        self,
        base_url: str,
        model: str,
        api_key: str = "",
        http_client: httpx.Client | None = None,
        timeout: float = 600.0,
        json_schema: bool = False,
        max_tokens: int = 4096,
        detect_context: bool = False,
        disable_reasoning: bool = False,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.api_key = api_key
        self.timeout = timeout
        self.max_tokens = max_tokens
        self.disable_reasoning = disable_reasoning
        self._context_root = self.base_url.removesuffix("/v1") if detect_context else None
        self._context_size: int | None = None
        self._context_refresh_at = 0.0
        self._legacy_token_count = False
        self.response_format = {"type": "json_object"}
        if json_schema:
            # Request all fields for compatibility with strict OpenAI schema mode.
            schema = LLMEvaluation.model_json_schema()
            schema["additionalProperties"] = False
            schema["required"] = list(schema["properties"])
            for field in schema["properties"].values():
                field.pop("default", None)
            self.response_format = {
                "type": "json_schema",
                "json_schema": {"name": "article_evaluation", "strict": True, "schema": schema},
            }
        self._owns_client = http_client is None
        self._client = http_client or httpx.Client(timeout=timeout, trust_env=False)
        self._request_lock = threading.Lock()
        self._halted = False

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def evaluate(self, system_prompt: str, user_prompt: str) -> LLMEvaluation:
        with self._request_lock:
            if self._halted:
                raise LLMRequestUncertain("model client halted after an interrupted request")
            try:
                return self._evaluate(system_prompt, user_prompt)
            except LLMRequestUncertain:
                self._halted = True
                raise

    def _context_json(self, method: str, url: str, headers: dict, **kwargs) -> dict:
        response = self._client.request(
            method, url, headers=headers, timeout=min(5.0, self.timeout),
            follow_redirects=False, **kwargs,
        )
        response.raise_for_status()
        payload = response.json()
        return payload if isinstance(payload, dict) else {}

    def _count_prompt_tokens(self, body: dict, headers: dict, context_root: str) -> int | None:
        if not self._legacy_token_count:
            try:
                data = self._context_json(
                    "POST", f"{self.base_url}/chat/completions/input_tokens", headers, json=body,
                )
                count = data.get("input_tokens")
                return count if type(count) is int and count > 0 else None
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code not in {404, 405, 501}:
                    raise
                self._legacy_token_count = True
        template = self._context_json(
            "POST", f"{context_root}/apply-template", headers, json=body,
        ).get("prompt")
        if not isinstance(template, str) or not template:
            return None
        tokens = self._context_json("POST", f"{context_root}/tokenize", headers, json={
            "model": self.model, "content": template, "add_special": True,
        }).get("tokens")
        return len(tokens) if isinstance(tokens, list) and tokens else None

    def _reply_budget(self, body: dict, headers: dict) -> int:
        context_root = self._context_root
        if context_root is None:
            return self.max_tokens
        now = monotonic()
        if now >= self._context_refresh_at:
            self._context_refresh_at = now + _CONTEXT_REFRESH_SECONDS
            self._legacy_token_count = False
            context_size = None
            try:
                props = self._context_json(
                    "GET", f"{context_root}/props", headers, params={"model": self.model},
                )
                defaults = props.get("default_generation_settings")
                if isinstance(defaults, dict):
                    size = defaults.get("n_ctx")
                    if type(size) is int and 0 < size < 2**31:
                        context_size = size
            except (httpx.HTTPError, ValueError, RecursionError):
                log.debug("model context metadata unavailable; using configured max_tokens")
            if context_size is not None and context_size != self._context_size:
                log.info("model server reports a context window of %d tokens", context_size)
            self._context_size = context_size
        if self._context_size is None:
            return self.max_tokens

        try:
            prompt_tokens = self._count_prompt_tokens(body, headers, context_root)
        except (httpx.HTTPError, ValueError, RecursionError):
            prompt_tokens = None
        if prompt_tokens is None:
            log.debug("model prompt token count unavailable; using configured max_tokens")
            return self.max_tokens

        available = self._context_size - prompt_tokens - _CONTEXT_RESERVE
        if available < min(self.max_tokens, _MIN_REPLY_TOKENS):
            raise LLMOutputError(OutputProblem.CONTEXT_LIMIT, (
                f"context_window={self._context_size}", f"prompt_tokens={prompt_tokens}",
                f"available_reply_tokens={max(0, available)}",
            ))
        return min(self.max_tokens, available)

    def _evaluate(self, system_prompt: str, user_prompt: str) -> LLMEvaluation:
        headers = {}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        body = {
            "model": self.model,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            "temperature": 0.2,
            "response_format": self.response_format,
        }
        if self.disable_reasoning:
            body["reasoning_effort"] = "none"
        max_tokens = self._reply_budget(body, headers)
        try:
            resp = self._client.post(
                f"{self.base_url}/chat/completions",
                headers=headers,
                timeout=httpx.Timeout(self.timeout, connect=10.0),
                follow_redirects=False,
                json={**body, "max_tokens": max_tokens},
            )
            resp.raise_for_status()
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code in {408, 502, 504}:
                raise LLMRequestUncertain(
                    f"model request returned HTTP {exc.response.status_code}; "
                    "verify the model backend is idle before resuming"
                ) from exc
            status = exc.response.status_code
            raise LLMBackendError(
                f"HTTP {status}", retryable=status == 429 or 500 <= status < 600,
            ) from exc
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as exc:
            raise LLMBackendError(type(exc).__name__) from exc
        except httpx.RequestError as exc:
            raise LLMRequestUncertain(
                f"model request interrupted ({type(exc).__name__}); "
                "verify the model backend is idle before resuming"
            ) from exc
        try:
            payload = resp.json()
        except (ValueError, RecursionError):
            raise LLMOutputError(OutputProblem.API_JSON) from None
        try:
            choice = payload["choices"][0]
            message = choice["message"]
        except (KeyError, IndexError, TypeError):
            raise LLMOutputError(OutputProblem.API_SHAPE) from None
        if not isinstance(message, dict):
            raise LLMOutputError(OutputProblem.API_SHAPE)
        try:
            return parse_evaluation(message.get("content"))
        except LLMOutputError:
            finish = choice.get("finish_reason")
            refusal = message.get("refusal")
            if finish == "length":
                details = _token_limit_details(max_tokens, payload.get("usage"))
                raise LLMOutputError(OutputProblem.TOKEN_LIMIT, details) from None
            if finish == "content_filter":
                raise LLMOutputError(OutputProblem.CONTENT_FILTER) from None
            if isinstance(refusal, str) and refusal.strip():
                raise LLMOutputError(OutputProblem.REFUSAL) from None
            raise
