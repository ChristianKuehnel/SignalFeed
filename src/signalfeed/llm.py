"""OpenAI-compatible model client and structured-output handling."""

from __future__ import annotations

import json
import re
import threading
from typing import Protocol

import httpx
from pydantic import BaseModel, Field, ValidationError

class LLMEvaluation(BaseModel):
    keep: bool
    score: int = Field(ge=1, le=10)
    urgent: bool = False
    title_de: str = ""
    summary_markdown: str = ""
    why_it_matters: str = ""


class LLMError(Exception):
    """Raised when the model is unreachable or produced unusable output."""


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


def parse_evaluation(raw: str) -> LLMEvaluation:
    """Parse a model reply into a validated evaluation.

    Tolerates markdown code fences and surrounding prose by locating the
    first balanced JSON object in the reply.
    """
    if not isinstance(raw, str):
        raise LLMError("model reply has no text content")
    text = raw.strip()
    fenced = re.search(r"```(?:json)?\s*(.+?)\s*```", text, re.DOTALL)
    if fenced:
        text = fenced.group(1).strip()
    candidate = _first_balanced_object(text)
    if candidate is None:
        raise LLMError("model reply contains no JSON object")
    try:
        payload = json.loads(candidate)
    except json.JSONDecodeError:
        raise LLMError("model reply is not valid JSON") from None
    try:
        return LLMEvaluation.model_validate(payload, strict=True)
    except ValidationError:
        raise LLMError("model reply failed schema validation") from None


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
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.api_key = api_key
        self.timeout = timeout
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

    def _evaluate(self, system_prompt: str, user_prompt: str) -> LLMEvaluation:
        headers = {}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        try:
            resp = self._client.post(
                f"{self.base_url}/chat/completions",
                headers=headers,
                timeout=httpx.Timeout(self.timeout, connect=10.0),
                follow_redirects=False,
                json={
                    "model": self.model,
                    "messages": [
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": user_prompt},
                    ],
                    "temperature": 0.2,
                    "max_tokens": 4096,
                    "response_format": self.response_format,
                },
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
            raw = payload["choices"][0]["message"]["content"]
        except (ValueError, KeyError, IndexError, TypeError):
            raise LLMError("unexpected model response shape") from None
        return parse_evaluation(raw)
