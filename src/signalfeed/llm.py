"""OpenAI-compatible model client and structured-output handling."""

from __future__ import annotations

import json
import re
import threading
from enum import Enum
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


class OutputProblem(Enum):
    API_JSON = "API-Antwort ist kein lesbares JSON"
    API_SHAPE = "Unerwartete Struktur der API-Antwort"
    NO_TEXT = "Modellantwort enthält keinen Text"
    NO_OBJECT = "Modellantwort enthält kein vollständiges JSON-Objekt"
    INVALID_JSON = "Modellantwort enthält ungültiges oder nicht lesbares JSON"
    SCHEMA = "Modellantwort entspricht nicht dem Bewertungsschema"
    TOKEN_LIMIT = "Modellantwort wegen Tokenlimit abgeschnitten"
    REFUSAL = "Modell hat die Antwort verweigert"
    CONTENT_FILTER = "Modellantwort wurde vom Inhaltsfilter gestoppt"


class LLMOutputError(LLMError):
    """Unusable response with a fixed reason and optional schema diagnostics."""

    def __init__(self, problem: OutputProblem, schema_issues: tuple[str, ...] = ()):
        super().__init__(problem.value)
        self.problem = problem
        self.schema_issues = schema_issues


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
                raise LLMOutputError(OutputProblem.TOKEN_LIMIT) from None
            if finish == "content_filter":
                raise LLMOutputError(OutputProblem.CONTENT_FILTER) from None
            if isinstance(refusal, str) and refusal.strip():
                raise LLMOutputError(OutputProblem.REFUSAL) from None
            raise
