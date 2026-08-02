"""A deterministic, controllable set of mock LLM provider APIs.

The mock intentionally implements the small, high-value parts of the OpenAI,
Anthropic, and Ollama chat APIs that an API gateway needs to exercise:

* normal and streaming chat completions;
* provider-shaped errors (including 429s and timeouts);
* latency and partial-stream failure injection; and
* a local-only control plane that makes integration tests deterministic.

It is not intended to be a model implementation or a complete provider API.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import time
from collections import deque
from collections.abc import AsyncIterator
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any, Literal
from uuid import uuid4

from fastapi import Body, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, ValidationError

ProviderName = Literal["openai", "anthropic", "ollama"]
FailureMode = Literal["none", "http_error", "rate_limit", "timeout", "disconnect"]

PROVIDERS: tuple[ProviderName, ...] = ("openai", "anthropic", "ollama")
DEFAULT_MODELS: dict[ProviderName, str] = {
    "openai": "gpt-4o-mini",
    "anthropic": "claude-3-5-haiku-latest",
    "ollama": "llama3.2",
}


class ProviderBehavior(BaseModel):
    """The behavior applied to one upstream protocol.

    ``failure_count`` has deliberately useful semantics for test suites:

    * ``null`` (the default) means a configured fault is persistent;
    * a positive integer fails exactly that many following requests; and
    * ``0`` leaves the provider healthy even when a failure mode is configured.
    """

    model_config = ConfigDict(extra="forbid")

    available: bool = True
    latency_ms: int = Field(default=0, ge=0, le=120_000)
    stream_chunk_delay_ms: int = Field(default=0, ge=0, le=60_000)
    stream_chunk_size: int = Field(default=16, ge=1, le=8_192)
    failure_mode: FailureMode = "none"
    failure_status: int | None = Field(default=None, ge=100, le=599)
    failure_count: int | None = Field(default=None, ge=0)
    timeout_ms: int = Field(default=10_000, ge=0, le=120_000)
    response_text: str | None = Field(default=None, max_length=20_000)


class BehaviorPatch(BaseModel):
    """All fields are optional so this model can be used as a PATCH payload."""

    model_config = ConfigDict(extra="forbid")

    available: bool | None = None
    latency_ms: int | None = Field(default=None, ge=0, le=120_000)
    stream_chunk_delay_ms: int | None = Field(default=None, ge=0, le=60_000)
    stream_chunk_size: int | None = Field(default=None, ge=1, le=8_192)
    failure_mode: FailureMode | None = None
    failure_status: int | None = Field(default=None, ge=100, le=599)
    failure_count: int | None = Field(default=None, ge=0)
    timeout_ms: int | None = Field(default=None, ge=0, le=120_000)
    response_text: str | None = Field(default=None, max_length=20_000)


@dataclass(slots=True)
class ProviderTelemetry:
    requests: int = 0
    successes: int = 0
    errors: int = 0
    aborted: int = 0
    latency_total_ms: float = 0.0
    last_request_at: str | None = None
    last_status_code: int | None = None

    def snapshot(self) -> dict[str, Any]:
        completed = self.successes + self.errors + self.aborted
        return {
            "requests": self.requests,
            "successes": self.successes,
            "errors": self.errors,
            "aborted": self.aborted,
            "average_latency_ms": round(self.latency_total_ms / completed, 2) if completed else 0.0,
            "last_request_at": self.last_request_at,
            "last_status_code": self.last_status_code,
        }


@dataclass(frozen=True, slots=True)
class RequestPlan:
    request_id: str
    provider: ProviderName
    endpoint: str
    model: str
    stream: bool
    behavior: ProviderBehavior
    fault: FailureMode
    started_at: str
    started_monotonic: float


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return max(0, int(raw))
    except ValueError:
        return default


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() not in {"0", "false", "no", "off"}


def default_behavior(provider: ProviderName) -> ProviderBehavior:
    """Read only safe startup defaults from the environment."""

    prefix = f"MOCK_{provider.upper()}_"
    return ProviderBehavior(
        available=_env_bool(f"{prefix}AVAILABLE", True),
        latency_ms=_env_int(f"{prefix}LATENCY_MS", _env_int("MOCK_DEFAULT_LATENCY_MS", 0)),
        stream_chunk_delay_ms=_env_int(
            f"{prefix}STREAM_CHUNK_DELAY_MS",
            _env_int("MOCK_DEFAULT_STREAM_CHUNK_DELAY_MS", 0),
        ),
        stream_chunk_size=_env_int(f"{prefix}STREAM_CHUNK_SIZE", 16),
        response_text=os.getenv(f"{prefix}RESPONSE_TEXT"),
    )


class MockState:
    """A small lock-protected in-memory control plane.

    This deliberately lives in one process: it is a disposable test dependency,
    and process-local state keeps failure injection deterministic.
    """

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._behaviors: dict[ProviderName, ProviderBehavior] = {
            provider: default_behavior(provider) for provider in PROVIDERS
        }
        self._telemetry: dict[ProviderName, ProviderTelemetry] = {
            provider: ProviderTelemetry() for provider in PROVIDERS
        }
        self._records: deque[dict[str, Any]] = deque(maxlen=_env_int("MOCK_REQUEST_LOG_LIMIT", 500))

    async def begin(
        self,
        provider: ProviderName,
        endpoint: str,
        model: str,
        stream: bool,
    ) -> RequestPlan:
        async with self._lock:
            behavior = self._behaviors[provider].model_copy(deep=True)
            telemetry = self._telemetry[provider]
            telemetry.requests += 1
            telemetry.last_request_at = _utc_now()

            if not behavior.available:
                fault: FailureMode = "http_error"
            elif behavior.failure_mode == "none":
                fault = "none"
            elif behavior.failure_count is None:
                fault = behavior.failure_mode
            elif behavior.failure_count > 0:
                # Consume the fault atomically so concurrent test requests get
                # exactly the configured number of failures.
                self._behaviors[provider].failure_count -= 1
                fault = behavior.failure_mode
            else:
                fault = "none"

            return RequestPlan(
                request_id=f"mock_{uuid4().hex}",
                provider=provider,
                endpoint=endpoint,
                model=model,
                stream=stream,
                behavior=behavior,
                fault=fault,
                started_at=_utc_now(),
                started_monotonic=time.perf_counter(),
            )

    async def finish(
        self,
        plan: RequestPlan,
        *,
        outcome: Literal["success", "error", "aborted"],
        status_code: int,
    ) -> None:
        elapsed_ms = (time.perf_counter() - plan.started_monotonic) * 1_000
        completed_at = _utc_now()
        async with self._lock:
            telemetry = self._telemetry[plan.provider]
            telemetry.last_status_code = status_code
            telemetry.latency_total_ms += elapsed_ms
            if outcome == "success":
                telemetry.successes += 1
            elif outcome == "error":
                telemetry.errors += 1
            else:
                telemetry.aborted += 1

            self._records.append(
                {
                    "request_id": plan.request_id,
                    "provider": plan.provider,
                    "endpoint": plan.endpoint,
                    "model": plan.model,
                    "stream": plan.stream,
                    "fault": plan.fault,
                    "outcome": outcome,
                    "status_code": status_code,
                    "started_at": plan.started_at,
                    "completed_at": completed_at,
                    "latency_ms": round(elapsed_ms, 2),
                }
            )

    async def configure(
        self, providers: tuple[ProviderName, ...], patch: BehaviorPatch
    ) -> dict[str, Any]:
        updates = patch.model_dump(exclude_unset=True)
        async with self._lock:
            for provider in providers:
                current = self._behaviors[provider]
                self._behaviors[provider] = current.model_copy(update=updates)
            return self._snapshot_unlocked(providers)

    async def reset(
        self,
        providers: tuple[ProviderName, ...],
        *,
        reset_behavior: bool,
        reset_stats: bool,
    ) -> dict[str, Any]:
        async with self._lock:
            if reset_behavior:
                for provider in providers:
                    self._behaviors[provider] = default_behavior(provider)
            if reset_stats:
                for provider in providers:
                    self._telemetry[provider] = ProviderTelemetry()
                selected = set(providers)
                self._records = deque(
                    (record for record in self._records if record["provider"] not in selected),
                    maxlen=self._records.maxlen,
                )
            return self._snapshot_unlocked(providers)

    async def snapshot(self, providers: tuple[ProviderName, ...] = PROVIDERS) -> dict[str, Any]:
        async with self._lock:
            return self._snapshot_unlocked(providers)

    def _snapshot_unlocked(self, providers: tuple[ProviderName, ...]) -> dict[str, Any]:
        return {
            "providers": {
                provider: {
                    "behavior": self._behaviors[provider].model_dump(mode="json"),
                    "telemetry": self._telemetry[provider].snapshot(),
                }
                for provider in providers
            },
            "request_log_capacity": self._records.maxlen,
        }

    async def records(self, provider: ProviderName | None, limit: int) -> list[dict[str, Any]]:
        async with self._lock:
            entries = list(reversed(self._records))
            if provider is not None:
                entries = [entry for entry in entries if entry["provider"] == provider]
            return entries[:limit]


state = MockState()

app = FastAPI(
    title="LLM Gateway Mock Providers",
    version="1.0.0",
    description=(
        "Controllable OpenAI-, Anthropic-, and Ollama-compatible upstreams for "
        "the LLM Gateway integration and demo environment."
    ),
)


def _utc_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def _provider_or_404(provider: str) -> ProviderName:
    if provider not in PROVIDERS:
        raise HTTPException(
            status_code=404,
            detail={"message": f"Unknown mock provider '{provider}'", "providers": PROVIDERS},
        )
    return provider  # type: ignore[return-value]


def _providers_from_control(value: Any) -> tuple[ProviderName, ...]:
    if value in (None, "all", "*"):
        return PROVIDERS
    if isinstance(value, str):
        return (_provider_or_404(value),)
    if isinstance(value, list):
        if not value:
            raise HTTPException(status_code=422, detail="provider list may not be empty")
        return tuple(_provider_or_404(str(item)) for item in value)
    raise HTTPException(status_code=422, detail="provider must be a provider name, list, or 'all'")


def _parse_patch(payload: Any) -> BehaviorPatch:
    if not isinstance(payload, dict):
        raise HTTPException(status_code=422, detail="behavior must be a JSON object")
    try:
        return BehaviorPatch.model_validate(payload)
    except ValidationError as exc:
        raise HTTPException(status_code=422, detail=exc.errors()) from exc


def _request_headers(plan: RequestPlan) -> dict[str, str]:
    return {
        "x-mock-provider": plan.provider,
        "x-mock-request-id": plan.request_id,
    }


def _parse_int_header(request: Request, name: str, *, minimum: int = 0) -> int | None:
    raw = request.headers.get(name)
    if raw is None:
        return None
    try:
        value = int(raw)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"{name} must be an integer") from exc
    if value < minimum:
        raise HTTPException(status_code=400, detail=f"{name} must be at least {minimum}")
    return value


def _apply_request_overrides(plan: RequestPlan, request: Request) -> RequestPlan:
    """Apply non-persistent fault controls from X-Mock-* request headers."""

    behavior = plan.behavior.model_copy(deep=True)
    updates: dict[str, Any] = {}

    header_to_field = {
        "x-mock-latency-ms": "latency_ms",
        "x-mock-stream-chunk-delay-ms": "stream_chunk_delay_ms",
        "x-mock-stream-chunk-size": "stream_chunk_size",
        "x-mock-timeout-ms": "timeout_ms",
        "x-mock-failure-status": "failure_status",
    }
    for header, field in header_to_field.items():
        value = _parse_int_header(request, header)
        if value is not None:
            updates[field] = value

    response_text = request.headers.get("x-mock-response-text")
    if response_text is not None:
        updates["response_text"] = response_text

    if updates:
        try:
            behavior = ProviderBehavior.model_validate({**behavior.model_dump(), **updates})
        except ValidationError as exc:
            raise HTTPException(status_code=400, detail=exc.errors()) from exc

    raw_fault = request.headers.get("x-mock-failure-mode")
    if raw_fault is None:
        return replace(plan, behavior=behavior)
    try:
        fault = FailureMode(raw_fault.strip().lower())
    except ValueError as exc:
        allowed = ", ".join(FailureMode.__args__)  # type: ignore[attr-defined]
        raise HTTPException(
            status_code=400,
            detail=f"x-mock-failure-mode must be one of: {allowed}",
        ) from exc
    return replace(plan, behavior=behavior, fault=fault)


def _flatten_content(value: Any) -> str:
    """Extract text from common OpenAI/Anthropic/Ollama content shapes."""

    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, (int, float, bool)):
        return str(value)
    if isinstance(value, list):
        return "".join(_flatten_content(item) for item in value)
    if isinstance(value, dict):
        for key in ("text", "content", "input_text", "value"):
            if key in value:
                return _flatten_content(value[key])
    return ""


def _message_text(payload: dict[str, Any]) -> tuple[str, str]:
    messages = payload.get("messages")
    if not isinstance(messages, list):
        messages = []

    all_parts: list[str] = []
    last_user = ""
    for message in messages:
        if not isinstance(message, dict):
            continue
        content = _flatten_content(message.get("content"))
        if content:
            all_parts.append(content)
        if message.get("role") == "user" and content:
            last_user = content

    if not all_parts and payload.get("prompt") is not None:
        prompt = _flatten_content(payload.get("prompt"))
        all_parts.append(prompt)
        last_user = prompt
    return "\n".join(all_parts), last_user


def _response_text(plan: RequestPlan, prompt: str) -> str:
    if plan.behavior.response_text is not None:
        return plan.behavior.response_text
    compact_prompt = re.sub(r"\s+", " ", prompt).strip()
    if compact_prompt:
        return f"Mock {plan.provider} response for {plan.model}: {compact_prompt[:500]}"
    return f"Mock {plan.provider} response for {plan.model}."


def _estimate_tokens(text: str) -> int:
    if not text:
        return 0
    return len(re.findall(r"\w+|[^\w\s]", text))


def _split_chunks(text: str, size: int) -> list[str]:
    if not text:
        return [""]
    return [text[index : index + size] for index in range(0, len(text), size)]


def _fault_status(plan: RequestPlan) -> int:
    if plan.fault == "rate_limit":
        return plan.behavior.failure_status or 429
    if plan.fault == "timeout":
        return plan.behavior.failure_status or 504
    return plan.behavior.failure_status or 503


def _error_response(plan: RequestPlan, message: str) -> JSONResponse:
    status = _fault_status(plan)
    headers = _request_headers(plan)
    if plan.fault == "rate_limit":
        headers["retry-after"] = "1"

    if plan.provider == "openai":
        error_type = "rate_limit_error" if status == 429 else "server_error"
        payload: dict[str, Any] = {
            "error": {
                "message": message,
                "type": error_type,
                "code": "mock_fault",
            }
        }
    elif plan.provider == "anthropic":
        error_type = "rate_limit_error" if status == 429 else "api_error"
        payload = {"type": "error", "error": {"type": error_type, "message": message}}
    else:
        payload = {"error": message}
    return JSONResponse(status_code=status, content=payload, headers=headers)


def _openai_response(
    plan: RequestPlan, text: str, input_tokens: int, output_tokens: int
) -> dict[str, Any]:
    return {
        "id": f"chatcmpl_{plan.request_id}",
        "object": "chat.completion",
        "created": int(time.time()),
        "model": plan.model,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": text},
                "logprobs": None,
                "finish_reason": "stop",
            }
        ],
        "usage": {
            "prompt_tokens": input_tokens,
            "completion_tokens": output_tokens,
            "total_tokens": input_tokens + output_tokens,
        },
    }


def _anthropic_response(
    plan: RequestPlan, text: str, input_tokens: int, output_tokens: int
) -> dict[str, Any]:
    return {
        "id": f"msg_{plan.request_id}",
        "type": "message",
        "role": "assistant",
        "model": plan.model,
        "content": [{"type": "text", "text": text}],
        "stop_reason": "end_turn",
        "stop_sequence": None,
        "usage": {"input_tokens": input_tokens, "output_tokens": output_tokens},
    }


def _ollama_response(
    plan: RequestPlan, text: str, input_tokens: int, output_tokens: int
) -> dict[str, Any]:
    return {
        "model": plan.model,
        "created_at": _utc_now(),
        "message": {"role": "assistant", "content": text},
        "done": True,
        "done_reason": "stop",
        "prompt_eval_count": input_tokens,
        "eval_count": output_tokens,
    }


def _sse(data: Any, event: str | None = None) -> str:
    prefix = f"event: {event}\n" if event else ""
    return f"{prefix}data: {json.dumps(data, separators=(',', ':'))}\n\n"


async def _openai_stream(
    plan: RequestPlan,
    text: str,
    input_tokens: int,
    output_tokens: int,
    include_usage: bool,
) -> AsyncIterator[str]:
    common = {
        "id": f"chatcmpl_{plan.request_id}",
        "object": "chat.completion.chunk",
        "created": int(time.time()),
        "model": plan.model,
    }
    yield _sse(
        {
            **common,
            "choices": [
                {
                    "index": 0,
                    "delta": {"role": "assistant"},
                    "logprobs": None,
                    "finish_reason": None,
                }
            ],
        }
    )
    for chunk in _split_chunks(text, plan.behavior.stream_chunk_size):
        if plan.behavior.stream_chunk_delay_ms:
            await asyncio.sleep(plan.behavior.stream_chunk_delay_ms / 1_000)
        yield _sse(
            {
                **common,
                "choices": [
                    {
                        "index": 0,
                        "delta": {"content": chunk},
                        "logprobs": None,
                        "finish_reason": None,
                    }
                ],
            }
        )
    yield _sse(
        {
            **common,
            "choices": [{"index": 0, "delta": {}, "logprobs": None, "finish_reason": "stop"}],
        }
    )
    if include_usage:
        yield _sse(
            {
                **common,
                "choices": [],
                "usage": {
                    "prompt_tokens": input_tokens,
                    "completion_tokens": output_tokens,
                    "total_tokens": input_tokens + output_tokens,
                },
            }
        )
    yield "data: [DONE]\n\n"


async def _anthropic_stream(
    plan: RequestPlan, text: str, input_tokens: int, output_tokens: int
) -> AsyncIterator[str]:
    message = {
        "id": f"msg_{plan.request_id}",
        "type": "message",
        "role": "assistant",
        "model": plan.model,
        "content": [],
        "stop_reason": None,
        "stop_sequence": None,
        "usage": {"input_tokens": input_tokens, "output_tokens": 0},
    }
    yield _sse({"type": "message_start", "message": message}, "message_start")
    yield _sse(
        {
            "type": "content_block_start",
            "index": 0,
            "content_block": {"type": "text", "text": ""},
        },
        "content_block_start",
    )
    for chunk in _split_chunks(text, plan.behavior.stream_chunk_size):
        if plan.behavior.stream_chunk_delay_ms:
            await asyncio.sleep(plan.behavior.stream_chunk_delay_ms / 1_000)
        yield _sse(
            {
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": chunk},
            },
            "content_block_delta",
        )
    yield _sse({"type": "content_block_stop", "index": 0}, "content_block_stop")
    yield _sse(
        {
            "type": "message_delta",
            "delta": {"stop_reason": "end_turn", "stop_sequence": None},
            "usage": {"output_tokens": output_tokens},
        },
        "message_delta",
    )
    yield _sse({"type": "message_stop"}, "message_stop")


async def _ollama_stream(
    plan: RequestPlan, text: str, input_tokens: int, output_tokens: int
) -> AsyncIterator[str]:
    created_at = _utc_now()
    for chunk in _split_chunks(text, plan.behavior.stream_chunk_size):
        if plan.behavior.stream_chunk_delay_ms:
            await asyncio.sleep(plan.behavior.stream_chunk_delay_ms / 1_000)
        yield (
            json.dumps(
                {
                    "model": plan.model,
                    "created_at": created_at,
                    "message": {"role": "assistant", "content": chunk},
                    "done": False,
                },
                separators=(",", ":"),
            )
            + "\n"
        )
    yield (
        json.dumps(
            {
                "model": plan.model,
                "created_at": created_at,
                "message": {"role": "assistant", "content": ""},
                "done": True,
                "done_reason": "stop",
                "prompt_eval_count": input_tokens,
                "eval_count": output_tokens,
            },
            separators=(",", ":"),
        )
        + "\n"
    )


async def _stream_with_accounting(
    plan: RequestPlan,
    frames: AsyncIterator[str],
    *,
    media_type: str,
) -> StreamingResponse:
    """Wrap a native stream and record whether it finished successfully."""

    async def generate() -> AsyncIterator[str]:
        outcome: Literal["success", "error", "aborted"] = "success"
        try:
            if plan.fault == "disconnect":
                # Emit one syntactically valid fragment, then close without the
                # terminal event. Clients exercise their partial-stream path
                # without relying on platform-specific TCP reset behavior.
                async for frame in frames:
                    yield frame
                    break
                outcome = "aborted"
                return
            async for frame in frames:
                yield frame
        except asyncio.CancelledError:
            outcome = "aborted"
            raise
        except Exception:
            outcome = "error"
            raise
        finally:
            await state.finish(plan, outcome=outcome, status_code=200)

    headers = {
        **_request_headers(plan),
        "cache-control": "no-cache",
        "x-accel-buffering": "no",
    }
    return StreamingResponse(generate(), media_type=media_type, headers=headers)


async def _handle_chat(
    provider: ProviderName, endpoint: str, payload: dict[str, Any], request: Request
) -> JSONResponse | StreamingResponse:
    model = str(payload.get("model") or DEFAULT_MODELS[provider])
    default_stream = provider == "ollama"
    stream = bool(payload.get("stream", default_stream))
    prompt_text, last_user_text = _message_text(payload)

    plan = await state.begin(provider, endpoint, model, stream)
    try:
        plan = _apply_request_overrides(plan, request)
    except HTTPException as exc:
        await state.finish(plan, outcome="error", status_code=exc.status_code)
        raise

    if plan.behavior.latency_ms:
        await asyncio.sleep(plan.behavior.latency_ms / 1_000)

    if plan.fault == "timeout":
        await asyncio.sleep(plan.behavior.timeout_ms / 1_000)
        response = _error_response(plan, "Mock provider timed out")
        await state.finish(plan, outcome="error", status_code=response.status_code)
        return response

    if plan.fault != "none" and not (stream and plan.fault == "disconnect"):
        message = (
            "Mock provider is unavailable"
            if not plan.behavior.available
            else f"Mock provider injected {plan.fault} fault"
        )
        response = _error_response(plan, message)
        await state.finish(plan, outcome="error", status_code=response.status_code)
        return response

    text = _response_text(plan, last_user_text)
    input_tokens = _estimate_tokens(prompt_text)
    output_tokens = _estimate_tokens(text)

    if not stream:
        if provider == "openai":
            body = _openai_response(plan, text, input_tokens, output_tokens)
        elif provider == "anthropic":
            body = _anthropic_response(plan, text, input_tokens, output_tokens)
        else:
            body = _ollama_response(plan, text, input_tokens, output_tokens)
        response = JSONResponse(content=body, headers=_request_headers(plan))
        await state.finish(plan, outcome="success", status_code=response.status_code)
        return response

    if provider == "openai":
        stream_options = payload.get("stream_options")
        include_usage = isinstance(stream_options, dict) and bool(
            stream_options.get("include_usage")
        )
        return await _stream_with_accounting(
            plan,
            _openai_stream(plan, text, input_tokens, output_tokens, include_usage),
            media_type="text/event-stream",
        )
    if provider == "anthropic":
        return await _stream_with_accounting(
            plan,
            _anthropic_stream(plan, text, input_tokens, output_tokens),
            media_type="text/event-stream",
        )
    return await _stream_with_accounting(
        plan,
        _ollama_stream(plan, text, input_tokens, output_tokens),
        media_type="application/x-ndjson",
    )


@app.get("/", tags=["service"])
async def root() -> dict[str, Any]:
    return {
        "service": "llm-gateway-mock-providers",
        "status": "ok",
        "providers": list(PROVIDERS),
        "docs": "/docs",
        "health": "/health",
    }


@app.get("/health", tags=["health"])
async def health() -> dict[str, Any]:
    """Liveness for the mock process itself; it is independent of injected faults."""

    return {"status": "ok", "service": "llm-gateway-mock-providers", "time": _utc_now()}


@app.get("/ready", tags=["health"])
async def ready() -> JSONResponse:
    snapshot = await state.snapshot()
    available = [
        provider
        for provider, values in snapshot["providers"].items()
        if values["behavior"]["available"]
    ]
    status_code = 200 if available else 503
    return JSONResponse(
        status_code=status_code,
        content={
            "status": "ready" if available else "no_upstreams_available",
            "available_providers": available,
        },
    )


@app.get("/health/{provider}", tags=["health"])
async def provider_health(provider: str) -> JSONResponse:
    known_provider = _provider_or_404(provider)
    snapshot = await state.snapshot((known_provider,))
    behavior = snapshot["providers"][known_provider]["behavior"]
    healthy = behavior["available"]
    return JSONResponse(
        status_code=200 if healthy else 503,
        content={
            "provider": known_provider,
            "status": "healthy" if healthy else "unavailable",
            "behavior": behavior,
        },
    )


@app.post("/v1/chat/completions", tags=["OpenAI"], response_model=None)
async def openai_chat_completions(
    request: Request, payload: dict[str, Any] = Body(...)
) -> JSONResponse | StreamingResponse:
    return await _handle_chat("openai", "/v1/chat/completions", payload, request)


@app.post("/v1/messages", tags=["Anthropic"], response_model=None)
async def anthropic_messages(
    request: Request, payload: dict[str, Any] = Body(...)
) -> JSONResponse | StreamingResponse:
    return await _handle_chat("anthropic", "/v1/messages", payload, request)


@app.post("/api/chat", tags=["Ollama"], response_model=None)
async def ollama_chat(
    request: Request, payload: dict[str, Any] = Body(...)
) -> JSONResponse | StreamingResponse:
    return await _handle_chat("ollama", "/api/chat", payload, request)


@app.get("/__control", tags=["test controls"])
async def get_control() -> dict[str, Any]:
    """Return current behavior and telemetry for every mock provider."""

    return await state.snapshot()


@app.get("/__control/requests", tags=["test controls"])
async def get_request_log(
    provider: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
) -> dict[str, Any]:
    known_provider = _provider_or_404(provider) if provider is not None else None
    entries = await state.records(known_provider, limit)
    return {"requests": entries, "count": len(entries)}


@app.put("/__control/providers/{provider}", tags=["test controls"])
@app.post("/__control/providers/{provider}", tags=["test controls"])
async def patch_provider_control(provider: str, patch: BehaviorPatch) -> dict[str, Any]:
    """Apply a behavior patch to one provider (POST and PUT are both accepted)."""

    known_provider = _provider_or_404(provider)
    return await state.configure((known_provider,), patch)


@app.post("/__control", tags=["test controls"])
async def set_control(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
    """Bulk control endpoint for test scripts and demos.

    The preferred body is ``{"provider": "openai", "behavior": {...}}``.
    ``settings`` is accepted as an alias, and behavior fields may also be sent
    at the top level for convenient shell use.
    """

    providers = _providers_from_control(payload.get("provider", "all"))
    reset_stats = bool(payload.get("reset_stats", False))
    reset_behavior = bool(payload.get("reset_behavior", False))
    if reset_behavior or reset_stats:
        await state.reset(
            providers,
            reset_behavior=reset_behavior,
            reset_stats=reset_stats,
        )

    behavior_payload = payload.get("behavior", payload.get("settings"))
    if behavior_payload is None:
        control_keys = {"provider", "behavior", "settings", "reset_stats", "reset_behavior"}
        behavior_payload = {key: value for key, value in payload.items() if key not in control_keys}
    if behavior_payload:
        patch = _parse_patch(behavior_payload)
        return await state.configure(providers, patch)
    return await state.snapshot(providers)


@app.post("/__control/reset", tags=["test controls"])
async def reset_control(payload: dict[str, Any] = Body(default={})) -> dict[str, Any]:
    """Restore startup behavior and clear telemetry (all providers by default)."""

    providers = _providers_from_control(payload.get("provider", "all"))
    return await state.reset(
        providers,
        reset_behavior=bool(payload.get("reset_behavior", True)),
        reset_stats=bool(payload.get("reset_stats", True)),
    )


@app.post("/__control/scenarios/{provider}/{scenario}", tags=["test controls"])
async def apply_scenario(provider: str, scenario: str) -> dict[str, Any]:
    """Apply concise demo scenarios without requiring a long JSON payload."""

    known_provider = _provider_or_404(provider)
    scenarios: dict[str, dict[str, Any]] = {
        "healthy": {
            "available": True,
            "latency_ms": 0,
            "stream_chunk_delay_ms": 0,
            "failure_mode": "none",
            "failure_count": None,
        },
        "outage": {"available": False, "failure_mode": "none", "failure_count": None},
        "rate-limit": {
            "available": True,
            "failure_mode": "rate_limit",
            "failure_status": 429,
            "failure_count": None,
        },
        "slow": {
            "available": True,
            "latency_ms": 1_000,
            "failure_mode": "none",
            "failure_count": None,
        },
    }
    patch_data = scenarios.get(scenario)
    if patch_data is None:
        raise HTTPException(
            status_code=404,
            detail={"message": f"Unknown scenario '{scenario}'", "scenarios": sorted(scenarios)},
        )
    return await state.configure((known_provider,), _parse_patch(patch_data))
