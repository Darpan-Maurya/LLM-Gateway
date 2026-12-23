"""A private, throwaway gateway for every visitor of the public demo.

A shared demo cannot let people break things: one visitor taking a provider down
would take it down for everybody.  So each visitor gets a complete gateway, built
by the same ``create_app`` that serves real traffic, with its own teams, limits,
budgets, circuit breakers, metrics and traces.

Only the model providers are stand-ins that never open a connection.  A sandbox
therefore cannot spend money, whatever credentials the deployment holds.
"""

from __future__ import annotations

import asyncio
import logging
import re
import secrets
import shutil
import tempfile
import time
from collections import deque
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, suppress
from contextvars import ContextVar
from pathlib import Path
from typing import Any, Literal

import yaml
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from opentelemetry.context import Context
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import ReadableSpan, Span, SpanProcessor, TracerProvider
from opentelemetry.trace import StatusCode
from prometheus_client import CollectorRegistry
from pydantic import BaseModel, Field
from starlette.datastructures import Headers
from starlette.types import Message, Receive, Scope, Send

from app.config import GatewayPolicy, RouteCandidate
from app.errors import GatewayException
from app.providers.base import ProviderAdapter, ProviderError, ProviderRegistry
from app.schemas import ChatCompletionRequest, NormalizedCompletion, Usage
from app.settings import Settings
from app.telemetry import GatewayMetrics, TelemetryScope, telemetry_scope

logger = logging.getLogger(__name__)

Mode = Literal["up", "flaky", "down"]
ProviderName = Literal["openai", "anthropic", "ollama"]

POLICY = Path(__file__).resolve().parent.parent / "config" / "sandbox.yaml"
ADMIN_KEY = "demo-admin-key"

# Seconds each stand-in takes to answer. Invented, but in the range real models
# take for a short reply, so queues and traces look the way they would.
ANSWER_SECONDS: dict[ProviderName, float] = {"openai": 1.1, "anthropic": 1.4, "ollama": 0.8}
FAILURE_SECONDS = 0.5

# Pinned rather than inherited, because the page runs the same rules in the
# browser with the same numbers. The cooldown is 20 seconds in production; eight
# is short enough to watch.
RUNTIME: dict[str, Any] = {
    "upstream_concurrency": 4,
    "retry_attempts": 3,
    "retry_base_delay_seconds": 0.1,
    "circuit_failure_threshold": 3,
    "circuit_window_seconds": 30,
    "circuit_cooldown_seconds": 8,
    "health_check_interval_seconds": 30,
    "health_failure_threshold": 5,
}

MAX_BODY_BYTES = 16_384
MAX_REQUESTS = 2_000
MAX_NEW_PER_MINUTE = 20
MAX_WAIT_SECONDS = 25.0
SETTLE_SECONDS = 0.03


def reply_text(model: str, messages: int, prompt: str) -> str:
    """What a stand-in answers: honest about being one, and proof of what arrived."""
    several = f"{messages} messages, the last one from you"
    received = "one message, from you" if messages == 1 else several
    return f"Stand-in for {model}: no model was called. It received {received}: “{prompt[:200]}”"


def describe_policy() -> dict[str, Any]:
    """Everything the page needs to apply the same rules in the browser."""
    policy = GatewayPolicy.model_validate(yaml.safe_load(POLICY.read_text(encoding="utf-8")))
    return {
        "teams": [team.model_dump() for team in policy.teams],
        "routes": {
            tier: [candidate.model_dump() for candidate in route.candidates]
            for tier, route in policy.routes.items()
        },
        "prices": {
            model: price.model_dump()
            for model, price in policy.model_prices_usd_per_million_tokens.items()
        },
        "runtime": RUNTIME,
        "answer_seconds": ANSWER_SECONDS,
        "failure_seconds": FAILURE_SECONDS,
    }


class StandInProvider(ProviderAdapter):
    """Answers like a provider would after a short wait, or fails when told to."""

    def __init__(self, name: ProviderName) -> None:
        self.name = name
        self.seconds = ANSWER_SECONDS[name]
        self.mode: Mode = "up"
        self._calls = 0

    def switch(self, mode: Mode) -> None:
        self.mode = mode
        self._calls = 0

    async def _reach(self) -> None:
        # A flaky provider fails every other call, starting with the next one, so
        # a retry is always what saves the request.
        self._calls += 1
        failing = self.mode == "down" or (self.mode == "flaky" and self._calls % 2 == 1)
        await asyncio.sleep(FAILURE_SECONDS if failing else self.seconds)
        if failing:
            raise ProviderError(
                "Upstream returned 503", self.name, 503, True, "upstream_http_error"
            )

    @staticmethod
    def _text(request: ChatCompletionRequest, model: str) -> str:
        prompt = next(
            (
                message.content
                for message in reversed(request.messages)
                if message.role == "user" and isinstance(message.content, str)
            ),
            "",
        )
        return reply_text(model, len(request.messages), prompt)

    async def complete(
        self, request: ChatCompletionRequest, candidate: RouteCandidate
    ) -> NormalizedCompletion:
        await self._reach()
        text = self._text(request, candidate.model)
        sent = sum(len(str(message.content)) for message in request.messages)
        prompt_tokens, completion_tokens = max(1, sent // 4), max(1, len(text) // 4)
        return NormalizedCompletion(
            model=candidate.model,
            provider=self.name,
            content=text,
            usage=Usage(
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                total_tokens=prompt_tokens + completion_tokens,
            ),
        )

    async def stream(
        self, request: ChatCompletionRequest, candidate: RouteCandidate
    ) -> AsyncIterator[str]:
        await self._reach()
        for word in re.findall(r"\S+\s*", self._text(request, candidate.model)):
            yield word
            await asyncio.sleep(0.03)

    async def health(self, model: str) -> bool:
        del model
        return self.mode != "down"


class TraceFeed(SpanProcessor):
    """Follows requests while they run, so the page can draw them as they happen."""

    # The caller's own name for a request. Kept beside the trace rather than in
    # it, because request IDs do not belong in telemetry.
    request_id: ContextVar[str | None] = ContextVar("gateway_sandbox_request_id", default=None)

    def __init__(self, keep: int = 200) -> None:
        self._running: dict[int, tuple[str | None, list[ReadableSpan]]] = {}
        self._finished: deque[tuple[int, dict[str, Any]]] = deque(maxlen=keep)
        self._change = asyncio.Event()
        self.version = 0

    def on_start(self, span: Span, parent_context: Context | None = None) -> None:
        del parent_context
        if span.context is None:
            return
        _, spans = self._running.setdefault(span.context.trace_id, (self.request_id.get(), []))
        spans.append(span)
        if span.name == "gateway.llm_api_call":
            self._changed()

    def on_end(self, span: ReadableSpan) -> None:
        if span.context is None:
            return
        if span.parent is None:
            request_id, spans = self._running.pop(span.context.trace_id)
            self._changed()
            self._finished.append((self.version, _request_record(request_id, spans)))
        elif span.name == "gateway.llm_api_call":
            self._changed()

    def _changed(self) -> None:
        self.version += 1
        change, self._change = self._change, asyncio.Event()
        change.set()

    async def after(self, version: int, wait_seconds: float) -> list[dict[str, Any]]:
        """Running requests, and those that finished after ``version``.

        Waits for something to happen if nothing has since that version.
        """
        if self.version <= version and wait_seconds > 0:
            with suppress(TimeoutError):
                await asyncio.wait_for(self._change.wait(), wait_seconds)
                # One call ending lets the next one start. Report both at once.
                await asyncio.sleep(SETTLE_SECONDS)
        return [record for finished, record in self._finished if finished > version] + [
            _request_record(request_id, spans) for request_id, spans in self._running.values()
        ]


def _request_record(request_id: str | None, spans: list[ReadableSpan]) -> dict[str, Any]:
    root = spans[0]
    origin = root.start_time or 0
    return {
        "request_id": request_id,
        "trace_id": f"{root.context.trace_id:032x}" if root.context else None,
        "started_at_ms": origin / 1e6,
        "done": root.end_time is not None,
        "spans": [_span_record(span, origin) for span in spans],
    }


def _span_record(span: ReadableSpan, origin: int) -> dict[str, Any]:
    start = span.start_time or origin
    return {
        "name": span.name,
        "start_ms": round((start - origin) / 1e6, 3),
        "ms": round((span.end_time - start) / 1e6, 3) if span.end_time else None,
        "error": span.status.status_code is StatusCode.ERROR,
        "attributes": dict(span.attributes or {}),
        # Exception events carry a stack trace, which is nobody's business here.
        "events": [
            {
                "name": event.name,
                "at_ms": round((event.timestamp - origin) / 1e6, 3),
                "attributes": dict(event.attributes or {}),
            }
            for event in span.events
            if event.name != "exception"
        ],
    }


class Sandbox:
    """One visitor's gateway and the switches on its providers."""

    _resource = Resource({"service.name": "llm-gateway-sandbox"})

    def __init__(self, build: Callable[..., FastAPI], settings: Settings) -> None:
        self.id = secrets.token_urlsafe(16)
        self.providers = {name: StandInProvider(name) for name in ANSWER_SECONDS}
        self.traces = TraceFeed()
        self.requests = 0
        self.touched = time.monotonic()
        self._directory = Path(tempfile.mkdtemp(prefix="llm-gateway-sandbox-"))
        shutil.copy2(POLICY, self._directory / "teams.yaml")

        tracing = TracerProvider(resource=self._resource, shutdown_on_exit=False)
        tracing.add_span_processor(self.traces)
        self.telemetry = TelemetryScope(
            GatewayMetrics(CollectorRegistry()), tracing.get_tracer("llm_gateway")
        )
        self.app = build(
            settings.model_copy(
                update={
                    **RUNTIME,
                    "environment": "sandbox",
                    "config_path": self._directory / "teams.yaml",
                    "admin_api_key": ADMIN_KEY,
                    "redis_url": None,
                    "redis_required": False,
                    "disable_background_healthcheck": False,
                    "otlp_endpoint": None,
                    "sandbox_enabled": False,
                    "cors_origins": "",
                    "site_url": None,
                }
            ),
            providers=ProviderRegistry(list(self.providers.values())),
        )
        self._lifespan: AbstractAsyncContextManager[Any] = self.app.router.lifespan_context(
            self.app
        )

    async def start(self) -> None:
        # Workers and health checks started here inherit the sandbox's telemetry.
        with telemetry_scope(self.telemetry):
            await self._lifespan.__aenter__()

    async def close(self) -> None:
        await self._lifespan.__aexit__(None, None, None)
        shutil.rmtree(self._directory, ignore_errors=True)

    async def state(self) -> dict[str, Any]:
        """What the visitor's gateway knows right now, as the page draws it."""
        gateway = self.app.state.gateway
        with telemetry_scope(self.telemetry):
            summary = await gateway.provider_summary()
        now = time.monotonic()
        routes = []
        for item in summary:
            opened = item["opened_at_monotonic"]
            remaining = RUNTIME["circuit_cooldown_seconds"] - (now - opened) if opened else 0
            routes.append(
                {
                    "provider": item["provider"],
                    "model": item["model"],
                    "circuit": item["circuit_state"],
                    "health": item["health_status"],
                    "recent_failures": item["recent_failures"],
                    "retry_in_seconds": round(max(0.0, remaining), 2)
                    if item["circuit_state"] == "open"
                    else 0,
                }
            )
        teams = {}
        for team in (await gateway.policy_store.get()).teams:
            limits = await gateway.limiter.status(team)
            budget = await gateway.budgets.status(team.id, team.budget)
            teams[team.id] = {
                "requests_left": limits["requests_remaining"],
                "tokens_left": limits["tokens_remaining"],
                "spent_usd": budget["daily_spent_usd"],
                "budget_usd": budget["daily_limit_usd"],
            }
        return {
            "providers": {name: provider.mode for name, provider in self.providers.items()},
            "routes": routes,
            "teams": teams,
        }


class SandboxCreateInput(BaseModel):
    providers: dict[ProviderName, Mode] = Field(default_factory=dict)


class ProviderSwitchInput(BaseModel):
    mode: Mode


class SandboxManager:
    """Hands out sandboxes, forgets idle ones, and routes requests to them."""

    def __init__(self, build: Callable[..., FastAPI], settings: Settings) -> None:
        self._build = build
        self._settings = settings
        self._sandboxes: dict[str, Sandbox] = {}
        self._created: deque[float] = deque(maxlen=MAX_NEW_PER_MINUTE)
        self._sweeper: asyncio.Task[None] | None = None

    def start(self) -> None:
        self._sweeper = asyncio.create_task(self._sweep(), name="gateway-sandbox-sweeper")

    async def close(self) -> None:
        if self._sweeper:
            self._sweeper.cancel()
            with suppress(asyncio.CancelledError):
                await self._sweeper
        for sandbox in list(self._sandboxes.values()):
            await self._remove(sandbox)

    async def _sweep(self) -> None:
        while True:
            await asyncio.sleep(30)
            try:
                await self._remove_idle(self._settings.sandbox_idle_seconds)
            except Exception:
                logger.exception("sandbox_sweep_failed")

    async def _remove(self, sandbox: Sandbox) -> None:
        if self._sandboxes.pop(sandbox.id, None):
            await sandbox.close()

    async def _remove_idle(self, seconds: float) -> None:
        now = time.monotonic()
        for sandbox in list(self._sandboxes.values()):
            if now - sandbox.touched >= seconds:
                await self._remove(sandbox)

    async def create(self, modes: dict[ProviderName, Mode]) -> Sandbox:
        now = time.monotonic()
        if len(self._created) == MAX_NEW_PER_MINUTE and now - self._created[0] < 60:
            raise GatewayException(
                429,
                "Too many sandboxes were started in the last minute",
                "rate_limit_error",
                "sandbox_rate_limited",
                {"Retry-After": str(int(60 - (now - self._created[0])) + 1)},
            )
        if len(self._sandboxes) >= self._settings.sandbox_max:
            await self._remove_idle(60)
        if len(self._sandboxes) >= self._settings.sandbox_max:
            raise GatewayException(
                503,
                "Every sandbox is in use, try again in a few minutes",
                "service_unavailable_error",
                "sandbox_capacity",
                {"Retry-After": "120"},
            )
        self._created.append(now)
        sandbox = Sandbox(self._build, self._settings)
        # Counted before the first await, so that a rush cannot exceed the limit.
        self._sandboxes[sandbox.id] = sandbox
        await sandbox.start()
        # After the first health check, so that an outage is still there to discover.
        for name, mode in modes.items():
            sandbox.providers[name].switch(mode)
        return sandbox

    def get(self, sandbox_id: str) -> Sandbox:
        sandbox = self._sandboxes.get(sandbox_id)
        if sandbox is None:
            raise GatewayException(
                404,
                "This sandbox has expired or never existed",
                "not_found_error",
                "sandbox_not_found",
            )
        sandbox.touched = time.monotonic()
        return sandbox

    @staticmethod
    async def _read_body(receive: Receive) -> bytes:
        body = b""
        while True:
            message = await receive()
            body += bytes(message.get("body", b""))
            if len(body) > MAX_BODY_BYTES:
                raise GatewayException(
                    413,
                    f"A sandbox accepts request bodies of up to {MAX_BODY_BYTES} bytes",
                    "invalid_request_error",
                    "body_too_large",
                )
            if not message.get("more_body"):
                return body

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Serve everything below /sandbox/{id}/ with that visitor's own gateway."""
        if scope["type"] != "http":
            return
        root = scope.get("root_path", "")
        sandbox_id = scope["path"].removeprefix(root).lstrip("/").partition("/")[0]
        try:
            sandbox = self.get(sandbox_id)
            sandbox.requests += 1
            if sandbox.requests > MAX_REQUESTS:
                raise GatewayException(
                    429,
                    "This sandbox has served its share of requests, start a new one",
                    "rate_limit_error",
                    "sandbox_used_up",
                )
            body: bytes | None = await self._read_body(receive)
        except GatewayException as exc:
            refusal = JSONResponse(exc.payload(), exc.status_code, headers=exc.headers)
            await refusal(scope, receive, send)
            return

        async def replay() -> Message:
            nonlocal body
            if body is None:
                return await receive()
            sent, body = body, None
            return {"type": "http.request", "body": sent, "more_body": False}

        named = TraceFeed.request_id.set(Headers(scope=scope).get("x-request-id", "")[:64] or None)
        try:
            with telemetry_scope(sandbox.telemetry):
                await sandbox.app(
                    {**scope, "root_path": f"{root}/{sandbox_id}", "path_params": {}}, replay, send
                )
        finally:
            TraceFeed.request_id.reset(named)

    def install(self, app: FastAPI) -> None:
        """Add the sandbox routes to the public application."""

        @app.get("/sandbox", tags=["sandbox"])
        async def sandbox_availability() -> dict[str, Any]:
            return {"active": len(self._sandboxes), "capacity": self._settings.sandbox_max}

        @app.post("/sandbox", status_code=201, tags=["sandbox"])
        async def create_sandbox(body: SandboxCreateInput) -> dict[str, Any]:
            sandbox = await self.create(body.providers)
            return {
                "id": sandbox.id,
                "idle_seconds": self._settings.sandbox_idle_seconds,
                "state": await sandbox.state(),
            }

        @app.get("/sandbox/{sandbox_id}/events", tags=["sandbox"])
        async def sandbox_events(
            sandbox_id: str, after: int = 0, wait: float = 0
        ) -> dict[str, Any]:
            """What happened since version ``after``. Holds the line until something does."""
            sandbox = self.get(sandbox_id)
            requests = await sandbox.traces.after(after, min(wait, MAX_WAIT_SECONDS))
            return {
                "version": sandbox.traces.version,
                "now_ms": time.time() * 1_000,
                "requests": requests,
                "state": await sandbox.state(),
            }

        @app.put("/sandbox/{sandbox_id}/providers/{provider}", tags=["sandbox"])
        async def switch_provider(
            sandbox_id: str, provider: ProviderName, body: ProviderSwitchInput
        ) -> dict[str, Any]:
            sandbox = self.get(sandbox_id)
            sandbox.providers[provider].switch(body.mode)
            return {"state": await sandbox.state()}

        app.mount("/sandbox", self, name="sandbox")
