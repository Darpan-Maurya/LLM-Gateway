"""FastAPI application entry point for the LLM Gateway."""

from __future__ import annotations

import json
import logging
import shutil
import tempfile
import time
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from uuid import uuid4

import anyio
from fastapi import Depends, FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, RedirectResponse, Response, StreamingResponse
from fastapi.security import HTTPBearer
from opentelemetry import trace
from opentelemetry.trace import Status, StatusCode
from starlette.types import Send

from app.admin import AlertCreateInput, TeamCreateInput, TeamPatchInput, safe_team
from app.alerts import AlertService
from app.audit import AuditLog
from app.auth import authenticate_admin
from app.budgets import BudgetManager
from app.config import PolicyStore, TeamPolicy
from app.errors import GatewayException, gateway_exception_handler, validation_exception_handler
from app.limits import ResilientLimiter
from app.priority import PriorityScheduler
from app.providers.anthropic import AnthropicAdapter
from app.providers.base import ProviderError, ProviderRegistry
from app.providers.ollama import OllamaAdapter
from app.providers.openai import OpenAIAdapter
from app.providers.testing import DeterministicAdapter
from app.resilience import CircuitRegistry, FallbackRouter, ProviderHealthMonitor
from app.sandbox import SandboxManager
from app.schemas import ChatCompletionRequest
from app.services.gateway import AdmittedRequest, GatewayService
from app.settings import Settings, get_settings
from app.telemetry import (
    configure_tracing,
    current_trace_id,
    metrics_payload,
    record_request,
    record_usage_and_cost,
    set_span_attributes,
    span_scope,
    trace_context,
    tracer,
)

logger = logging.getLogger(__name__)

# Resolved against this module rather than the working directory so the console
# is found whether the package runs from the repository or from site-packages.
LANDING_PAGE = Path(__file__).parent / "static" / "index.html"

# Describes the key in the OpenAPI document, so /docs has a place to enter one.
# Checking it stays with the handlers, which own the error format.
TEAM_KEY = Depends(HTTPBearer(scheme_name="Team API key", auto_error=False))
ADMIN_KEY = Depends(HTTPBearer(scheme_name="Admin API key", auto_error=False))


def _registry(settings: Settings, testing: bool) -> ProviderRegistry:
    if testing:
        return ProviderRegistry(
            [DeterministicAdapter(name) for name in ("openai", "anthropic", "ollama")]
        )
    return ProviderRegistry(
        [
            OpenAIAdapter(
                settings.openai_base_url,
                settings.openai_api_key,
                settings.provider_timeout_seconds,
                settings.provider_max_connections,
                settings.provider_max_keepalive_connections,
            ),
            AnthropicAdapter(
                settings.anthropic_base_url,
                settings.anthropic_api_key,
                settings.provider_timeout_seconds,
                settings.provider_max_connections,
                settings.provider_max_keepalive_connections,
            ),
            OllamaAdapter(
                settings.ollama_base_url,
                settings.provider_timeout_seconds,
                settings.provider_max_connections,
                settings.provider_max_keepalive_connections,
            ),
        ]
    )


def _isolated_test_settings(settings: Settings) -> tuple[Settings, Path]:
    """Keep admin-policy tests from mutating the checked-in YAML file."""
    scratch = Path(tempfile.mkdtemp(prefix="llm-gateway-test-"))
    policy_path = scratch / "teams.yaml"
    shutil.copy2(settings.config_path, policy_path)
    return settings.model_copy(update={"config_path": policy_path, "redis_url": None}), scratch


def _sse(payload: dict[str, Any] | str) -> str:
    data = payload if isinstance(payload, str) else json.dumps(payload, separators=(",", ":"))
    return f"data: {data}\n\n"


class _ClosingStreamingResponse(StreamingResponse):
    """Closes its generator when the reader leaves, in the task that was running it."""

    async def stream_response(self, send: Send) -> None:
        try:
            await super().stream_response(send)
        finally:
            if isinstance(self.body_iterator, AsyncGenerator):
                with anyio.CancelScope(shield=True):
                    await self.body_iterator.aclose()


def _stream_response(
    admitted: AdmittedRequest,
    gateway: GatewayService,
    *,
    started_at: float,
    root_span: Any,
) -> AsyncIterator[str]:
    """Translate normalized deltas into SSE while retaining the request trace."""

    async def generate() -> AsyncIterator[str]:
        prepared = admitted.prepared
        stream_id = f"chatcmpl-{uuid4().hex}"
        created = int(time.time())
        output: list[str] = []
        accounted = False

        async def close_books(status_code: int, outcome: str) -> None:
            """Settle the budget and record the request, whatever has been sent so far."""
            candidate = admitted.served_candidate or prepared.route.candidates[0]
            await gateway.record_stream_complete(admitted, "".join(output))
            record_usage_and_cost(
                team_id=prepared.team.id,
                provider=candidate.provider,
                model=candidate.model,
                prompt_tokens=admitted.actual_prompt_tokens,
                completion_tokens=admitted.actual_completion_tokens,
                cost_usd=admitted.actual_cost_usd,
            )
            duration = time.perf_counter() - started_at
            record_request(
                team_id=prepared.team.id,
                provider=candidate.provider,
                model_requested=prepared.requested_model,
                model_served=candidate.model,
                status_code=status_code,
                outcome=outcome,
                priority=prepared.team.priority,
                duration_seconds=duration,
            )
            facts = {
                "gateway.provider": candidate.provider,
                "gen_ai.system": candidate.provider,
                "llm.response.model": candidate.model,
                "gateway.fallback_used": admitted.fallback_used,
                "gen_ai.usage.input_tokens": admitted.actual_prompt_tokens,
                "gen_ai.usage.output_tokens": admitted.actual_completion_tokens,
                "gateway.cost_usd": admitted.actual_cost_usd,
                "gateway.latency_ms": round(duration * 1_000, 3),
            }
            set_span_attributes(**facts)
            root_span.set_attributes({**facts, "http.response.status_code": status_code})

        # The HTTP handler returns before an SSE body is consumed. Reattach the
        # still-open request span so delivery remains part of the same trace.
        try:
            with (
                trace.use_span(root_span, end_on_exit=False),
                trace_context(
                    **{
                        "gateway.team_id": prepared.team.id,
                        "llm.request.model": prepared.requested_model,
                        "gateway.priority": prepared.team.priority,
                    }
                ),
                span_scope("gateway.response_delivery") as delivery_span,
            ):
                stream = gateway.stream(admitted)
                try:
                    try:
                        first_delta = await anext(stream)
                    except StopAsyncIteration:
                        first_delta = None
                    candidate = admitted.served_candidate or prepared.route.candidates[0]
                    model = candidate.model
                    set_span_attributes(
                        **{
                            "gateway.provider": candidate.provider,
                            "gen_ai.system": candidate.provider,
                            "llm.response.model": candidate.model,
                            "gateway.fallback_used": admitted.fallback_used,
                        }
                    )
                    yield _sse(
                        {
                            "id": stream_id,
                            "object": "chat.completion.chunk",
                            "created": created,
                            "model": model,
                            "choices": [
                                {
                                    "index": 0,
                                    "delta": {"role": "assistant"},
                                    "finish_reason": None,
                                }
                            ],
                        }
                    )
                    if first_delta:
                        output.append(first_delta)
                        yield _sse(
                            {
                                "id": stream_id,
                                "object": "chat.completion.chunk",
                                "created": created,
                                "model": model,
                                "choices": [
                                    {
                                        "index": 0,
                                        "delta": {"content": first_delta},
                                        "finish_reason": None,
                                    }
                                ],
                            }
                        )
                    async for delta in stream:
                        output.append(delta)
                        yield _sse(
                            {
                                "id": stream_id,
                                "object": "chat.completion.chunk",
                                "created": created,
                                "model": model,
                                "choices": [
                                    {
                                        "index": 0,
                                        "delta": {"content": delta},
                                        "finish_reason": None,
                                    }
                                ],
                            }
                        )
                    yield _sse(
                        {
                            "id": stream_id,
                            "object": "chat.completion.chunk",
                            "created": created,
                            "model": model,
                            "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                        }
                    )
                    with span_scope("gateway.response_processing"):
                        await close_books(200, "success")
                    accounted = True
                except ProviderError as exc:
                    accounted = True
                    candidate = admitted.served_candidate or prepared.route.candidates[0]
                    duration = time.perf_counter() - started_at
                    logger.warning(
                        "stream_provider_error",
                        extra={"provider": exc.provider, "error_type": exc.error_type},
                    )
                    record_request(
                        team_id=prepared.team.id,
                        provider=candidate.provider,
                        model_requested=prepared.requested_model,
                        model_served=candidate.model,
                        status_code=503,
                        outcome="provider_error",
                        priority=prepared.team.priority,
                        duration_seconds=duration,
                        error_type=exc.error_type,
                    )
                    delivery_span.record_exception(exc)
                    delivery_span.set_status(Status(StatusCode.ERROR, exc.error_type))
                    root_span.record_exception(exc)
                    root_span.set_status(Status(StatusCode.ERROR, exc.error_type))
                    root_span.set_attribute("gateway.latency_ms", round(duration * 1_000, 3))
                    yield _sse(
                        {
                            "error": {
                                "message": "Upstream stream failed",
                                "type": "provider_error",
                                "code": "stream_failed",
                            }
                        }
                    )
                except Exception as exc:
                    accounted = True
                    candidate = admitted.served_candidate or prepared.route.candidates[0]
                    duration = time.perf_counter() - started_at
                    logger.exception("stream_delivery_error")
                    record_request(
                        team_id=prepared.team.id,
                        provider=candidate.provider,
                        model_requested=prepared.requested_model,
                        model_served=candidate.model,
                        status_code=500,
                        outcome="gateway_error",
                        priority=prepared.team.priority,
                        duration_seconds=duration,
                        error_type="stream_delivery_error",
                    )
                    delivery_span.record_exception(exc)
                    delivery_span.set_status(Status(StatusCode.ERROR, type(exc).__name__))
                    root_span.record_exception(exc)
                    root_span.set_status(Status(StatusCode.ERROR, type(exc).__name__))
                    root_span.set_attribute("gateway.latency_ms", round(duration * 1_000, 3))
                    yield _sse(
                        {
                            "error": {
                                "message": "Gateway could not complete the stream",
                                "type": "gateway_error",
                                "code": "stream_delivery_failed",
                            }
                        }
                    )
                finally:
                    if not accounted:
                        # The reader left. Stop the provider, then charge for what was
                        # sent instead of keeping the worst case that was reserved.
                        with anyio.CancelScope(shield=True):
                            await stream.aclose()
                            with span_scope("gateway.response_processing"):
                                await close_books(499, "client_disconnected")
                yield _sse("[DONE]")
        finally:
            root_span.end()

    return generate()


def create_app(
    settings: Settings | None = None,
    testing: bool = False,
    providers: ProviderRegistry | None = None,
) -> FastAPI:
    """Create an isolated application instance suitable for tests or deployment."""
    runtime_settings = settings or get_settings()
    test_dir: Path | None = None
    if testing:
        runtime_settings, test_dir = _isolated_test_settings(runtime_settings)
    configure_tracing(runtime_settings)

    policy_store = PolicyStore(runtime_settings.config_path)
    alert_service = AlertService(policy_store)
    provider_registry = providers or _registry(runtime_settings, testing)
    circuits = CircuitRegistry(runtime_settings)
    health_monitor = ProviderHealthMonitor(
        policy_store,
        provider_registry,
        runtime_settings,
        runtime_settings.redis_url,
    )
    fallback_router = FallbackRouter(circuits, health_monitor, runtime_settings)
    gateway = GatewayService(
        policy_store,
        provider_registry,
        ResilientLimiter(runtime_settings.redis_url, runtime_settings.redis_required),
        BudgetManager(runtime_settings.redis_url, runtime_settings.redis_required),
        PriorityScheduler(workers=runtime_settings.upstream_concurrency),
        fallback_router,
        health_monitor,
        circuits,
        on_budget_warning=alert_service.budget_warning,
    )
    sandboxes = (
        SandboxManager(create_app, runtime_settings) if runtime_settings.sandbox_enabled else None
    )

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        # Fail early on malformed policy rather than accepting traffic with an
        # unknown authorization configuration.
        await gateway.policy_store.get()
        await gateway.scheduler.start()
        await health_monitor.start(
            enabled=not testing and not runtime_settings.disable_background_healthcheck
        )
        if sandboxes:
            sandboxes.start()
        try:
            yield
        finally:
            if sandboxes:
                await sandboxes.close()
            await gateway.close()
            if test_dir:
                shutil.rmtree(test_dir, ignore_errors=True)

    app = FastAPI(
        title="LLM Gateway",
        version="0.1.0",
        description="A policy-driven, provider-neutral LLM API gateway.",
        lifespan=lifespan,
    )
    app.state.gateway = gateway
    app.state.settings = runtime_settings
    app.state.testing = testing
    app.state.audit_log = AuditLog()
    app.state.alert_service = alert_service
    app.add_exception_handler(GatewayException, gateway_exception_handler)
    app.add_exception_handler(RequestValidationError, validation_exception_handler)

    @app.middleware("http")
    async def request_id_middleware(request: Request, call_next: Any) -> Response:
        request_id = request.headers.get("X-Request-ID") or uuid4().hex
        request.state.request_id = request_id
        response = await call_next(request)
        response.headers["X-Request-ID"] = request_id
        return response

    if runtime_settings.cors_origins:
        # Keys travel in a header the calling page has to hold already, never in a
        # cookie, so even "*" gives another site nothing it could not do itself.
        app.add_middleware(
            CORSMiddleware,
            allow_origins=[
                origin.strip() for origin in runtime_settings.cors_origins.split(",") if origin
            ],
            allow_methods=["*"],
            allow_headers=["Authorization", "Content-Type", "X-Request-ID"],
            expose_headers=[
                "Retry-After",
                "X-Gateway-Fallback-Used",
                "X-Gateway-Overhead-Ms",
                "X-Gateway-Provider",
                "X-Provider-Latency-Ms",
                "X-Trace-ID",
            ],
            max_age=86_400,
        )

    async def authenticated_team(request: Request) -> TeamPolicy:
        return await gateway.authenticate(request.headers.get("Authorization"))

    async def authenticated_admin(request: Request) -> str:
        authenticate_admin(runtime_settings.admin_api_key, request.headers.get("Authorization"))
        return "admin"

    async def team_or_404(team_id: str) -> TeamPolicy:
        team = (await gateway.policy_store.get()).team(team_id)
        if team is None:
            raise GatewayException(404, "Team was not found", "not_found_error", "team_not_found")
        return team

    async def team_status(team: TeamPolicy) -> dict[str, Any]:
        rate = await gateway.limiter.status(team)
        spending = await gateway.budgets.status(team.id, team.budget)
        return {
            "team_id": team.id,
            "rate_limit": {
                **team.rate_limit.model_dump(),
                "requests_remaining": rate["requests_remaining"],
                "tokens_remaining": rate["tokens_remaining"],
                "backend": rate["backend"],
            },
            "budget": {
                "period": "daily",
                "limit_usd": spending["daily_limit_usd"],
                "spent_usd": spending["daily_spent_usd"],
                "utilization": spending["daily_utilization"],
                "daily": {
                    "limit_usd": spending["daily_limit_usd"],
                    "spent_usd": spending["daily_spent_usd"],
                    "utilization": spending["daily_utilization"],
                },
                "monthly": {
                    "limit_usd": spending["monthly_limit_usd"],
                    "spent_usd": spending["monthly_spent_usd"],
                    "utilization": spending["monthly_utilization"],
                },
                "backend": spending["backend"],
            },
        }

    @app.get("/healthz", tags=["operations"])
    @app.get("/health", tags=["operations"])
    async def health() -> dict[str, Any]:
        policy = await gateway.policy_store.get()
        # Still a 200 when the store is gone: restarting this process would not
        # bring Redis back, but whoever reads this should not be told all is well.
        store = gateway.limiter.store
        return {
            "status": "healthy" if store in {"memory", "redis"} else "degraded",
            "service": "llm-gateway",
            "policy_version": policy.version,
            "providers_configured": gateway.provider_registry.names,
            "state_store": store,
        }

    @app.get("/metrics", include_in_schema=False)
    async def metrics() -> Response:
        payload, content_type = metrics_payload()
        return Response(content=payload, media_type=content_type)

    @app.get("/", include_in_schema=False)
    async def landing() -> Response:
        """Serve the demo console so a deployed gateway has a human entry point.

        Read per request rather than cached at import so the page can be edited
        against a reloading dev server; it is a single small file on the local
        filesystem.
        """
        if runtime_settings.site_url:
            return RedirectResponse(runtime_settings.site_url)
        try:
            page = LANDING_PAGE.read_text(encoding="utf-8")
        except OSError:
            # An API-only deployment that trimmed static assets should still run.
            return Response(
                content='{"service":"llm-gateway","docs":"/docs","health":"/healthz"}',
                media_type="application/json",
            )
        return Response(content=page, media_type="text/html; charset=utf-8")

    @app.get("/v1/models", tags=["gateway"], dependencies=[TEAM_KEY])
    async def models(request: Request) -> dict[str, Any]:
        team = await authenticated_team(request)
        return {
            "object": "list",
            "data": [{"id": model, "object": "model"} for model in team.allowed_models],
        }

    @app.get("/admin/teams", tags=["admin"], dependencies=[ADMIN_KEY])
    async def list_teams(request: Request) -> dict[str, Any]:
        await authenticated_admin(request)
        policy = await gateway.policy_store.get()
        return {"teams": [safe_team(team) for team in policy.teams]}

    @app.post("/admin/teams", status_code=201, tags=["admin"], dependencies=[ADMIN_KEY])
    async def create_team(request: Request, body: TeamCreateInput) -> dict[str, Any]:
        actor = await authenticated_admin(request)
        policy = await gateway.policy_store.get()
        missing_routes = [model for model in body.allowed_models if model not in policy.routes]
        if missing_routes:
            raise GatewayException(
                400,
                f"No configured route exists for: {', '.join(missing_routes)}",
                "invalid_request_error",
                "route_not_found",
            )
        try:
            team = await gateway.policy_store.add_team(body.to_policy_dict())
        except ValueError as exc:
            raise GatewayException(409, str(exc), "conflict_error", "team_conflict") from exc
        await app.state.audit_log.record(
            actor,
            "team.created",
            team.id,
            {"name": team.name, "allowed_models": team.allowed_models, "priority": team.priority},
        )
        return {"team_id": team.id, "team": safe_team(team)}

    @app.patch("/admin/teams/{team_id}", tags=["admin"], dependencies=[ADMIN_KEY])
    async def update_team(team_id: str, request: Request, body: TeamPatchInput) -> dict[str, Any]:
        actor = await authenticated_admin(request)
        existing = await team_or_404(team_id)
        updates = body.to_updates(existing)
        requested_models = updates.get("allowed_models", existing.allowed_models)
        policy = await gateway.policy_store.get()
        missing_routes = [model for model in requested_models if model not in policy.routes]
        if missing_routes:
            raise GatewayException(
                400,
                f"No configured route exists for: {', '.join(missing_routes)}",
                "invalid_request_error",
                "route_not_found",
            )
        team = await gateway.policy_store.replace_team(team_id, updates)
        audit_changes = {key: value for key, value in updates.items() if key != "api_key"}
        if "api_key" in updates:
            audit_changes["api_key"] = "[redacted]"
        await app.state.audit_log.record(actor, "team.updated", team_id, audit_changes)
        return {"team_id": team.id, "team": safe_team(team)}

    @app.get("/admin/teams/{team_id}/status", tags=["admin"], dependencies=[ADMIN_KEY])
    async def get_team_status(team_id: str, request: Request) -> dict[str, Any]:
        await authenticated_admin(request)
        return await team_status(await team_or_404(team_id))

    @app.get("/admin/teams/{team_id}/limits", tags=["admin"], dependencies=[ADMIN_KEY])
    async def get_team_limits(team_id: str, request: Request) -> dict[str, Any]:
        await authenticated_admin(request)
        status = await team_status(await team_or_404(team_id))
        return {"team_id": team_id, "rate_limit": status["rate_limit"]}

    @app.get("/admin/teams/{team_id}/spending", tags=["admin"], dependencies=[ADMIN_KEY])
    async def get_team_spending(team_id: str, request: Request) -> dict[str, Any]:
        await authenticated_admin(request)
        status = await team_status(await team_or_404(team_id))
        return {"team_id": team_id, "budget": status["budget"]}

    @app.get("/admin/audit", tags=["admin"], dependencies=[ADMIN_KEY])
    async def list_audit_events(request: Request, limit: int = 100) -> dict[str, Any]:
        await authenticated_admin(request)
        return {"events": await app.state.audit_log.list(max(1, min(limit, 1_000)))}

    @app.get("/admin/alerts", tags=["admin"], dependencies=[ADMIN_KEY])
    async def list_alerts(request: Request) -> dict[str, Any]:
        await authenticated_admin(request)
        policy = await gateway.policy_store.get()
        return {"alerts": [alert.model_dump() for alert in policy.alerts]}

    @app.post("/admin/alerts", status_code=201, tags=["admin"], dependencies=[ADMIN_KEY])
    async def create_alert(request: Request, body: AlertCreateInput) -> dict[str, Any]:
        actor = await authenticated_admin(request)
        alert_id = f"alert-{uuid4().hex[:12]}"
        try:
            alert = await gateway.policy_store.add_alert(
                {
                    "id": alert_id,
                    "team_id": body.team_id,
                    "event_type": "budget_threshold",
                    "threshold": body.threshold,
                    "destination": body.destination,
                }
            )
        except KeyError as exc:
            raise GatewayException(
                404, "Team was not found", "not_found_error", "team_not_found"
            ) from exc
        await app.state.audit_log.record(
            actor,
            "alert.created",
            alert.id,
            {
                "team_id": alert.team_id,
                "threshold": alert.threshold,
                "destination": alert.destination,
            },
        )
        return {"alert": alert.model_dump()}

    @app.delete(
        "/admin/alerts/{alert_id}", status_code=204, tags=["admin"], dependencies=[ADMIN_KEY]
    )
    async def delete_alert(alert_id: str, request: Request) -> Response:
        actor = await authenticated_admin(request)
        try:
            await gateway.policy_store.remove_alert(alert_id)
        except KeyError as exc:
            raise GatewayException(
                404, "Alert was not found", "not_found_error", "alert_not_found"
            ) from exc
        await app.state.audit_log.record(actor, "alert.deleted", alert_id, {})
        return Response(status_code=204)

    @app.get("/admin/alerts/events", tags=["admin"], dependencies=[ADMIN_KEY])
    async def list_alert_events(request: Request, limit: int = 100) -> dict[str, Any]:
        await authenticated_admin(request)
        return {"events": await alert_service.events(max(1, min(limit, 1_000)))}

    @app.get("/admin/providers", tags=["admin"], dependencies=[ADMIN_KEY])
    async def list_providers(request: Request) -> dict[str, Any]:
        await authenticated_admin(request)
        return {"providers": await gateway.provider_summary()}

    @app.post(
        "/admin/providers/health-check", status_code=202, tags=["admin"], dependencies=[ADMIN_KEY]
    )
    async def trigger_provider_health_check(request: Request) -> dict[str, str]:
        await authenticated_admin(request)
        await gateway.check_provider_health()
        return {"status": "completed"}

    @app.get(
        "/admin/providers/{provider}/{model}/history", tags=["admin"], dependencies=[ADMIN_KEY]
    )
    async def provider_health_history(
        provider: str, model: str, request: Request, limit: int = 100
    ) -> dict[str, Any]:
        await authenticated_admin(request)
        return {
            "provider": provider,
            "model": model,
            "history": await gateway.provider_history(provider, model, max(1, min(limit, 500))),
        }

    @app.post("/v1/chat/completions", tags=["gateway"], dependencies=[TEAM_KEY])
    async def chat_completions(request: Request, body: ChatCompletionRequest) -> Response:
        started_at = time.perf_counter()
        team: TeamPolicy | None = None
        prepared = None
        admitted: AdmittedRequest | None = None
        last_provider_error: ProviderError | None = None
        stream_owns_root = False
        root_span = tracer().start_span("gateway.request")
        root_span.set_attribute("http.request.method", "POST")
        root_span.set_attribute("http.route", "/v1/chat/completions")
        root_span.set_attribute("llm.request.model", body.model)
        root_span.set_attribute("llm.response.model", "unserved")
        root_span.set_attribute("gen_ai.usage.input_tokens", 0)
        root_span.set_attribute("gen_ai.usage.output_tokens", 0)
        root_span.set_attribute("gateway.cost_usd", 0.0)
        root_span.set_attribute("gateway.latency_ms", 0.0)
        try:
            with (
                trace.use_span(root_span, end_on_exit=False),
                trace_context(
                    **{
                        "gateway.team_id": "unauthenticated",
                        "llm.request.model": body.model,
                        "llm.response.model": "unserved",
                        "gateway.priority": "unknown",
                        "gen_ai.usage.input_tokens": 0,
                        "gen_ai.usage.output_tokens": 0,
                        "gateway.cost_usd": 0.0,
                        "gateway.latency_ms": 0.0,
                    }
                ),
            ):
                with span_scope("gateway.authenticate"):
                    team = await authenticated_team(request)
                with trace_context(
                    **{
                        "gateway.team_id": team.id,
                        "llm.request.model": body.model,
                        "gateway.priority": team.priority,
                    }
                ):
                    set_span_attributes(
                        **{
                            "gateway.team_id": team.id,
                            "gateway.priority": team.priority,
                        }
                    )
                    prepared = await gateway.prepare(team, body)
                    admitted = await gateway.admit(prepared)
                    if body.stream:
                        stream_owns_root = True
                        headers = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
                        if trace_id := current_trace_id():
                            headers["X-Trace-ID"] = trace_id
                        return _ClosingStreamingResponse(
                            _stream_response(
                                admitted,
                                gateway,
                                started_at=started_at,
                                root_span=root_span,
                            ),
                            media_type="text/event-stream",
                            headers=headers,
                        )
                    try:
                        completion = await gateway.complete(admitted)
                    except ProviderError as exc:
                        last_provider_error = exc
                        raise GatewayException(
                            503 if exc.retryable else 502,
                            "The selected LLM provider could not serve this request",
                            "provider_error",
                            "provider_unavailable",
                        ) from exc
                    candidate = admitted.served_candidate or prepared.route.candidates[0]
                    duration = time.perf_counter() - started_at
                    duration_ms = duration * 1_000
                    provider_latency_ms = admitted.provider_latency_ms
                    gateway_overhead_ms = max(0.0, duration_ms - provider_latency_ms)
                    with span_scope(
                        "gateway.response_delivery",
                        **{
                            "gateway.provider": candidate.provider,
                            "gen_ai.system": candidate.provider,
                            "llm.response.model": candidate.model,
                            "gateway.fallback_used": admitted.fallback_used,
                            "gen_ai.usage.input_tokens": admitted.actual_prompt_tokens,
                            "gen_ai.usage.output_tokens": admitted.actual_completion_tokens,
                            "gateway.cost_usd": admitted.actual_cost_usd,
                            "gateway.latency_ms": round(duration * 1_000, 3),
                        },
                    ):
                        record_usage_and_cost(
                            team_id=team.id,
                            provider=candidate.provider,
                            model=candidate.model,
                            prompt_tokens=admitted.actual_prompt_tokens,
                            completion_tokens=admitted.actual_completion_tokens,
                            cost_usd=admitted.actual_cost_usd,
                        )
                        record_request(
                            team_id=team.id,
                            provider=candidate.provider,
                            model_requested=prepared.requested_model,
                            model_served=candidate.model,
                            status_code=200,
                            outcome="success",
                            priority=team.priority,
                            duration_seconds=duration,
                        )
                        headers = {
                            "X-Gateway-Provider": candidate.provider,
                            "X-Gateway-Fallback-Used": str(admitted.fallback_used).lower(),
                            "X-Provider-Latency-Ms": f"{provider_latency_ms:.3f}",
                            "X-Gateway-Overhead-Ms": f"{gateway_overhead_ms:.3f}",
                        }
                        if trace_id := current_trace_id():
                            headers["X-Trace-ID"] = trace_id
                        response = JSONResponse(completion.as_openai(), headers=headers)
                    set_span_attributes(
                        **{
                            "gateway.provider": candidate.provider,
                            "gen_ai.system": candidate.provider,
                            "llm.response.model": candidate.model,
                            "gateway.fallback_used": admitted.fallback_used,
                            "gen_ai.usage.input_tokens": admitted.actual_prompt_tokens,
                            "gen_ai.usage.output_tokens": admitted.actual_completion_tokens,
                            "gateway.cost_usd": admitted.actual_cost_usd,
                            "gateway.latency_ms": round(duration * 1_000, 3),
                            "http.response.status_code": 200,
                        }
                    )
                    return response
        except GatewayException as exc:
            duration = time.perf_counter() - started_at
            candidate = admitted.served_candidate if admitted else None
            if candidate is None and prepared and last_provider_error:
                candidate = next(
                    (
                        route_candidate
                        for route_candidate in prepared.route.candidates
                        if route_candidate.provider == last_provider_error.provider
                    ),
                    None,
                )
            metric_team_id = team.id if team else "unauthenticated"
            metric_priority = team.priority if team else "unknown"
            metric_requested_model = prepared.requested_model if prepared else "unrouted"
            provider = (
                candidate.provider
                if candidate
                else (last_provider_error.provider if last_provider_error else "gateway")
            )
            served_model = candidate.model if candidate else "unserved"
            outcome = {
                "invalid_api_key": "authentication_error",
                "rate_limit_exceeded": "rate_limited",
                "budget_exceeded": "budget_exceeded",
                "provider_unavailable": "provider_error",
                "content_filtered": "content_filtered",
                "state_store_unavailable": "gateway_error",
            }.get(exc.code, "request_error")
            record_request(
                team_id=metric_team_id,
                provider=provider,
                model_requested=metric_requested_model,
                model_served=served_model,
                status_code=exc.status_code,
                outcome=outcome,
                priority=metric_priority,
                duration_seconds=duration,
                error_type=exc.code,
            )
            root_span.record_exception(exc)
            root_span.set_status(Status(StatusCode.ERROR, exc.code))
            root_span.set_attribute("gateway.error_type", exc.code)
            root_span.set_attribute("gateway.outcome", outcome)
            root_span.set_attribute("gateway.latency_ms", round(duration * 1_000, 3))
            root_span.set_attribute("http.response.status_code", exc.status_code)
            context = root_span.get_span_context()
            if context.is_valid:
                exc.headers["X-Trace-ID"] = f"{context.trace_id:032x}"
            with (
                trace.use_span(root_span, end_on_exit=False),
                trace_context(
                    **{
                        "gateway.team_id": metric_team_id,
                        "llm.request.model": metric_requested_model,
                        "llm.response.model": served_model,
                        "gateway.priority": metric_priority,
                        "gen_ai.usage.input_tokens": 0,
                        "gen_ai.usage.output_tokens": 0,
                        "gateway.cost_usd": 0.0,
                        "gateway.latency_ms": round(duration * 1_000, 3),
                    }
                ),
                span_scope(
                    "gateway.response_delivery",
                    **{
                        "gateway.outcome": outcome,
                        "gateway.error_type": exc.code,
                        "gateway.latency_ms": round(duration * 1_000, 3),
                    },
                ),
            ):
                pass
            raise
        except Exception as exc:
            duration = time.perf_counter() - started_at
            candidate = admitted.served_candidate if admitted else None
            provider = candidate.provider if candidate else "gateway"
            served_model = candidate.model if candidate else "unserved"
            record_request(
                team_id=team.id if team else "unauthenticated",
                provider=provider,
                model_requested=prepared.requested_model if prepared else "unrouted",
                model_served=served_model,
                status_code=500,
                outcome="gateway_error",
                priority=team.priority if team else "unknown",
                duration_seconds=duration,
                error_type="internal_error",
            )
            root_span.record_exception(exc)
            root_span.set_status(Status(StatusCode.ERROR, type(exc).__name__))
            root_span.set_attribute("gateway.error_type", "internal_error")
            root_span.set_attribute("gateway.latency_ms", round(duration * 1_000, 3))
            with (
                trace.use_span(root_span, end_on_exit=False),
                trace_context(
                    **{
                        "gateway.team_id": team.id if team else "unauthenticated",
                        "llm.request.model": prepared.requested_model if prepared else "unrouted",
                        "llm.response.model": served_model,
                        "gateway.priority": team.priority if team else "unknown",
                        "gen_ai.usage.input_tokens": 0,
                        "gen_ai.usage.output_tokens": 0,
                        "gateway.cost_usd": 0.0,
                        "gateway.latency_ms": round(duration * 1_000, 3),
                    }
                ),
                span_scope(
                    "gateway.response_delivery",
                    **{
                        "gateway.outcome": "gateway_error",
                        "gateway.error_type": "internal_error",
                        "gateway.latency_ms": round(duration * 1_000, 3),
                    },
                ),
            ):
                pass
            raise
        finally:
            if not stream_owns_root:
                root_span.end()

    if sandboxes:
        # Last, because it mounts everything below /sandbox.
        sandboxes.install(app)

    return app


app = create_app()
