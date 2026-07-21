"""Metrics, traces, and safe recording helpers for gateway decisions.

Metric labels deliberately exclude request IDs, API keys, prompts, response
content, and other high-cardinality or sensitive inputs.  Traces use the same
discipline: they describe routing and cost, never customer content.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import Status, StatusCode
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from app.settings import Settings

logger = logging.getLogger(__name__)


REQUESTS = Counter(
    "gateway_requests_total",
    "Gateway requests completed or rejected",
    [
        "team_id",
        "provider",
        "model_requested",
        "model_served",
        "status_code",
        "outcome",
        "priority",
    ],
)
REQUEST_DURATION = Histogram(
    "gateway_request_duration_seconds",
    "End-to-end gateway request duration",
    ["provider", "model_served"],
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30),
)
PROVIDER_REQUESTS = Counter(
    "gateway_provider_requests_total",
    "Provider call attempts; retries are counted independently",
    ["team_id", "provider", "model", "status"],
)
PROVIDER_DURATION = Histogram(
    "gateway_provider_request_duration_seconds",
    "Provider call duration",
    ["provider", "model"],
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30),
)
ERRORS = Counter(
    "gateway_errors_total",
    "Gateway errors grouped by the affected team, route, and bounded error type",
    ["team_id", "provider", "model", "error_type"],
)
TOKENS = Counter(
    "gateway_tokens_total",
    "Tokens processed by the gateway",
    ["team_id", "provider", "model", "direction"],
)
COST = Counter(
    "gateway_cost_usd_total",
    "Cost charged to a team in USD",
    ["team_id", "provider", "model"],
)
BUDGET_LIMIT = Gauge(
    "gateway_team_budget_limit_usd",
    "Configured budget cap by period",
    ["team_id", "period"],
)
BUDGET_UTILIZATION = Gauge(
    "gateway_team_budget_utilization_ratio",
    "Budget utilization ratio by period",
    ["team_id", "period"],
)
FALLBACKS = Counter(
    "gateway_fallbacks_total",
    "Fallback routing events",
    ["team_id", "from_provider", "to_provider", "model", "reason"],
)
CIRCUIT_STATE = Gauge(
    "gateway_circuit_breaker_state",
    "Circuit state, closed=0 open=1 half_open=2",
    ["provider", "model"],
)
CIRCUIT_TRANSITIONS = Counter(
    "gateway_circuit_breaker_transitions_total",
    "Circuit breaker state transitions",
    ["provider", "model", "to_state"],
)
PROVIDER_HEALTH = Gauge(
    "gateway_provider_health_status",
    "Provider health, healthy=1 degraded=0.5 down=0 unknown=-1",
    ["provider", "model"],
)
RATE_LIMIT_REJECTIONS = Counter(
    "gateway_rate_limit_rejections_total",
    "Requests rejected by rate limiting",
    ["team_id", "limit_type"],
)
BUDGET_REJECTIONS = Counter(
    "gateway_budget_rejections_total",
    "Requests rejected by budget enforcement",
    ["team_id", "period"],
)
POLICY_RELOADS = Counter("gateway_policy_reloads_total", "Hot policy reloads")

_tracing_configured = False
_trace_attributes: ContextVar[dict[str, str | bool | int | float] | None] = ContextVar(
    "gateway_trace_attributes", default=None
)


def metrics_payload() -> tuple[bytes, str]:
    return generate_latest(), CONTENT_TYPE_LATEST


def configure_tracing(settings: Settings) -> None:
    """Configure OTLP once when an endpoint was explicitly supplied.

    Local development and tests retain OpenTelemetry's no-op provider.  The
    production Compose stack supplies the endpoint and exports the same span
    shape to the collector without application code changes.
    """
    global _tracing_configured
    if _tracing_configured or not settings.otlp_endpoint:
        return

    # Do not overwrite a provider installed by an embedding application.
    if isinstance(trace.get_tracer_provider(), TracerProvider):
        _tracing_configured = True
        return

    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

    provider = TracerProvider(
        resource=Resource.create(
            {
                "service.name": "llm-gateway",
                "service.namespace": "llm-gateway",
                "deployment.environment": settings.environment,
            }
        )
    )
    provider.add_span_processor(
        BatchSpanProcessor(OTLPSpanExporter(endpoint=settings.otlp_endpoint))
    )
    trace.set_tracer_provider(provider)
    _tracing_configured = True


def tracer():  # type: ignore[no-untyped-def]
    return trace.get_tracer("llm_gateway")


def _safe_attributes(attributes: Mapping[str, Any]) -> dict[str, str | bool | int | float]:
    """Discard unsupported values rather than serializing customer objects."""
    safe: dict[str, str | bool | int | float] = {}
    for key, value in attributes.items():
        if value is None:
            continue
        if isinstance(value, (str, bool, int, float)):
            safe[key] = value
    return safe


def set_span_attributes(**attributes: Any) -> None:
    """Attach only explicitly supplied, scalar observability attributes."""
    span = trace.get_current_span()
    for key, value in _safe_attributes(attributes).items():
        span.set_attribute(key, value)


@contextmanager
def trace_context(**attributes: Any) -> Iterator[None]:
    """Carry known gateway context into every nested span in this request."""
    combined = dict(_trace_attributes.get() or {})
    combined.update(_safe_attributes(attributes))
    token = _trace_attributes.set(combined)
    try:
        yield
    finally:
        _trace_attributes.reset(token)


def current_trace_attributes() -> Mapping[str, str | bool | int | float]:
    """Expose the safe request context to instrumentation that lacks a team argument."""
    return _trace_attributes.get() or {}


def update_trace_context(**attributes: Any) -> None:
    """Add facts learned mid-request so later child spans carry them too."""
    current = _trace_attributes.get()
    if current is not None:
        current.update(_safe_attributes(attributes))


@contextmanager
def span_scope(name: str, **attributes: Any) -> Iterator[Any]:
    """Create an error-aware span without ever recording request contents."""
    with tracer().start_as_current_span(name) as span:
        combined = dict(_trace_attributes.get() or {})
        combined.update(_safe_attributes(attributes))
        set_span_attributes(**combined)
        try:
            yield span
        except Exception as exc:
            span.record_exception(exc)
            span.set_status(Status(StatusCode.ERROR, type(exc).__name__))
            raise


def current_trace_id() -> str | None:
    context = trace.get_current_span().get_span_context()
    return f"{context.trace_id:032x}" if context.is_valid else None


def record_request(
    *,
    team_id: str,
    provider: str,
    model_requested: str,
    model_served: str,
    status_code: int,
    outcome: str,
    priority: str,
    duration_seconds: float,
    error_type: str | None = None,
) -> None:
    """Record exactly one public request outcome and its end-to-end latency."""
    REQUESTS.labels(
        team_id,
        provider,
        model_requested,
        model_served,
        str(status_code),
        outcome,
        priority,
    ).inc()
    REQUEST_DURATION.labels(provider, model_served).observe(max(0.0, duration_seconds))
    if error_type:
        ERRORS.labels(team_id, provider, model_served, error_type).inc()


def record_provider_attempt(
    provider: str,
    model: str,
    duration_seconds: float,
    *,
    status: str,
    error_type: str | None = None,
) -> None:
    team_id = str(current_trace_attributes().get("gateway.team_id", "provider_attempt"))
    PROVIDER_REQUESTS.labels(team_id, provider, model, status).inc()
    PROVIDER_DURATION.labels(provider, model).observe(max(0.0, duration_seconds))
    if status == "error":
        ERRORS.labels(team_id, provider, model, error_type or "provider_error").inc()


@contextmanager
def timed_provider_call(provider: str, model: str) -> Iterator[None]:
    """Backward-compatible timing helper for provider calls outside the router."""
    started = time.perf_counter()
    status = "success"
    error_type: str | None = None
    try:
        yield
    except Exception as exc:
        status = "error"
        error_type = type(exc).__name__.lower()
        raise
    finally:
        record_provider_attempt(
            provider,
            model,
            time.perf_counter() - started,
            status=status,
            error_type=error_type,
        )


def record_usage_and_cost(
    *,
    team_id: str,
    provider: str,
    model: str,
    prompt_tokens: int,
    completion_tokens: int,
    cost_usd: float,
) -> None:
    TOKENS.labels(team_id, provider, model, "input").inc(max(0, prompt_tokens))
    TOKENS.labels(team_id, provider, model, "output").inc(max(0, completion_tokens))
    COST.labels(team_id, provider, model).inc(max(0.0, cost_usd))


def record_budget_snapshot(
    *,
    team_id: str,
    daily_limit_usd: float,
    daily_utilization: float,
    monthly_limit_usd: float,
    monthly_utilization: float,
) -> None:
    BUDGET_LIMIT.labels(team_id, "daily").set(max(0.0, daily_limit_usd))
    BUDGET_UTILIZATION.labels(team_id, "daily").set(max(0.0, daily_utilization))
    BUDGET_LIMIT.labels(team_id, "monthly").set(max(0.0, monthly_limit_usd))
    BUDGET_UTILIZATION.labels(team_id, "monthly").set(max(0.0, monthly_utilization))


def record_rate_limit_rejection(team_id: str, limit_type: str | None) -> None:
    RATE_LIMIT_REJECTIONS.labels(team_id, limit_type or "unknown").inc()


def record_budget_rejection(team_id: str, period: str | None) -> None:
    BUDGET_REJECTIONS.labels(team_id, period or "unknown").inc()


def record_fallback(from_provider: str, to_provider: str, model: str, reason: str) -> None:
    team_id = str(current_trace_attributes().get("gateway.team_id", "provider_attempt"))
    FALLBACKS.labels(team_id, from_provider, to_provider, model, reason).inc()


def record_provider_health(provider: str, model: str, status: str) -> None:
    PROVIDER_HEALTH.labels(provider, model).set(
        {"healthy": 1.0, "degraded": 0.5, "down": 0.0, "unknown": -1.0}.get(status, -1.0)
    )


def record_circuit_state(
    provider: str, model: str, state: str, *, transition: bool = False
) -> None:
    CIRCUIT_STATE.labels(provider, model).set({"closed": 0.0, "open": 1.0, "half_open": 2.0}[state])
    if transition:
        CIRCUIT_TRANSITIONS.labels(provider, model, state).inc()
