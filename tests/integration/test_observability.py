"""Prometheus and operational-health integration tests."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from uuid import uuid4

import app.telemetry as telemetry
import httpx
import pytest
import yaml
from app.providers.base import ProviderError
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

import app.main as main_module

pytestmark = pytest.mark.integration


EXPECTED_METRIC_FAMILIES = {
    "gateway_requests_total",
    "gateway_request_duration_seconds",
    "gateway_provider_requests_total",
    "gateway_provider_request_duration_seconds",
    "gateway_errors_total",
    "gateway_tokens_total",
    "gateway_cost_usd_total",
    "gateway_team_budget_limit_usd",
    "gateway_team_budget_utilization_ratio",
    "gateway_fallbacks_total",
    "gateway_circuit_breaker_state",
    "gateway_circuit_breaker_transitions_total",
    "gateway_provider_health_status",
    "gateway_rate_limit_rejections_total",
    "gateway_budget_rejections_total",
}


def _metric_lines(metrics: str, metric_name: str) -> list[str]:
    return [line for line in metrics.splitlines() if line.startswith(f"{metric_name}{{")]


def _has_metric_line(metrics: str, metric_name: str, **labels: str) -> bool:
    return any(
        all(f'{name}="{value}"' in line for name, value in labels.items())
        for line in _metric_lines(metrics, metric_name)
    )


async def _create_team(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    *,
    requests_per_minute: int = 60,
    budget_usd: float = 10.0,
) -> tuple[str, str]:
    team_id = f"obs-{uuid4().hex[:12]}"
    api_key = f"obs-key-{uuid4().hex}"
    response = await client.post(
        "/admin/teams",
        headers=admin_headers,
        json={
            "team_id": team_id,
            "name": f"Observability {team_id}",
            "api_key": api_key,
            "allowed_models": ["fast"],
            "rate_limit": {
                "requests_per_minute": requests_per_minute,
                "tokens_per_minute": 20_000,
            },
            "budget": {"limit_usd": budget_usd, "period": "daily"},
        },
    )
    assert response.status_code == 201, response.text
    return team_id, api_key


async def test_metrics_exposes_gateway_metric_families(
    client: httpx.AsyncClient,
    product_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    completion = await client.post(
        "/v1/chat/completions", headers=product_headers, json=completion_payload
    )
    assert completion.status_code == 200, completion.text

    response = await client.get("/metrics")
    assert response.status_code == 200, response.text
    assert response.headers["content-type"].startswith("text/plain")

    metrics = response.text
    missing = sorted(metric for metric in EXPECTED_METRIC_FAMILIES if metric not in metrics)
    assert not missing, f"Metrics endpoint is missing: {', '.join(missing)}"
    assert "gateway_requests_total{" in metrics
    assert "gateway_tokens_total{" in metrics
    assert "gateway_cost_usd_total{" in metrics
    assert _has_metric_line(
        metrics,
        "gateway_requests_total",
        team_id="product",
        provider="openai",
        model_requested="fast",
        model_served="gpt-4o-mini",
        priority="realtime",
        outcome="success",
        status_code="200",
    )
    assert _has_metric_line(
        metrics,
        "gateway_provider_requests_total",
        team_id="product",
        provider="openai",
        model="gpt-4o-mini",
        status="success",
    )
    assert _has_metric_line(
        metrics,
        "gateway_tokens_total",
        team_id="product",
        provider="openai",
        model="gpt-4o-mini",
        direction="input",
    )
    assert _has_metric_line(
        metrics,
        "gateway_tokens_total",
        team_id="product",
        provider="openai",
        model="gpt-4o-mini",
        direction="output",
    )
    assert _has_metric_line(
        metrics,
        "gateway_cost_usd_total",
        team_id="product",
        provider="openai",
        model="gpt-4o-mini",
    )
    assert _has_metric_line(
        metrics,
        "gateway_team_budget_utilization_ratio",
        team_id="product",
        period="daily",
    )


async def test_health_and_metrics_do_not_leak_api_keys(
    client: httpx.AsyncClient,
    product_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    completion = await client.post(
        "/v1/chat/completions", headers=product_headers, json=completion_payload
    )
    assert completion.status_code == 200, completion.text

    health = await client.get("/healthz")
    metrics = await client.get("/metrics")
    assert "demo-product-key" not in health.text
    assert "demo-product-key" not in metrics.text
    assert "demo-admin-key" not in metrics.text


async def test_rejection_metrics_include_the_affected_team(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    limited_team, limited_key = await _create_team(client, admin_headers, requests_per_minute=1)
    headers = {"Authorization": f"Bearer {limited_key}"}
    first = await client.post("/v1/chat/completions", headers=headers, json=completion_payload)
    second = await client.post("/v1/chat/completions", headers=headers, json=completion_payload)
    assert first.status_code == 200, first.text
    assert second.status_code == 429, second.text

    budget_team, budget_key = await _create_team(client, admin_headers, budget_usd=0.000001)
    budget_response = await client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {budget_key}"},
        json=completion_payload,
    )
    assert budget_response.status_code == 402, budget_response.text

    metrics = (await client.get("/metrics")).text
    assert _has_metric_line(
        metrics,
        "gateway_rate_limit_rejections_total",
        team_id=limited_team,
        limit_type="requests",
    )
    assert _has_metric_line(
        metrics,
        "gateway_budget_rejections_total",
        team_id=budget_team,
        period="daily",
    )
    assert _has_metric_line(
        metrics,
        "gateway_requests_total",
        team_id=limited_team,
        outcome="rate_limited",
        status_code="429",
    )
    assert _has_metric_line(
        metrics,
        "gateway_requests_total",
        team_id=budget_team,
        outcome="budget_exceeded",
        status_code="402",
    )


async def test_stream_delivery_records_metrics_after_the_final_sse_frame(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    team_id, api_key = await _create_team(client, admin_headers)
    stream_payload = {**completion_payload, "stream": True}
    async with client.stream(
        "POST",
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key}"},
        json=stream_payload,
    ) as response:
        assert response.status_code == 200, await response.aread()
        body = await response.aread()
    assert b"[DONE]" in body

    metrics = (await client.get("/metrics")).text
    assert _has_metric_line(
        metrics,
        "gateway_requests_total",
        team_id=team_id,
        provider="openai",
        model_requested="fast",
        model_served="gpt-4o-mini",
        outcome="success",
        status_code="200",
    )
    assert _has_metric_line(
        metrics,
        "gateway_tokens_total",
        team_id=team_id,
        provider="openai",
        model="gpt-4o-mini",
        direction="output",
    )
    assert _has_metric_line(
        metrics,
        "gateway_cost_usd_total",
        team_id=team_id,
        provider="openai",
        model="gpt-4o-mini",
    )


async def test_fallback_health_and_circuit_metrics_are_recorded(
    app: Any,
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    product_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    app.state.settings.circuit_failure_threshold = 2
    app.state.settings.retry_base_delay_seconds = 0.001
    primary = app.state.gateway.provider_registry.get("openai")

    async def unavailable(*_: Any, **__: Any) -> Any:
        raise ProviderError("simulated timeout", "openai", 503, True, "timeout")

    monkeypatch.setattr(primary, "complete", unavailable)
    response = await client.post(
        "/v1/chat/completions", headers=product_headers, json=completion_payload
    )
    assert response.status_code == 200, response.text
    assert response.json()["gateway"]["fallback_used"] is True

    metrics = (await client.get("/metrics")).text
    assert _has_metric_line(
        metrics,
        "gateway_provider_requests_total",
        team_id="product",
        provider="openai",
        model="gpt-4o-mini",
        status="error",
    )
    assert _has_metric_line(
        metrics,
        "gateway_errors_total",
        team_id="product",
        provider="openai",
        model="gpt-4o-mini",
        error_type="timeout",
    )
    assert _has_metric_line(
        metrics,
        "gateway_fallbacks_total",
        team_id="product",
        from_provider="openai",
        to_provider="anthropic",
        model="claude-3-5-haiku-latest",
    )
    assert _has_metric_line(
        metrics,
        "gateway_circuit_breaker_state",
        provider="openai",
        model="gpt-4o-mini",
    )
    assert _has_metric_line(
        metrics,
        "gateway_circuit_breaker_transitions_total",
        provider="openai",
        model="gpt-4o-mini",
        to_state="open",
    )
    assert _has_metric_line(
        metrics,
        "gateway_provider_health_status",
        provider="openai",
        model="gpt-4o-mini",
    )


async def test_traces_cover_the_complete_gateway_path(
    app: Any,
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    product_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    test_tracer = provider.get_tracer("phase4-observability-test")
    monkeypatch.setattr(telemetry, "tracer", lambda: test_tracer)
    monkeypatch.setattr(main_module, "tracer", lambda: test_tracer)

    response = await client.post(
        "/v1/chat/completions", headers=product_headers, json=completion_payload
    )
    assert response.status_code == 200, response.text
    assert response.headers.get("x-trace-id")

    spans = exporter.get_finished_spans()
    expected_names = {
        "gateway.request",
        "gateway.authenticate",
        "gateway.rate_limit",
        "gateway.budget_check",
        "gateway.provider_selection",
        "gateway.llm_api_call",
        "gateway.response_processing",
        "gateway.response_delivery",
    }
    span_names = {span.name for span in spans}
    assert expected_names <= span_names

    root = next(span for span in spans if span.name == "gateway.request")
    assert root.attributes["gateway.team_id"] == "product"
    assert root.attributes["llm.request.model"] == "fast"
    assert root.attributes["llm.response.model"] == "gpt-4o-mini"
    assert root.attributes["gen_ai.system"] == "openai"
    assert root.attributes["gen_ai.usage.input_tokens"] > 0
    assert root.attributes["gen_ai.usage.output_tokens"] > 0
    assert root.attributes["gateway.cost_usd"] >= 0
    assert root.attributes["gateway.latency_ms"] >= 0

    required_attributes = {
        "gateway.team_id",
        "llm.request.model",
        "llm.response.model",
        "gen_ai.usage.input_tokens",
        "gen_ai.usage.output_tokens",
        "gateway.cost_usd",
        "gateway.latency_ms",
    }
    for span in spans:
        if span.name in expected_names:
            assert required_attributes <= set(span.attributes), span.name
    trace_text = "\n".join(str(value) for span in spans for value in span.attributes.values())
    assert "demo-product-key" not in trace_text
    assert "Reply with one concise greeting." not in trace_text


def test_observability_assets_cover_dashboards_alerts_and_slack_routing() -> None:
    root = Path(__file__).resolve().parents[2]
    dashboards = {
        path.stem: json.loads(path.read_text())
        for path in (root / "grafana" / "dashboards").glob("*.json")
    }
    assert set(dashboards) == {"operations", "business", "performance"}
    assert dashboards["operations"]["title"] == "LLM Gateway / Operations"
    assert dashboards["business"]["title"] == "LLM Gateway / Business"
    assert dashboards["performance"]["title"] == "LLM Gateway / Performance"

    operation_queries = json.dumps(dashboards["operations"])
    business_queries = json.dumps(dashboards["business"])
    performance_queries = json.dumps(dashboards["performance"])
    for query in (
        "gateway_provider_health_status",
        "gateway:provider_error_ratio5m",
        "gateway_fallbacks_total",
        "gateway_circuit_breaker_state",
    ):
        assert query in operation_queries
    for query in (
        "gateway_cost_usd_total",
        "gateway_team_budget_utilization_ratio",
        "gateway_tokens_total",
    ):
        assert query in business_queries
    for query in (
        "histogram_quantile(0.50, sum by (le, provider, model_served)",
        "histogram_quantile(0.95, sum by (le, provider, model_served)",
        "histogram_quantile(0.99, sum by (le, provider, model_served)",
        "gateway_tokens_total",
        "gateway_cache_hits_total",
    ):
        assert query in performance_queries

    alert_rules = yaml.safe_load((root / "prometheus" / "rules" / "gateway-alerts.yml").read_text())
    rules = {rule["alert"]: rule for group in alert_rules["groups"] for rule in group["rules"]}
    for alert_name in (
        "ProviderHighErrorRate",
        "TeamBudgetApproachingCap",
        "ProviderP99LatencySlaBreached",
        "CircuitBreakerOpen",
    ):
        assert alert_name in rules
        assert "affected_teams" in rules[alert_name]["annotations"]
        assert "auto_fallback_status" in rules[alert_name]["annotations"]

    slack_config = yaml.safe_load((root / "prometheus" / "alertmanager.slack.yml").read_text())
    slack = slack_config["receivers"][0]["slack_configs"][0]
    assert slack["api_url_file"] == "/etc/alertmanager/secrets/slack_webhook_url"
    assert "Teams affected" in slack["text"]
    assert "Auto-fallback" in slack["text"]
    assert (root / "infra" / "compose.slack.yml").is_file()
