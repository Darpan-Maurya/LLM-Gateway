"""Prometheus and operational-health integration tests."""

from __future__ import annotations

from typing import Any

import httpx
import pytest


pytestmark = pytest.mark.integration


EXPECTED_METRIC_FAMILIES = {
    "gateway_requests_total",
    "gateway_request_duration_seconds",
    "gateway_provider_requests_total",
    "gateway_provider_request_duration_seconds",
    "gateway_tokens_total",
    "gateway_cost_usd_total",
    "gateway_team_budget_limit_usd",
    "gateway_team_budget_utilization_ratio",
    "gateway_fallbacks_total",
    "gateway_circuit_breaker_state",
    "gateway_rate_limit_rejections_total",
}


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
