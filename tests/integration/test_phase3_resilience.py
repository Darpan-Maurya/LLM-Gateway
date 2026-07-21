"""Phase 3 proof for retries, health history, fallback, and recovery."""

from __future__ import annotations

import asyncio
from typing import Any

import httpx
import pytest
from app.providers.base import ProviderError
from app.resilience import CircuitBreaker

pytestmark = [pytest.mark.integration, pytest.mark.resilience]


def _provider_record(payload: dict[str, Any], provider: str, model: str) -> dict[str, Any]:
    for item in payload["providers"]:
        if item["provider"] == provider and item["model"] == model:
            return item
    raise AssertionError(f"Missing {provider}/{model}: {payload}")


async def test_retryable_error_retries_three_times_then_falls_back(
    app: Any,
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    product_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    app.state.settings.retry_base_delay_seconds = 0.001
    primary = app.state.gateway.provider_registry.get("openai")
    attempts = 0

    async def unavailable(*_: Any, **__: Any) -> Any:
        nonlocal attempts
        attempts += 1
        raise ProviderError("transient outage", "openai", 503, retryable=True)

    monkeypatch.setattr(primary, "complete", unavailable)
    response = await client.post(
        "/v1/chat/completions", headers=product_headers, json=completion_payload
    )

    assert response.status_code == 200, response.text
    assert attempts == app.state.settings.retry_attempts
    assert response.json()["gateway"]["fallback_used"] is True


async def test_non_retryable_error_is_not_retried_or_fallen_back(
    app: Any,
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    product_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    primary = app.state.gateway.provider_registry.get("openai")
    fallback = app.state.gateway.provider_registry.get("anthropic")
    primary_attempts = 0
    fallback_attempts = 0
    original_fallback = fallback.complete

    async def denied(*_: Any, **__: Any) -> Any:
        nonlocal primary_attempts
        primary_attempts += 1
        raise ProviderError("upstream auth denied", "openai", 401, retryable=False)

    async def track_fallback(*args: Any, **kwargs: Any) -> Any:
        nonlocal fallback_attempts
        fallback_attempts += 1
        return await original_fallback(*args, **kwargs)

    monkeypatch.setattr(primary, "complete", denied)
    monkeypatch.setattr(fallback, "complete", track_fallback)
    response = await client.post(
        "/v1/chat/completions", headers=product_headers, json=completion_payload
    )

    assert response.status_code == 502, response.text
    assert primary_attempts == 1
    assert fallback_attempts == 0


async def test_health_monitor_marks_down_preserves_history_and_skips_primary(
    app: Any,
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    product_headers: dict[str, str],
    admin_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    app.state.settings.health_failure_threshold = 2
    primary = app.state.gateway.provider_registry.get("openai")

    async def unhealthy(*_: Any) -> bool:
        return False

    async def should_not_run(*_: Any, **__: Any) -> Any:
        raise AssertionError("known-down primary must be bypassed")

    monkeypatch.setattr(primary, "health", unhealthy)
    monkeypatch.setattr(primary, "complete", should_not_run)
    await app.state.gateway.check_provider_health()

    degraded = await client.get("/admin/providers", headers=admin_headers)
    assert degraded.status_code == 200, degraded.text
    record = _provider_record(degraded.json(), "openai", "gpt-4o-mini")
    assert record["health_status"] == "degraded"

    response = await client.post(
        "/v1/chat/completions", headers=product_headers, json=completion_payload
    )
    assert response.status_code == 200, response.text
    assert response.json()["gateway"]["provider"] in {"anthropic", "ollama"}
    assert response.json()["gateway"]["fallback_used"] is True

    await app.state.gateway.check_provider_health()
    status = await client.get("/admin/providers", headers=admin_headers)
    assert status.status_code == 200, status.text
    record = _provider_record(status.json(), "openai", "gpt-4o-mini")
    assert record["health_status"] == "down"
    assert record["p99_latency_ms"] is not None
    assert record["error_rate"] == 1.0

    history = await client.get("/admin/providers/openai/gpt-4o-mini/history", headers=admin_headers)
    assert history.status_code == 200, history.text
    assert len(history.json()["history"]) >= 2
    assert all(entry["status"] in {"degraded", "down"} for entry in history.json()["history"][:2])


async def test_half_open_probe_recovers_open_circuit(
    app: Any,
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    product_headers: dict[str, str],
    admin_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    app.state.settings.circuit_failure_threshold = 2
    app.state.settings.circuit_cooldown_seconds = 0.01
    app.state.settings.retry_base_delay_seconds = 0.001
    app.state.settings.health_failure_threshold = 99
    primary = app.state.gateway.provider_registry.get("openai")
    original_complete = primary.complete

    async def unavailable(*_: Any, **__: Any) -> Any:
        raise ProviderError("simulated outage", "openai", 503, retryable=True)

    monkeypatch.setattr(primary, "complete", unavailable)
    failed_over = await client.post(
        "/v1/chat/completions", headers=product_headers, json=completion_payload
    )
    assert failed_over.status_code == 200, failed_over.text

    opened = await client.get("/admin/providers", headers=admin_headers)
    assert _provider_record(opened.json(), "openai", "gpt-4o-mini")["circuit_state"] == "open"

    monkeypatch.setattr(primary, "complete", original_complete)
    await asyncio.sleep(0.02)
    recovered = await client.post(
        "/v1/chat/completions", headers=product_headers, json=completion_payload
    )
    assert recovered.status_code == 200, recovered.text
    assert recovered.json()["gateway"]["provider"] == "openai"
    assert recovered.json()["gateway"]["fallback_used"] is False

    closed = await client.get("/admin/providers", headers=admin_headers)
    assert _provider_record(closed.json(), "openai", "gpt-4o-mini")["circuit_state"] == "closed"


async def test_half_open_allows_exactly_one_probe() -> None:
    circuit = CircuitBreaker("provider", "model", 1, 30, 0)
    await circuit.failure()
    await asyncio.sleep(0)
    allowed = await asyncio.gather(circuit.allow(), circuit.allow(), circuit.allow())
    assert allowed.count(True) == 1
    assert (await circuit.snapshot()).state == "half_open"
