"""In-process fallback and circuit-breaker integration tests."""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from app.providers.base import ProviderError


pytestmark = [pytest.mark.integration, pytest.mark.resilience]


def _openai_record(payload: Any) -> dict[str, Any]:
    providers: Any = payload.get("providers", payload) if isinstance(payload, dict) else payload
    if isinstance(providers, dict):
        record = providers.get("openai")
        if isinstance(record, dict):
            return record
    if isinstance(providers, list):
        for record in providers:
            if isinstance(record, dict) and record.get("provider") == "openai":
                return record
    raise AssertionError(f"OpenAI state missing from provider status: {payload!r}")


async def test_retryable_primary_error_falls_back_to_next_healthy_provider(
    app: Any,
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    product_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    primary = app.state.gateway.provider_registry.get("openai")
    attempts = 0

    async def unavailable(*_: Any, **__: Any) -> Any:
        nonlocal attempts
        attempts += 1
        raise ProviderError(
            message="simulated upstream outage",
            provider="openai",
            status_code=503,
            retryable=True,
        )

    monkeypatch.setattr(primary, "complete", unavailable)
    response = await client.post(
        "/v1/chat/completions", headers=product_headers, json=completion_payload
    )

    assert response.status_code == 200, response.text
    payload = response.json()
    assert attempts >= 1
    assert payload["gateway"]["fallback_used"] is True
    assert payload["gateway"]["provider"] in {"anthropic", "ollama"}


async def test_repeated_retryable_failures_open_the_primary_circuit(
    app: Any,
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    product_headers: dict[str, str],
    admin_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    primary = app.state.gateway.provider_registry.get("openai")

    async def unavailable(*_: Any, **__: Any) -> Any:
        raise ProviderError(
            message="simulated persistent upstream outage",
            provider="openai",
            status_code=503,
            retryable=True,
        )

    monkeypatch.setattr(primary, "complete", unavailable)
    # The default threshold is five upstream failures. Retrying may open the
    # circuit sooner; five gateway requests guarantees enough observations
    # without relying on a private circuit-breaker implementation detail.
    for _ in range(5):
        response = await client.post(
            "/v1/chat/completions", headers=product_headers, json=completion_payload
        )
        assert response.status_code == 200, response.text

    status = await client.get("/admin/providers", headers=admin_headers)
    assert status.status_code == 200, status.text
    record = _openai_record(status.json())
    state = record.get("circuit_state") or record.get("circuit_breaker_state")
    assert isinstance(state, str), record
    assert state.lower() == "open"
