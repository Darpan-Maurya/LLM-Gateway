"""Opt-in end-to-end failover and circuit-breaker tests.

Run only against the local deterministic mock provider:

    GATEWAY_RUN_LIVE_RESILIENCE=1 \
    GATEWAY_LIVE_URL=http://127.0.0.1:8000 \
    GATEWAY_MOCK_CONTROL_URL=http://127.0.0.1:8001 \
    pytest -q tests/live/test_resilience.py
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
import pytest_asyncio


LIVE_URL = os.getenv("GATEWAY_LIVE_URL", "http://127.0.0.1:8000")
MOCK_CONTROL_URL = os.getenv("GATEWAY_MOCK_CONTROL_URL", "http://127.0.0.1:8001")
PRODUCT_API_KEY = os.getenv("GATEWAY_TEST_PRODUCT_KEY", "demo-product-key")
ADMIN_API_KEY = os.getenv("GATEWAY_TEST_ADMIN_KEY", "demo-admin-key")
RUN_LIVE = os.getenv("GATEWAY_RUN_LIVE_RESILIENCE") == "1"
CIRCUIT_THRESHOLD = int(os.getenv("GATEWAY_LIVE_CIRCUIT_FAILURE_THRESHOLD", "5"))
CIRCUIT_COOLDOWN_SECONDS = float(
    os.getenv("GATEWAY_LIVE_CIRCUIT_COOLDOWN_SECONDS", "20")
)


pytestmark = [
    pytest.mark.integration,
    pytest.mark.resilience,
    pytest.mark.skipif(
        not RUN_LIVE,
        reason=(
            "Live resilience tests are opt-in. Set GATEWAY_RUN_LIVE_RESILIENCE=1 "
            "against the local Compose mock provider."
        ),
    ),
]


@pytest_asyncio.fixture
async def clients() -> AsyncIterator[tuple[httpx.AsyncClient, httpx.AsyncClient]]:
    async with (
        httpx.AsyncClient(base_url=LIVE_URL, timeout=30.0) as gateway,
        httpx.AsyncClient(base_url=MOCK_CONTROL_URL, timeout=10.0) as mock_control,
    ):
        reset = await mock_control.post("/__control/reset")
        assert reset.status_code < 300, reset.text
        try:
            yield gateway, mock_control
        finally:
            reset = await mock_control.post("/__control/reset")
            assert reset.status_code < 300, reset.text


def _chat_payload() -> dict[str, Any]:
    return {
        "model": "fast",
        "messages": [{"role": "user", "content": "Return one word: resilient."}],
        "temperature": 0,
    }


async def _make_openai_unavailable(mock_control: httpx.AsyncClient) -> None:
    response = await mock_control.post(
        "/__control/providers/openai",
        json={"failure_mode": "http_error", "failure_status": 503},
    )
    assert response.status_code < 300, response.text


def _provider_status(payload: Any, provider: str) -> dict[str, Any]:
    """Normalize either a list or map-shaped admin provider response."""

    candidates: Any = payload.get("providers", payload) if isinstance(payload, dict) else payload
    if isinstance(candidates, dict):
        record = candidates.get(provider)
        if isinstance(record, dict):
            return record
    if isinstance(candidates, list):
        for record in candidates:
            if isinstance(record, dict) and record.get("provider") == provider:
                return record
    raise AssertionError(f"Could not find provider {provider!r} in admin response: {payload!r}")


async def _openai_circuit_state(gateway: httpx.AsyncClient) -> str:
    response = await gateway.get(
        "/admin/providers", headers={"Authorization": f"Bearer {ADMIN_API_KEY}"}
    )
    assert response.status_code == 200, response.text
    record = _provider_status(response.json(), "openai")
    state = record.get("circuit_state") or record.get("circuit_breaker_state")
    assert isinstance(state, str), record
    return state.lower()


async def test_retryable_primary_outage_uses_fallback(
    clients: tuple[httpx.AsyncClient, httpx.AsyncClient],
) -> None:
    gateway, mock_control = clients
    await _make_openai_unavailable(mock_control)

    response = await gateway.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {PRODUCT_API_KEY}"},
        json=_chat_payload(),
    )

    assert response.status_code == 200, response.text
    payload = response.json()
    assert payload["gateway"]["fallback_used"] is True
    assert payload["gateway"]["provider"] in {"anthropic", "ollama"}


async def test_circuit_opens_then_recovers_after_primary_outage(
    clients: tuple[httpx.AsyncClient, httpx.AsyncClient],
) -> None:
    gateway, mock_control = clients
    await _make_openai_unavailable(mock_control)
    headers = {"Authorization": f"Bearer {PRODUCT_API_KEY}"}

    for _ in range(CIRCUIT_THRESHOLD):
        response = await gateway.post("/v1/chat/completions", headers=headers, json=_chat_payload())
        assert response.status_code == 200, response.text

    assert await _openai_circuit_state(gateway) == "open"

    reset = await mock_control.post("/__control/reset")
    assert reset.status_code < 300, reset.text

    deadline = asyncio.get_running_loop().time() + CIRCUIT_COOLDOWN_SECONDS + 10
    while asyncio.get_running_loop().time() < deadline:
        response = await gateway.post("/v1/chat/completions", headers=headers, json=_chat_payload())
        assert response.status_code == 200, response.text
        if await _openai_circuit_state(gateway) == "closed":
            break
        await asyncio.sleep(0.5)
    else:
        pytest.fail("OpenAI circuit did not close after a healthy half-open probe.")
