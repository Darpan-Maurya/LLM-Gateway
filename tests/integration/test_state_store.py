"""What callers and operators see when the shared rate-limit store is down."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import app.limits as limits
import httpx
import pytest
from app.config import BudgetPolicy, RateLimitPolicy, TeamPolicy
from app.limits import InMemoryTokenBucketLimiter
from app.providers.base import ProviderRegistry
from app.providers.testing import DeterministicAdapter
from app.settings import Settings

from app.main import create_app
from tests.conftest import assert_error_shape

pytestmark = pytest.mark.integration

# Nothing listens on port 1, so connecting fails at once, like a deleted database.
DEAD_REDIS = "redis://127.0.0.1:1/0"


@asynccontextmanager
async def _gateway(*, redis_required: bool) -> AsyncIterator[httpx.AsyncClient]:
    app = create_app(
        Settings(
            _env_file=None,
            redis_url=DEAD_REDIS,
            redis_required=redis_required,
            disable_background_healthcheck=True,
        ),
        providers=ProviderRegistry(
            [DeterministicAdapter(name) for name in ("openai", "anthropic", "ollama")]
        ),
    )
    async with app.router.lifespan_context(app):
        # A real server turns an unhandled exception into a bare 500.
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://gateway.test") as client:
            yield client


async def test_a_required_store_that_is_down_is_reported_as_such(
    product_headers: dict[str, str], completion_payload: dict[str, Any]
) -> None:
    async with _gateway(redis_required=True) as client:
        assert (await client.get("/healthz")).json()["status"] == "healthy"
        response = await client.post(
            "/v1/chat/completions", headers=product_headers, json=completion_payload
        )
        assert response.status_code == 503, response.text
        assert_error_shape(response.json(), code="state_store_unavailable")

        health = await client.get("/healthz")
        assert health.status_code == 200, "a restart would not bring the store back"
        assert health.json()["status"] == "degraded"
        assert health.json()["state_store"] == "unavailable"


async def test_an_optional_store_that_is_down_does_not_stop_traffic(
    product_headers: dict[str, str], completion_payload: dict[str, Any]
) -> None:
    async with _gateway(redis_required=False) as client:
        response = await client.post(
            "/v1/chat/completions", headers=product_headers, json=completion_payload
        )
        assert response.status_code == 200, response.text
        health = (await client.get("/healthz")).json()
        assert (health["status"], health["state_store"]) == ("degraded", "memory_fallback")


async def test_remaining_quota_is_reported_as_of_now(monkeypatch: pytest.MonkeyPatch) -> None:
    team = TeamPolicy(
        id="quota",
        name="Quota",
        api_key="quota-key",
        allowed_models=["fast"],
        rate_limit=RateLimitPolicy(requests_per_minute=60, tokens_per_minute=6_000),
        budget=BudgetPolicy(daily_usd=1, monthly_usd=1),
    )
    now = 1_000.0
    monkeypatch.setattr(limits.time, "monotonic", lambda: now)
    limiter = InMemoryTokenBucketLimiter()
    for _ in range(60):
        assert (await limiter.check(team, 100)).allowed
    assert (await limiter.status(team))["requests_remaining"] == 0

    now += 10  # Ten seconds refill ten requests and a thousand tokens.
    status = await limiter.status(team)
    assert (status["requests_remaining"], status["tokens_remaining"]) == (10, 1_000)
