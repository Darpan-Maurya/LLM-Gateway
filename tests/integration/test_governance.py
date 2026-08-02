"""Integration tests for team policy, rate limiting, and budget enforcement."""

from __future__ import annotations

import asyncio
from typing import Any
from uuid import uuid4

import httpx
import pytest
from app.budgets import cost_for_usage
from app.limits import estimate_request_tokens
from app.schemas import ChatCompletionRequest

from tests.conftest import TEST_MODEL, assert_error_shape

pytestmark = pytest.mark.integration


async def _create_team(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    *,
    requests_per_minute: int = 60,
    tokens_per_minute: int = 10_000,
    budget_usd: float = 10.0,
    allowed_models: list[str] | None = None,
    priority: str = "realtime",
) -> tuple[str, str]:
    """Create an isolated team so policy tests never alter seeded demo data."""

    team_id = f"it-{uuid4().hex[:12]}"
    api_key = f"it-key-{uuid4().hex}"
    response = await client.post(
        "/admin/teams",
        headers=admin_headers,
        json={
            "team_id": team_id,
            "name": f"Integration Test {team_id}",
            "api_key": api_key,
            "allowed_models": allowed_models or [TEST_MODEL],
            "priority": priority,
            "rate_limit": {
                "requests_per_minute": requests_per_minute,
                "tokens_per_minute": tokens_per_minute,
            },
            "budget": {"limit_usd": budget_usd, "period": "daily"},
        },
    )
    assert response.status_code == 201, response.text
    payload = response.json()
    assert payload["team_id"] == team_id
    return team_id, api_key


async def test_admin_routes_reject_product_credentials(
    client: httpx.AsyncClient, product_headers: dict[str, str]
) -> None:
    response = await client.get("/admin/teams", headers=product_headers)

    assert response.status_code in {401, 403}, response.text
    assert_error_shape(response.json())


async def test_admin_can_create_inspect_and_hot_update_a_team(
    client: httpx.AsyncClient, admin_headers: dict[str, str]
) -> None:
    team_id, _ = await _create_team(client, admin_headers, requests_per_minute=1, budget_usd=3.0)

    update = await client.patch(
        f"/admin/teams/{team_id}",
        headers=admin_headers,
        json={
            "rate_limit": {"requests_per_minute": 2, "tokens_per_minute": 20_000},
            "budget": {"limit_usd": 4.0, "period": "daily"},
        },
    )
    assert update.status_code == 200, update.text

    status = await client.get(f"/admin/teams/{team_id}/status", headers=admin_headers)
    assert status.status_code == 200, status.text
    payload = status.json()
    assert payload["team_id"] == team_id
    assert payload["rate_limit"]["requests_per_minute"] == 2
    assert payload["rate_limit"]["tokens_per_minute"] == 20_000
    assert payload["budget"]["limit_usd"] == 4.0
    assert payload["budget"]["spent_usd"] >= 0


async def test_rate_limit_is_atomic_under_concurrent_requests(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    _, api_key = await _create_team(
        client,
        admin_headers,
        # A 100-request burst catches race conditions that a small handful of
        # concurrent calls can hide. Keep tokens deliberately generous so this
        # exercises the request bucket, rather than the token bucket.
        requests_per_minute=25,
        tokens_per_minute=200_000,
        budget_usd=10.0,
    )
    headers = {"Authorization": f"Bearer {api_key}"}

    responses = await asyncio.gather(
        *[
            client.post("/v1/chat/completions", headers=headers, json=completion_payload)
            for _ in range(100)
        ]
    )

    assert sum(response.status_code == 200 for response in responses) == 25
    limited = [response for response in responses if response.status_code == 429]
    assert len(limited) == 75, [response.text for response in responses]
    for response in limited:
        assert float(response.headers["retry-after"]) > 0
        assert_error_shape(response.json(), code="rate_limit_exceeded")


async def test_budget_cap_blocks_exactly_at_preflight_boundary_before_provider_execution(
    app: Any,
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    completion_payload: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Reproduce the admission estimate with the same public request. New test
    # teams have no enrichment, so this is the exact value checked before an
    # upstream adapter can run.
    request = ChatCompletionRequest.model_validate(completion_payload)
    input_text = "\n".join(str(message.content) for message in request.messages)
    prompt_tokens = max(1, (len(input_text) + 3) // 4)
    total_tokens = estimate_request_tokens(input_text, request.max_tokens)
    policy = await app.state.gateway.policy_store.get()
    primary = policy.routes[TEST_MODEL].candidates[0]
    price = policy.model_prices_usd_per_million_tokens[primary.model]
    estimated_cost = cost_for_usage(price, prompt_tokens, total_tokens - prompt_tokens)
    assert estimated_cost > 0

    _, blocked_key = await _create_team(
        client,
        admin_headers,
        requests_per_minute=10,
        tokens_per_minute=200_000,
        budget_usd=estimated_cost / 2,
    )
    _, boundary_key = await _create_team(
        client,
        admin_headers,
        requests_per_minute=10,
        tokens_per_minute=200_000,
        budget_usd=estimated_cost,
    )

    provider = app.state.gateway.provider_registry.get(primary.provider)
    original_complete = provider.complete
    calls = 0

    async def track_complete(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return await original_complete(*args, **kwargs)

    monkeypatch.setattr(provider, "complete", track_complete)
    blocked = await client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {blocked_key}"},
        json=completion_payload,
    )
    accepted = await client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {boundary_key}"},
        json=completion_payload,
    )

    assert blocked.status_code == 402, blocked.text
    assert_error_shape(blocked.json(), code="budget_exceeded")
    # Equal-to-cap is valid (the cap is inclusive); only the accepted request
    # may reach the provider, proving the block occurs before side effects.
    assert accepted.status_code == 200, accepted.text
    assert calls == 1
