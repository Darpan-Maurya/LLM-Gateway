"""Integration tests for team policy, rate limiting, and budget enforcement."""

from __future__ import annotations

import asyncio
from typing import Any
from uuid import uuid4

import httpx
import pytest

from tests.conftest import TEST_MODEL, assert_error_shape


pytestmark = pytest.mark.integration


async def _create_team(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    *,
    requests_per_minute: int = 60,
    tokens_per_minute: int = 10_000,
    budget_usd: float = 10.0,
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
            "allowed_models": [TEST_MODEL],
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
    team_id, _ = await _create_team(
        client, admin_headers, requests_per_minute=1, budget_usd=3.0
    )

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
        requests_per_minute=2,
        tokens_per_minute=10_000,
        budget_usd=10.0,
    )
    headers = {"Authorization": f"Bearer {api_key}"}

    responses = await asyncio.gather(
        *[
            client.post("/v1/chat/completions", headers=headers, json=completion_payload)
            for _ in range(5)
        ]
    )

    assert sum(response.status_code == 200 for response in responses) == 2
    limited = [response for response in responses if response.status_code == 429]
    assert len(limited) == 3, [response.text for response in responses]
    for response in limited:
        assert float(response.headers["retry-after"]) > 0
        assert_error_shape(response.json(), code="rate_limit_exceeded")


async def test_exhausted_budget_blocks_before_provider_execution(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    _, api_key = await _create_team(
        client,
        admin_headers,
        requests_per_minute=10,
        # Deliberately below the cost of the deterministic mock completion,
        # while still satisfying production policy validation (> 0).
        budget_usd=0.000001,
    )
    headers = {"Authorization": f"Bearer {api_key}"}
    first_response = await client.post(
        "/v1/chat/completions",
        headers=headers,
        json=completion_payload,
    )
    # A gateway may reject from a preflight estimate, or account actual output
    # cost after the first request. Both paths must produce a budget block.
    response = (
        first_response
        if first_response.status_code == 402
        else await client.post(
            "/v1/chat/completions",
            headers=headers,
            json=completion_payload,
        )
    )

    assert response.status_code == 402, response.text
    assert_error_shape(response.json(), code="budget_exceeded")
