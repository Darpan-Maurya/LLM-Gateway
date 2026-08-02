"""Phase 1 proof: policy enrichment reaches the selected provider safely."""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from tests.conftest import assert_error_shape

pytestmark = pytest.mark.integration


async def test_route_translation_and_enrichment_reach_primary_adapter(
    app: Any,
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
    product_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    adapter = app.state.gateway.provider_registry.get("openai")
    original_complete = adapter.complete
    observed: dict[str, Any] = {}

    async def capture(request: Any, candidate: Any) -> Any:
        observed["candidate"] = candidate
        observed["messages"] = request.messages
        return await original_complete(request, candidate)

    monkeypatch.setattr(adapter, "complete", capture)
    response = await client.post(
        "/v1/chat/completions", headers=product_headers, json=completion_payload
    )

    assert response.status_code == 200, response.text
    assert observed["candidate"].provider == "openai"
    assert observed["candidate"].model == "gpt-4o-mini"
    system_messages = [
        message.content for message in observed["messages"] if message.role == "system"
    ]
    assert any("Acme's product users" in str(content) for content in system_messages)
    assert any(
        "Do not expose confidential Acme data" in str(content) for content in system_messages
    )


async def test_configurable_content_filter_blocks_before_provider_call(
    app: Any,
    client: httpx.AsyncClient,
    product_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    await app.state.gateway.policy_store.replace_team(
        "product", {"enrichment": {"blocked_terms": ["restricted phrase"]}}
    )
    completion_payload["messages"] = [
        {"role": "user", "content": "Please include a restricted phrase."}
    ]

    response = await client.post(
        "/v1/chat/completions", headers=product_headers, json=completion_payload
    )

    assert response.status_code == 400, response.text
    assert_error_shape(response.json(), code="content_filtered")
