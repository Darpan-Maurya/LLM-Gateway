"""OpenAI-compatible public API contract tests."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from tests.conftest import assert_error_shape

pytestmark = pytest.mark.integration


async def test_healthz_is_public_and_reports_status(client: httpx.AsyncClient) -> None:
    response = await client.get("/healthz")

    assert response.status_code == 200, response.text
    payload = response.json()
    assert payload["status"] in {"ok", "healthy", "degraded"}


async def test_root_serves_the_demo_console(client: httpx.AsyncClient) -> None:
    """A deployed gateway needs a human entry point, not a 404 at its root."""
    response = await client.get("/")

    assert response.status_code == 200, response.text
    assert response.headers["content-type"].startswith("text/html")
    body = response.text
    assert "<title>LLM Gateway</title>" in body
    # The console reads /metrics and posts to the public chat route; if either
    # path moves, the page silently stops working.
    assert "/v1/chat/completions" in body
    assert "/metrics" in body


async def test_chat_requires_bearer_auth(
    client: httpx.AsyncClient, completion_payload: dict[str, Any]
) -> None:
    response = await client.post("/v1/chat/completions", json=completion_payload)

    assert response.status_code == 401, response.text
    assert response.headers.get("www-authenticate", "").lower().startswith("bearer")
    assert_error_shape(response.json(), code="invalid_api_key")


async def test_chat_rejects_unknown_bearer_token(
    client: httpx.AsyncClient, completion_payload: dict[str, Any]
) -> None:
    response = await client.post(
        "/v1/chat/completions",
        headers={"Authorization": "Bearer definitely-not-a-team-key"},
        json=completion_payload,
    )

    assert response.status_code == 401, response.text
    assert_error_shape(response.json(), code="invalid_api_key")


async def test_non_streaming_completion_is_openai_shaped(
    client: httpx.AsyncClient,
    product_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    response = await client.post(
        "/v1/chat/completions", headers=product_headers, json=completion_payload
    )

    assert response.status_code == 200, response.text
    payload = response.json()
    assert payload["object"] == "chat.completion"
    assert isinstance(payload["id"], str) and payload["id"]
    assert isinstance(payload["created"], int)
    assert isinstance(payload["model"], str) and payload["model"]
    assert isinstance(payload["choices"], list) and payload["choices"]

    choice = payload["choices"][0]
    assert choice["index"] == 0
    assert choice["message"]["role"] == "assistant"
    assert isinstance(choice["message"]["content"], str)
    assert choice["finish_reason"] is not None

    usage = payload["usage"]
    for field in ("prompt_tokens", "completion_tokens", "total_tokens"):
        assert isinstance(usage[field], int) and usage[field] >= 0
    assert usage["total_tokens"] == usage["prompt_tokens"] + usage["completion_tokens"]
    # These are deliberately response headers so the Phase-5 load probe can
    # distinguish upstream work from gateway overhead without parsing logs.
    assert response.headers["x-gateway-provider"] == "openai"
    assert response.headers["x-gateway-fallback-used"] == "false"
    assert float(response.headers["x-provider-latency-ms"]) >= 0
    assert float(response.headers["x-gateway-overhead-ms"]) >= 0


async def test_disallowed_model_does_not_reach_a_provider(
    client: httpx.AsyncClient,
    product_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    completion_payload["model"] = "provider/model-not-enabled-for-this-team"
    response = await client.post(
        "/v1/chat/completions", headers=product_headers, json=completion_payload
    )

    assert response.status_code == 403, response.text
    assert_error_shape(response.json(), code="model_not_allowed")


async def test_streaming_completion_uses_valid_sse_framing(
    client: httpx.AsyncClient,
    product_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    completion_payload["stream"] = True
    async with client.stream(
        "POST", "/v1/chat/completions", headers=product_headers, json=completion_payload
    ) as response:
        assert response.status_code == 200, await response.aread()
        assert response.headers["content-type"].startswith("text/event-stream")
        lines = [line async for line in response.aiter_lines() if line]

    data_lines = [line.removeprefix("data: ") for line in lines if line.startswith("data: ")]
    assert data_lines, lines
    assert data_lines[-1] == "[DONE]", lines

    chunks = [json.loads(line) for line in data_lines[:-1]]
    assert chunks, lines
    assert {chunk["object"] for chunk in chunks} == {"chat.completion.chunk"}
    assert len({chunk["id"] for chunk in chunks}) == 1
    assert all(isinstance(chunk["choices"], list) for chunk in chunks)


async def test_streaming_completion_preserves_every_provider_character(
    client: httpx.AsyncClient,
    product_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    """The concatenated SSE deltas must equal the non-streaming provider result."""

    prompt = "Preserve this exact punctuation: gateway / limits / fallback / observability."
    payload = {**completion_payload, "messages": [{"role": "user", "content": prompt}]}
    non_stream = await client.post("/v1/chat/completions", headers=product_headers, json=payload)
    assert non_stream.status_code == 200, non_stream.text
    expected = non_stream.json()["choices"][0]["message"]["content"]

    async with client.stream(
        "POST",
        "/v1/chat/completions",
        headers=product_headers,
        json={**payload, "stream": True},
    ) as response:
        assert response.status_code == 200, await response.aread()
        frames = [line.removeprefix("data: ") async for line in response.aiter_lines() if line]

    assert frames[-1] == "[DONE]"
    chunks = [json.loads(frame) for frame in frames[:-1]]
    content = "".join(
        choice["delta"].get("content", "") for chunk in chunks for choice in chunk["choices"]
    )
    assert content == expected
