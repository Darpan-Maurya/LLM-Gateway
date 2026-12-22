"""A reader who leaves in the middle of a stream pays for what was sent, not the worst case."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
from app.config import RouteCandidate
from app.providers.base import ProviderRegistry
from app.providers.testing import DeterministicAdapter
from app.schemas import ChatCompletionRequest
from fastapi import FastAPI

pytestmark = pytest.mark.integration


class EndlessAdapter(DeterministicAdapter):
    stopped = False

    async def stream(
        self, request: ChatCompletionRequest, candidate: RouteCandidate
    ) -> AsyncIterator[str]:
        try:
            while True:
                yield "word "
                await asyncio.sleep(0.001)
        finally:
            self.stopped = True


async def _read_then_leave(app: FastAPI, headers: dict[str, str], frames: int, spec: str) -> None:
    """Speak ASGI directly, because an in-memory client cannot hang up half way."""
    body = json.dumps(
        {"model": "fast", "stream": True, "messages": [{"role": "user", "content": "Go on"}]}
    ).encode()
    left = asyncio.Event()
    received = 0
    asked = False

    async def receive() -> dict[str, Any]:
        nonlocal asked
        if not asked:
            asked = True
            return {"type": "http.request", "body": body, "more_body": False}
        await left.wait()
        return {"type": "http.disconnect"}

    async def send(message: dict[str, Any]) -> None:
        nonlocal received
        if left.is_set() and spec == "2.4":
            raise OSError("the reader has left")
        received += message["type"] == "http.response.body"
        if received == frames:
            left.set()

    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": spec},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": "/v1/chat/completions",
        "raw_path": b"/v1/chat/completions",
        "query_string": b"",
        "root_path": "",
        "server": ("gateway.test", 80),
        "client": ("reader", 1),
        "headers": [
            (b"content-type", b"application/json"),
            (b"content-length", str(len(body)).encode()),
            *((name.lower().encode(), value.encode()) for name, value in headers.items()),
        ],
    }
    try:
        await asyncio.wait_for(app(scope, receive, send), 5)  # type: ignore[arg-type]
    except* OSError:
        pass


# Servers tell an application about a lost client in one of two ways.
@pytest.mark.parametrize("spec", ["2.3", "2.4"])
async def test_leaving_early_settles_the_budget_and_closes_the_books(
    app: FastAPI, client: httpx.AsyncClient, product_headers: dict[str, str], spec: str
) -> None:
    gateway = app.state.gateway
    provider = EndlessAdapter("openai")
    gateway.provider_registry = ProviderRegistry([provider])
    team = (await gateway.policy_store.get()).team("product")

    await _read_then_leave(app, product_headers, frames=12, spec=spec)

    await asyncio.sleep(0.01)
    assert provider.stopped, "nobody is reading, so nothing more should be generated"

    spent = (await gateway.budgets.status(team.id, team.budget))["daily_spent_usd"]
    worst_case = 1024 * 0.6 / 1_000_000
    assert 0 < spent < worst_case / 10

    metrics = (await client.get("/metrics")).text
    abandoned = [
        line
        for line in metrics.splitlines()
        if line.startswith("gateway_requests_total{") and 'outcome="client_disconnected"' in line
    ]
    assert abandoned, "a stream that was cut short still counts as a request"
