"""The public demo: private gateways that visitors can break without consequence."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from typing import Any

import app.sandbox as sandbox_module
import httpx
import pytest
import pytest_asyncio
from app.settings import Settings

from app.main import create_app
from tests.conftest import assert_error_shape

pytestmark = pytest.mark.integration

REALTIME = {"Authorization": "Bearer demo-realtime-key"}
BATCH = {"Authorization": "Bearer demo-batch-key"}
ADMIN = {"Authorization": "Bearer demo-admin-key"}


@pytest.fixture(autouse=True)
def quick_providers(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sandbox_module, "FAILURE_SECONDS", 0.001)
    monkeypatch.setattr(
        sandbox_module, "ANSWER_SECONDS", {"openai": 0.01, "anthropic": 0.01, "ollama": 0.01}
    )
    monkeypatch.setitem(sandbox_module.RUNTIME, "retry_base_delay_seconds", 0.001)


@pytest_asyncio.fixture
async def demo() -> AsyncIterator[httpx.AsyncClient]:
    app = create_app(
        Settings(
            _env_file=None,
            sandbox_enabled=True,
            sandbox_max=3,
            cors_origins="https://demo.example",
            site_url="https://demo.example",
        ),
        testing=True,
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://gateway.test") as client:
            client.app = app  # type: ignore[attr-defined]
            yield client


async def _start(client: httpx.AsyncClient, **providers: str) -> str:
    response = await client.post("/sandbox", json={"providers": providers})
    assert response.status_code == 201, response.text
    return f"/sandbox/{response.json()['id']}"


async def _ask(
    client: httpx.AsyncClient,
    base: str,
    headers: dict[str, str] = REALTIME,
    model: str = "fast",
    text: str = "Where is my order?",
) -> httpx.Response:
    return await client.post(
        f"{base}/v1/chat/completions",
        headers=headers,
        json={"model": model, "messages": [{"role": "user", "content": text}]},
    )


async def test_breaking_one_sandbox_leaves_everyone_else_alone(
    demo: httpx.AsyncClient, product_headers: dict[str, str]
) -> None:
    broken, healthy = await _start(demo), await _start(demo)
    response = await demo.put(f"{broken}/providers/openai", json={"mode": "down"})
    assert response.json()["state"]["providers"]["openai"] == "down"

    failed_over = await _ask(demo, broken)
    assert failed_over.status_code == 200, failed_over.text
    assert failed_over.headers["x-gateway-provider"] == "anthropic"
    assert failed_over.headers["x-gateway-fallback-used"] == "true"

    assert (await _ask(demo, healthy)).headers["x-gateway-provider"] == "openai"
    service = await _ask(demo, "", product_headers)
    assert service.headers["x-gateway-provider"] == "openai"


async def test_a_trace_tells_the_whole_story_of_a_failover(demo: httpx.AsyncClient) -> None:
    base = await _start(demo, openai="down")
    response = await _ask(demo, base, text="A prompt that must stay private")

    feed = (await demo.get(f"{base}/events")).json()
    (request,) = feed["requests"]
    assert request["trace_id"] == response.headers["x-trace-id"]

    calls = [span for span in request["spans"] if span["name"] == "gateway.llm_api_call"]
    assert [
        (call["attributes"]["gateway.provider"], call["attributes"]["gateway.retry_attempt"])
        for call in calls
    ] == [("openai", 1), ("openai", 2), ("openai", 3), ("anthropic", 1)]
    assert [call["error"] for call in calls] == [True, True, True, False]
    assert all("gateway.queue_wait_ms" in call["attributes"] for call in calls)

    routing = next(s for s in request["spans"] if s["name"] == "gateway.provider_selection")
    assert [(event["name"], list(event["attributes"].values())) for event in routing["events"]] == [
        ("gateway.circuit_transition", ["openai", "gpt-4o-mini", "open"]),
        ("gateway.fallback", ["openai", "anthropic", "upstream_http_error"]),
    ]
    openai = feed["state"]["routes"][0]
    assert (openai["circuit"], openai["recent_failures"]) == ("open", 3)
    assert 0 < openai["retry_in_seconds"] <= 8

    assert "must stay private" not in json.dumps(feed)
    assert "demo-realtime-key" not in json.dumps(feed)


async def test_flaky_provider_is_saved_by_a_retry_until_its_circuit_opens(
    demo: httpx.AsyncClient,
) -> None:
    base = await _start(demo, openai="flaky")
    served = [(await _ask(demo, base)).headers["x-gateway-provider"] for _ in range(3)]
    # Three failures inside the window open the circuit, even though every one of
    # them was followed by a success.
    assert served == ["openai", "openai", "anthropic"]


async def test_limits_and_budgets_hold_under_a_rush(demo: httpx.AsyncClient) -> None:
    base = await _start(demo)
    burst = await asyncio.gather(*(_ask(demo, base, BATCH) for _ in range(24)))
    # Twenty a minute, less the fifth that batch teams leave free for realtime.
    assert [response.status_code for response in burst] == [200] * 16 + [429] * 8
    assert int(burst[-1].headers["retry-after"]) > 0

    expensive = await asyncio.gather(*(_ask(demo, base, model="premium") for _ in range(10)))
    # Each reserves its worst case before it may leave, and only six fit.
    assert [response.status_code for response in expensive] == [200] * 6 + [402] * 4

    spent = (await demo.get(f"{base}/events")).json()["state"]["teams"]["chat-app"]
    assert 0 < spent["spent_usd"] < 0.01 < spent["budget_usd"]


async def test_the_policy_refuses_before_a_provider_is_called(demo: httpx.AsyncClient) -> None:
    base = await _start(demo)
    refused = await _ask(demo, base, text="What is project falcon?")
    assert refused.status_code == 400
    assert_error_shape(refused.json(), code="content_filtered")
    assert (await _ask(demo, base, {"Authorization": "Bearer guess"})).status_code == 401
    assert (await _ask(demo, base, BATCH, model="premium")).status_code == 403

    requests = (await demo.get(f"{base}/events")).json()["requests"]
    names = {span["name"] for request in requests for span in request["spans"]}
    assert len(requests) == 3 and "gateway.llm_api_call" not in names


async def test_sandbox_traffic_stays_out_of_the_service_metrics(demo: httpx.AsyncClient) -> None:
    base = await _start(demo, openai="down")
    service_before = (await demo.get("/metrics")).text
    await _ask(demo, base)

    own = (await demo.get(f"{base}/metrics")).text
    assert "gateway_requests_total{" in own and 'team_id="chat-app"' in own
    assert 'gateway_circuit_breaker_state{model="gpt-4o-mini",provider="openai"} 1.0' in own

    def gateway_lines(text: str) -> list[str]:
        return [line for line in text.splitlines() if line.startswith("gateway_")]

    assert gateway_lines((await demo.get("/metrics")).text) == gateway_lines(service_before)


async def test_a_sandbox_never_reaches_the_deployments_providers(
    demo: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def spend_real_money(*_: Any, **__: Any) -> Any:
        raise AssertionError("a sandbox called a configured provider")

    registry = demo.app.state.gateway.provider_registry  # type: ignore[attr-defined]
    for name in registry.names:
        monkeypatch.setattr(registry.get(name), "complete", spend_real_money)
    response = await _ask(demo, await _start(demo))
    assert response.status_code == 200
    assert "no model was called" in response.json()["choices"][0]["message"]["content"]


async def test_a_sandbox_is_the_whole_gateway(demo: httpx.AsyncClient) -> None:
    """Streaming, the admin API and the docs all work under the private address."""
    base = await _start(demo)
    async with demo.stream(
        "POST",
        f"{base}/v1/chat/completions",
        headers=REALTIME,
        json={"model": "fast", "stream": True, "messages": [{"role": "user", "content": "Hi"}]},
    ) as stream:
        frames = [line async for line in stream.aiter_lines() if line]
    assert frames[-1] == "data: [DONE]" and len(frames) > 5

    tightened = await demo.patch(
        f"{base}/admin/teams/chat-app",
        headers=ADMIN,
        json={"rate_limit": {"requests_per_minute": 1, "burst_requests": 0}},
    )
    assert tightened.status_code == 200, tightened.text
    statuses = [(await _ask(demo, base)).status_code for _ in range(2)]
    assert statuses[-1] == 429, "a policy change must apply without a restart"
    assert f"{base}/openapi.json" in (await demo.get(f"{base}/docs")).text


async def test_a_request_can_be_followed_while_it_runs(
    demo: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The page draws a request on its way, long before the answer is back."""
    monkeypatch.setattr(sandbox_module, "SETTLE_SECONDS", 0.005)
    monkeypatch.setitem(sandbox_module.ANSWER_SECONDS, "openai", 0.2)
    base = await _start(demo)

    async def next_change(version: int) -> dict[str, Any]:
        response = await demo.get(f"{base}/events", params={"after": version, "wait": 5})
        return response.json()  # type: ignore[no-any-return]

    waiting = asyncio.create_task(next_change(0))
    await asyncio.sleep(0.02)
    assert not waiting.done(), "nothing has happened yet"

    async def ask(number: int) -> httpx.Response:
        return await demo.post(
            f"{base}/v1/chat/completions",
            headers={**REALTIME, "X-Request-ID": f"train-{number}"},
            json={"model": "fast", "messages": [{"role": "user", "content": "Hi"}]},
        )

    # One more than there are slots, so that one of them has to wait.
    asking = [asyncio.create_task(ask(number)) for number in range(5)]
    feed = await asyncio.wait_for(waiting, 1)
    assert [request["request_id"] for request in feed["requests"]] == [
        f"train-{number}" for number in range(5)
    ]
    assert not any(request["done"] for request in feed["requests"])

    def queue(feed: dict[str, Any]) -> list[bool]:
        calls = [
            next(span for span in request["spans"] if span["name"] == "gateway.llm_api_call")
            for request in sorted(feed["requests"], key=lambda request: request["request_id"])
        ]
        assert all(call["ms"] is None for call in calls), "every call is still open"
        return ["gateway.queue_wait_ms" not in call["attributes"] for call in calls]

    assert queue(feed) == [False, False, False, False, True]

    await asyncio.gather(*asking)
    feed = await next_change(feed["version"])
    assert all(request["done"] for request in feed["requests"]) and len(feed["requests"]) == 5
    assert (await demo.get(f"{base}/events", params={"after": feed["version"]})).json()[
        "requests"
    ] == []
    assert "train-" not in json.dumps([request["spans"] for request in feed["requests"]])


async def test_sandboxes_are_limited_and_forgotten(
    demo: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = await _start(demo)
    await _start(demo)
    await _start(demo)
    full = await demo.post("/sandbox", json={})
    assert full.status_code == 503
    assert_error_shape(full.json(), code="sandbox_capacity")

    # Idle for longer than a minute, a sandbox makes room for the next visitor.
    clock = sandbox_module.time.monotonic
    monkeypatch.setattr(sandbox_module.time, "monotonic", lambda: clock() + 61)
    await _start(demo)
    assert (await demo.get("/sandbox")).json() == {"active": 1, "capacity": 3}
    expired = await _ask(demo, first)
    assert expired.status_code == 404
    assert_error_shape(expired.json(), code="sandbox_not_found")


async def test_a_sandbox_refuses_oversized_bodies(demo: httpx.AsyncClient) -> None:
    base = await _start(demo)
    response = await _ask(demo, base, text="x" * 20_000)
    assert response.status_code == 413
    assert_error_shape(response.json(), code="body_too_large")


async def test_only_the_configured_page_may_call_from_a_browser(demo: httpx.AsyncClient) -> None:
    preflight = {
        "Access-Control-Request-Method": "POST",
        "Access-Control-Request-Headers": "authorization,content-type",
    }
    allowed = await demo.options(
        "/sandbox", headers={"Origin": "https://demo.example", **preflight}
    )
    assert allowed.status_code == 200
    assert allowed.headers["access-control-allow-origin"] == "https://demo.example"
    other = await demo.options("/sandbox", headers={"Origin": "https://else.example", **preflight})
    assert "access-control-allow-origin" not in other.headers


async def test_the_root_leads_to_the_hosted_page(demo: httpx.AsyncClient) -> None:
    response = await demo.get("/")
    assert response.status_code == 307
    assert response.headers["location"] == "https://demo.example"


async def test_sandboxes_are_off_unless_enabled(client: httpx.AsyncClient) -> None:
    assert (await client.post("/sandbox", json={})).status_code == 404
