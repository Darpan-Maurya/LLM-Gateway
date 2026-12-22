"""The page's JavaScript engine must decide exactly what the gateway decides.

``site/engine.js`` lets the public page work while its server sleeps.  Every
scenario in ``scenarios.json`` runs through that engine and through a real
sandbox, both in virtual time, and the two have to agree on every status, route,
retry, circuit change, cost and queueing delay.
"""

from __future__ import annotations

import asyncio
import json
import shutil
import subprocess
import time
from pathlib import Path
from typing import Any

import httpx
import pytest
from app.settings import Settings
from scripts.build_site_data import outdated

from app.main import create_app

HERE = Path(__file__).parent
SCENARIOS = json.loads((HERE / "scenarios.json").read_text(encoding="utf-8"))

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not shutil.which("node"), reason="Node.js runs the page's engine"),
]


class VirtualTimeLoop(asyncio.SelectorEventLoop):
    """Jumps to the next timer instead of waiting for it."""

    def __init__(self) -> None:
        super().__init__()
        self.now = 1_000.0
        select = self._selector.select

        def jump(timeout: float | None) -> Any:
            ready = select(0)
            if not ready and timeout:
                self.now += timeout
            return ready

        self._selector.select = jump

    def time(self) -> float:
        return self.now


@pytest.fixture(scope="module")
def page_results() -> dict[str, Any]:
    run = subprocess.run(
        ["node", str(HERE / "replay.mjs")], capture_output=True, text=True, timeout=60, check=False
    )
    assert run.returncode == 0, run.stderr
    return {result["name"]: result for result in json.loads(run.stdout)}


async def _play(scenario: dict[str, Any]) -> dict[str, Any]:
    app = create_app(Settings(_env_file=None, sandbox_enabled=True), testing=True)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://gateway.test") as client:
            base = f"/sandbox/{(await client.post('/sandbox', json={})).json()['id']}"
            start = asyncio.get_running_loop().time()

            async def send(details: dict[str, str]) -> str:
                response = await client.post(
                    f"{base}/v1/chat/completions",
                    headers={"Authorization": f"Bearer {details['key']}"},
                    json={
                        "model": details["tier"],
                        "messages": [{"role": "user", "content": details["text"]}],
                    },
                )
                return response.headers["x-trace-id"]

            async def step(details: dict[str, Any]) -> list[str]:
                await asyncio.sleep(start + details["at"] - asyncio.get_running_loop().time())
                if "switch" in details:
                    provider, mode = details["switch"]
                    await client.put(f"{base}/providers/{provider}", json={"mode": mode})
                    return []
                count = details.get("times", 1)
                return await asyncio.gather(*(send(details["send"]) for _ in range(count)))

            sent = await asyncio.gather(*(step(details) for details in scenario["steps"]))
            end = start + scenario["steps"][-1]["at"] + 20
            await asyncio.sleep(end - asyncio.get_running_loop().time())
            feed = (await client.get(f"{base}/events")).json()
    by_trace = {request["trace_id"]: request for request in feed["requests"]}
    return {
        "requests": [by_trace[trace] for traces in sent for trace in traces],
        "state": feed["state"],
    }


def _decisions(record: dict[str, Any]) -> dict[str, Any]:
    """Everything a trace says about what was decided, without wall-clock noise."""
    spans: dict[str, list[dict[str, Any]]] = {}
    for span in record["spans"]:
        spans.setdefault(span["name"], []).append(span)
    root = spans["gateway.request"][0]["attributes"]
    served = root["http.response.status_code"] == 200

    def value(span: str, attribute: str) -> Any:
        return spans[span][0]["attributes"].get(attribute) if span in spans else None

    return {
        "status": root["http.response.status_code"],
        "code": root.get("gateway.error_type"),
        "team": root.get("gateway.team_id"),
        "tier": root["llm.request.model"],
        "provider": root["gateway.provider"] if served else None,
        "model": root["llm.response.model"] if served else None,
        "fallback": root["gateway.fallback_used"] if served else None,
        "tokens": [root.get("gen_ai.usage.input_tokens"), root.get("gen_ai.usage.output_tokens")]
        if served
        else None,
        "cost": root["gateway.cost_usd"] if served else None,
        "latency_ms": root["gateway.latency_ms"],
        "within_limit": value("gateway.rate_limit", "gateway.rate_limit.allowed"),
        "token_estimate": value("gateway.rate_limit", "gateway.token_estimate"),
        "within_budget": value("gateway.budget_check", "gateway.budget.allowed"),
        "estimated_cost": value("gateway.budget_check", "gateway.estimated_cost_usd"),
        "calls": [
            {
                "provider": call["attributes"]["gateway.provider"],
                "model": call["attributes"]["llm.response.model"],
                "attempt": call["attributes"]["gateway.retry_attempt"],
                "error": call["attributes"].get("gateway.error_type"),
                "waited_ms": call["attributes"]["gateway.queue_wait_ms"],
                "latency_ms": call["attributes"]["gateway.latency_ms"],
            }
            for call in spans.get("gateway.llm_api_call", [])
        ],
        "events": [
            [event["name"], event["attributes"]]
            for span in spans.get("gateway.provider_selection", [])
            for event in span["events"]
        ],
        "span_names": sorted(span["name"] for span in record["spans"]),
    }


def _assert_same(page: Any, server: Any, where: str) -> None:
    if isinstance(server, dict):
        assert set(page) == set(server), where
        for key in server:
            _assert_same(page[key], server[key], f"{where} > {key}")
    elif isinstance(server, list):
        assert len(page) == len(server), f"{where}: {page} != {server}"
        for index, (left, right) in enumerate(zip(page, server, strict=True)):
            _assert_same(left, right, f"{where}[{index}]")
    elif isinstance(server, float) or (isinstance(page, float) and isinstance(server, int)):
        assert page == pytest.approx(server, rel=1e-6, abs=0.02), where
    else:
        assert page == server, where


@pytest.mark.parametrize("scenario", SCENARIOS, ids=lambda scenario: scenario["name"])
def test_page_and_server_agree(
    scenario: dict[str, Any], page_results: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    loop = VirtualTimeLoop()
    monkeypatch.setattr(time, "monotonic", loop.time)
    monkeypatch.setattr(time, "perf_counter", loop.time)
    try:
        server = loop.run_until_complete(_play(scenario))
    finally:
        monkeypatch.undo()
        loop.close()
    page = page_results[scenario["name"]]
    assert len(page["requests"]) == len(server["requests"])
    for index, (left, right) in enumerate(zip(page["requests"], server["requests"], strict=True)):
        _assert_same(_decisions(left), _decisions(right), f"request {index}")
    _assert_same(page["state"], server["state"], "final state")


def test_the_pages_data_matches_the_code() -> None:
    assert not outdated(), "run: python scripts/build_site_data.py"
