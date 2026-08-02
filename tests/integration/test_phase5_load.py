"""Phase-5 proof for mixed traffic, measured gateway overhead, and demo setup."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

import httpx
import pytest
from app.providers.openai import OpenAIAdapter

from tests.integration.test_governance import _create_team

pytestmark = pytest.mark.integration


ROOT = Path(__file__).resolve().parents[2]


def _load_script(filename: str, module_name: str) -> ModuleType:
    """Import a repository script without requiring ``scripts`` to be a package."""

    spec = importlib.util.spec_from_file_location(module_name, ROOT / "scripts" / filename)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def _request_counter_total(metrics: str) -> float:
    """Return the source counter used by all three Grafana dashboards."""

    return sum(
        float(line.rsplit(" ", maxsplit=1)[-1])
        for line in metrics.splitlines()
        if line.startswith("gateway_requests_total{") or line.startswith("gateway_requests_total ")
    )


def test_demo_setup_defines_distinct_reviewer_teams(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DEMO_REALTIME_API_KEY", "phase5-realtime-key")
    monkeypatch.setenv("DEMO_BATCH_API_KEY", "phase5-batch-key")
    setup = _load_script("setup_demo.py", "phase5_setup_demo")

    realtime, batch = setup._demo_teams()

    assert realtime.team_id == "demo-realtime"
    assert batch.team_id == "demo-batch"
    assert realtime.api_key != batch.api_key
    assert realtime.priority == "realtime"
    assert batch.priority == "batch"
    assert realtime.requests_per_minute > batch.requests_per_minute
    assert set(batch.allowed_models) < set(realtime.allowed_models)


async def test_http_provider_reuses_and_closes_its_connection_pool() -> None:
    adapter = OpenAIAdapter(
        "https://provider.example",
        None,
        timeout_seconds=5.0,
        max_connections=7,
        max_keepalive_connections=3,
    )

    first_client = adapter._client()
    assert adapter._client() is first_client
    await adapter.close()
    assert first_client.is_closed


async def test_load_harness_mixes_team_keys_models_and_priorities(
    app: Any,
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
) -> None:
    """Exercise the Phase-5 harness through the actual ASGI gateway path."""

    before_metrics = await client.get("/metrics")
    assert before_metrics.status_code == 200
    before_requests = _request_counter_total(before_metrics.text)

    _, realtime_key = await _create_team(
        client,
        admin_headers,
        requests_per_minute=100_000,
        tokens_per_minute=100_000_000,
        budget_usd=100.0,
        allowed_models=["fast", "balanced"],
        priority="realtime",
    )
    _, batch_key = await _create_team(
        client,
        admin_headers,
        requests_per_minute=100_000,
        tokens_per_minute=100_000_000,
        budget_usd=100.0,
        allowed_models=["fast"],
        priority="batch",
    )
    harness = _load_script("load_test.py", "phase5_load_harness")
    config = harness.ProbeConfig(
        url="http://gateway.test",
        targets=(
            harness.WorkloadTarget(
                name="realtime-load",
                api_key=realtime_key,
                models=("fast", "balanced"),
                priority="realtime",
                weight=2,
            ),
            harness.WorkloadTarget(
                name="batch-load",
                api_key=batch_key,
                models=("fast",),
                priority="batch",
            ),
        ),
        prompt="Return the word gateway.",
        requests=60,
        concurrency=20,
        timeout_seconds=10.0,
        verify_tls=True,
    )

    samples = await harness._run(
        config,
        warmup=0,
        transport=httpx.ASGITransport(app=app, raise_app_exceptions=True),
    )
    summary = harness._summarize(config, samples, elapsed_seconds=1.0, dashboard_check=None)

    assert len(samples) == 60
    assert {sample.target for sample in samples} == {"realtime-load", "batch-load"}
    assert {sample.priority for sample in samples} == {"realtime", "batch"}
    assert {sample.requested_model for sample in samples} == {"fast", "balanced"}
    assert all(sample.status_code == 200 for sample in samples)
    assert all(sample.provider == "openai" for sample in samples)
    assert all(sample.provider_latency_ms is not None for sample in samples)
    assert all(sample.gateway_overhead_ms is not None for sample in samples)
    assert summary["gateway_overhead_ms"]["p99"] is not None
    # Safe reports retain scenario metadata but never a live team credential.
    assert realtime_key not in str(summary)
    assert batch_key not in str(summary)

    after_metrics = await client.get("/metrics")
    assert after_metrics.status_code == 200
    assert _request_counter_total(after_metrics.text) - before_requests == 60
    for name in ("operations", "business", "performance"):
        assert (
            "gateway_requests_total"
            in (ROOT / "grafana" / "dashboards" / f"{name}.json").read_text()
        )
