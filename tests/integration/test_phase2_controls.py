"""Phase 2 verification for warning delivery, audit logging, and prioritization."""

from __future__ import annotations

import asyncio
from typing import Any

import httpx
import pytest

from app.priority import PriorityScheduler
from tests.integration.test_governance import _create_team


pytestmark = pytest.mark.integration


async def test_budget_warning_is_delivered_to_configured_admin_alert(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    completion_payload: dict[str, Any],
) -> None:
    # The preflight reservation for a default `fast` request is about $0.0006,
    # which is safely below this cap but above its 80% warning threshold.
    team_id, api_key = await _create_team(
        client,
        admin_headers,
        requests_per_minute=10,
        tokens_per_minute=10_000,
        budget_usd=0.0007,
    )
    alert = await client.post(
        "/admin/alerts",
        headers=admin_headers,
        json={"team_id": team_id, "threshold": 0.8, "destination": "admin_event_log"},
    )
    assert alert.status_code == 201, alert.text
    alert_id = alert.json()["alert"]["id"]

    completion = await client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key}"},
        json=completion_payload,
    )
    assert completion.status_code == 200, completion.text

    events = await client.get("/admin/alerts/events", headers=admin_headers)
    assert events.status_code == 200, events.text
    matching = [event for event in events.json()["events"] if event["alert_id"] == alert_id]
    assert matching, events.json()
    assert matching[0]["team_id"] == team_id
    assert matching[0]["utilization"] >= 0.8

    audit = await client.get("/admin/audit", headers=admin_headers)
    assert audit.status_code == 200, audit.text
    created = [event for event in audit.json()["events"] if event["action"] == "alert.created"]
    assert created and created[0]["actor"] == "admin" and created[0]["timestamp"]


async def test_realtime_work_jumps_ahead_of_waiting_batch_work() -> None:
    scheduler = PriorityScheduler(workers=1)
    await scheduler.start()
    order: list[str] = []
    started = asyncio.Event()
    release = asyncio.Event()

    async def running_batch() -> str:
        order.append("running-batch")
        started.set()
        await release.wait()
        order.append("running-batch-finished")
        return "running"

    async def queued_batch() -> str:
        order.append("queued-batch")
        return "batch"

    async def realtime() -> str:
        order.append("realtime")
        return "realtime"

    try:
        first = asyncio.create_task(scheduler.submit("batch", running_batch))
        await started.wait()
        second = asyncio.create_task(scheduler.submit("batch", queued_batch))
        high_priority = asyncio.create_task(scheduler.submit("realtime", realtime))
        await asyncio.sleep(0)
        release.set()
        assert await first == "running"
        assert await high_priority == "realtime"
        assert await second == "batch"
        assert order == ["running-batch", "running-batch-finished", "realtime", "queued-batch"]
    finally:
        await scheduler.stop()
