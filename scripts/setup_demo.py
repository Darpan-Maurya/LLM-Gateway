#!/usr/bin/env python3
"""Idempotently bootstrap reviewer-facing demo teams through the admin API.

The script never prints API keys. It is safe to run repeatedly: existing teams
are patched to the documented policy, while missing teams are created.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
import time
from dataclasses import dataclass
from typing import Any

import httpx


@dataclass(frozen=True)
class DemoTeam:
    team_id: str
    name: str
    api_key: str
    allowed_models: list[str]
    priority: str
    requests_per_minute: int
    tokens_per_minute: int
    daily_budget_usd: float
    monthly_budget_usd: float

    def payload(self) -> dict[str, Any]:
        return {
            "team_id": self.team_id,
            "name": self.name,
            "api_key": self.api_key,
            "allowed_models": self.allowed_models,
            "priority": self.priority,
            "rate_limit": {
                "requests_per_minute": self.requests_per_minute,
                "tokens_per_minute": self.tokens_per_minute,
                "burst_requests": 50 if self.priority == "realtime" else 10,
            },
            "budget": {
                "daily_usd": self.daily_budget_usd,
                "monthly_usd": self.monthly_budget_usd,
                "warning_threshold": 0.8,
            },
        }

    def patch_payload(self) -> dict[str, Any]:
        payload = self.payload()
        payload.pop("team_id")
        return payload


def _demo_teams() -> tuple[DemoTeam, DemoTeam]:
    return (
        DemoTeam(
            team_id="demo-realtime",
            name="Reviewer Realtime",
            api_key=os.getenv("DEMO_REALTIME_API_KEY", "demo-realtime-key"),
            allowed_models=["fast", "balanced", "premium"],
            priority="realtime",
            # Deliberately above the default Phase-5 mixed 5,000-request run
            # (4,000 realtime requests), while still distinct from batch.
            requests_per_minute=6_000,
            tokens_per_minute=8_000_000,
            daily_budget_usd=250.0,
            monthly_budget_usd=5_000.0,
        ),
        DemoTeam(
            team_id="demo-batch",
            name="Reviewer Batch",
            api_key=os.getenv("DEMO_BATCH_API_KEY", "demo-batch-key"),
            allowed_models=["fast", "balanced"],
            priority="batch",
            requests_per_minute=2_000,
            tokens_per_minute=3_000_000,
            daily_budget_usd=100.0,
            monthly_budget_usd=2_000.0,
        ),
    )


async def _wait_for_gateway(client: httpx.AsyncClient, wait_seconds: float) -> None:
    deadline = time.monotonic() + wait_seconds
    last_error = "gateway did not respond"
    while time.monotonic() < deadline:
        try:
            response = await client.get("/healthz")
            if response.status_code == 200:
                return
            last_error = f"health check returned {response.status_code}"
        except httpx.HTTPError as exc:
            last_error = type(exc).__name__
        await asyncio.sleep(0.5)
    raise RuntimeError(f"Gateway was not ready within {wait_seconds:.0f}s: {last_error}")


async def bootstrap(url: str, admin_api_key: str, wait_seconds: float) -> list[str]:
    headers = {"Authorization": f"Bearer {admin_api_key}"}
    async with httpx.AsyncClient(base_url=url.rstrip("/"), timeout=10.0) as client:
        await _wait_for_gateway(client, wait_seconds)
        response = await client.get("/admin/teams", headers=headers)
        response.raise_for_status()
        existing = {team["team_id"] for team in response.json().get("teams", [])}
        actions: list[str] = []
        for team in _demo_teams():
            if team.team_id in existing:
                updated = await client.patch(
                    f"/admin/teams/{team.team_id}", headers=headers, json=team.patch_payload()
                )
                updated.raise_for_status()
                actions.append(f"updated {team.team_id}")
            else:
                created = await client.post("/admin/teams", headers=headers, json=team.payload())
                created.raise_for_status()
                actions.append(f"created {team.team_id}")
        return actions


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Create or refresh LLM Gateway reviewer demo teams"
    )
    parser.add_argument("--url", default=os.getenv("GATEWAY_URL", "http://127.0.0.1:8000"))
    parser.add_argument(
        "--admin-api-key",
        default=os.getenv("GATEWAY_ADMIN_API_KEY", "demo-admin-key"),
        help="Admin API key; never printed",
    )
    parser.add_argument("--wait-seconds", type=float, default=60.0)
    args = parser.parse_args()
    if args.wait_seconds <= 0:
        parser.error("--wait-seconds must be positive")
    return args


def main() -> int:
    args = _arguments()
    try:
        actions = asyncio.run(bootstrap(args.url, args.admin_api_key, args.wait_seconds))
    except (httpx.HTTPError, RuntimeError) as exc:
        print(f"Demo setup failed: {exc}", file=sys.stderr)
        return 1
    print("Demo setup complete: " + ", ".join(actions))
    print("Teams: demo-realtime (6,000 RPM) and demo-batch (2,000 RPM).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
