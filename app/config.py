"""Hot-reloadable routing and team policy configuration."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field


class RateLimitPolicy(BaseModel):
    requests_per_minute: int = Field(ge=1, le=100_000)
    tokens_per_minute: int = Field(ge=1, le=100_000_000)
    burst_requests: int = Field(default=0, ge=0, le=100_000)


class BudgetPolicy(BaseModel):
    daily_usd: float = Field(gt=0)
    monthly_usd: float = Field(gt=0)
    warning_threshold: float = Field(default=0.8, gt=0, lt=1)


class EnrichmentPolicy(BaseModel):
    system_prompt: str | None = Field(default=None, max_length=20_000)
    disclaimer: str | None = Field(default=None, max_length=10_000)
    blocked_terms: list[str] = Field(default_factory=list, max_length=100)


class TeamPolicy(BaseModel):
    id: str
    name: str
    api_key: str
    allowed_models: list[str]
    priority: str = "realtime"
    rate_limit: RateLimitPolicy
    budget: BudgetPolicy
    enrichment: EnrichmentPolicy = Field(default_factory=EnrichmentPolicy)


class RouteCandidate(BaseModel):
    provider: str
    model: str


class ModelRoute(BaseModel):
    tier: str
    candidates: list[RouteCandidate] = Field(min_length=1)


class Price(BaseModel):
    input: float = Field(ge=0)
    output: float = Field(ge=0)


class AlertPolicy(BaseModel):
    """A hot-reloadable Phase 2 alert rule; delivery integration comes later."""

    id: str
    team_id: str
    event_type: str = "budget_threshold"
    threshold: float = Field(default=0.8, gt=0, le=1)
    destination: str = "admin_event_log"


class GatewayPolicy(BaseModel):
    version: int
    teams: list[TeamPolicy]
    routes: dict[str, ModelRoute]
    model_prices_usd_per_million_tokens: dict[str, Price]
    alerts: list[AlertPolicy] = Field(default_factory=list)

    def team_for_key(self, api_key: str) -> TeamPolicy | None:
        # A constant-time comparison belongs here for secrets held in a real
        # secret manager. Demo policy keys are intentionally local-only.
        return next((team for team in self.teams if team.api_key == api_key), None)

    def team(self, team_id: str) -> TeamPolicy | None:
        return next((team for team in self.teams if team.id == team_id), None)


@dataclass(frozen=True)
class PolicySnapshot:
    policy: GatewayPolicy
    mtime_ns: int


class PolicyStore:
    """Safely reloads YAML only when the source file changed.

    A lock ensures a concurrent request always receives a whole validated
    snapshot rather than a partially updated policy file.
    """

    def __init__(self, path: Path) -> None:
        self.path = path
        self._snapshot: PolicySnapshot | None = None
        self._lock = asyncio.Lock()

    async def get(self) -> GatewayPolicy:
        stat = self.path.stat()
        snapshot = self._snapshot
        if snapshot and snapshot.mtime_ns == stat.st_mtime_ns:
            return snapshot.policy
        async with self._lock:
            stat = self.path.stat()
            if self._snapshot and self._snapshot.mtime_ns == stat.st_mtime_ns:
                return self._snapshot.policy
            raw: dict[str, Any] = yaml.safe_load(self.path.read_text()) or {}
            policy = GatewayPolicy.model_validate(raw)
            self._snapshot = PolicySnapshot(policy=policy, mtime_ns=stat.st_mtime_ns)
            return policy

    async def replace_team(self, team_id: str, updates: dict[str, Any]) -> TeamPolicy:
        """Persist an admin policy change atomically enough for local file use."""
        async with self._lock:
            raw: dict[str, Any] = yaml.safe_load(self.path.read_text()) or {}
            teams = raw.get("teams", [])
            for index, team in enumerate(teams):
                if team.get("id") == team_id:
                    teams[index] = _deep_merge(team, updates)
                    break
            else:
                raise KeyError(team_id)
            policy = self._write_validated(raw)
            return policy.team(team_id)  # type: ignore[return-value]

    async def add_team(self, team: dict[str, Any]) -> TeamPolicy:
        async with self._lock:
            raw: dict[str, Any] = yaml.safe_load(self.path.read_text()) or {}
            teams = raw.setdefault("teams", [])
            if any(existing.get("id") == team.get("id") for existing in teams):
                raise ValueError(f"Team '{team.get('id')}' already exists")
            if any(existing.get("api_key") == team.get("api_key") for existing in teams):
                raise ValueError("A team with that API key already exists")
            teams.append(team)
            policy = self._write_validated(raw)
            return policy.team(str(team["id"]))  # type: ignore[return-value]

    async def add_alert(self, alert: dict[str, Any]) -> AlertPolicy:
        async with self._lock:
            raw: dict[str, Any] = yaml.safe_load(self.path.read_text()) or {}
            alerts = raw.setdefault("alerts", [])
            if any(existing.get("id") == alert.get("id") for existing in alerts):
                raise ValueError(f"Alert '{alert.get('id')}' already exists")
            if not any(team.get("id") == alert.get("team_id") for team in raw.get("teams", [])):
                raise KeyError(str(alert.get("team_id")))
            alerts.append(alert)
            policy = self._write_validated(raw)
            return next(item for item in policy.alerts if item.id == alert["id"])

    async def remove_alert(self, alert_id: str) -> None:
        async with self._lock:
            raw: dict[str, Any] = yaml.safe_load(self.path.read_text()) or {}
            alerts = raw.get("alerts", [])
            retained = [alert for alert in alerts if alert.get("id") != alert_id]
            if len(retained) == len(alerts):
                raise KeyError(alert_id)
            raw["alerts"] = retained
            self._write_validated(raw)

    def _write_validated(self, raw: dict[str, Any]) -> GatewayPolicy:
        policy = GatewayPolicy.model_validate(raw)
        temp_path = self.path.with_suffix(".tmp")
        temp_path.write_text(yaml.safe_dump(raw, sort_keys=False))
        temp_path.replace(self.path)
        self._snapshot = PolicySnapshot(policy=policy, mtime_ns=self.path.stat().st_mtime_ns)
        return policy


def _deep_merge(current: dict[str, Any], updates: dict[str, Any]) -> dict[str, Any]:
    result = dict(current)
    for key, value in updates.items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = _deep_merge(result[key], value)
        else:
            result[key] = value
    return result
