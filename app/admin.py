"""Validated inputs and response helpers for the gateway control plane."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field, field_validator

from app.config import BudgetPolicy, EnrichmentPolicy, RateLimitPolicy, TeamPolicy


class RateLimitInput(BaseModel):
    requests_per_minute: int | None = Field(default=None, ge=1, le=100_000)
    tokens_per_minute: int | None = Field(default=None, ge=1, le=100_000_000)
    burst_requests: int | None = Field(default=None, ge=0, le=100_000)

    def with_defaults(self) -> dict[str, int]:
        return {
            "requests_per_minute": self.requests_per_minute or 60,
            "tokens_per_minute": self.tokens_per_minute or 10_000,
            "burst_requests": self.burst_requests or 0,
        }


class BudgetInput(BaseModel):
    """Accept both a friendly single cap and explicit daily/monthly policy caps."""

    limit_usd: float | None = Field(default=None, gt=0)
    period: Literal["daily", "monthly"] = "daily"
    daily_usd: float | None = Field(default=None, gt=0)
    monthly_usd: float | None = Field(default=None, gt=0)
    warning_threshold: float | None = Field(default=None, gt=0, lt=1)

    def to_update(self, existing: BudgetPolicy | None = None) -> dict[str, float]:
        daily = existing.daily_usd if existing else 10.0
        monthly = existing.monthly_usd if existing else 100.0
        warning = existing.warning_threshold if existing else 0.8
        if self.limit_usd is not None:
            if self.period == "daily":
                daily = self.limit_usd
                monthly = max(monthly, self.limit_usd)
            else:
                monthly = self.limit_usd
                daily = min(daily, self.limit_usd)
        if self.daily_usd is not None:
            daily = self.daily_usd
        if self.monthly_usd is not None:
            monthly = self.monthly_usd
        if monthly < daily:
            monthly = daily
        if self.warning_threshold is not None:
            warning = self.warning_threshold
        return {"daily_usd": daily, "monthly_usd": monthly, "warning_threshold": warning}


class EnrichmentInput(BaseModel):
    system_prompt: str | None = Field(default=None, max_length=20_000)
    disclaimer: str | None = Field(default=None, max_length=10_000)
    blocked_terms: list[str] | None = Field(default=None, max_length=100)


class TeamCreateInput(BaseModel):
    team_id: str = Field(min_length=2, max_length=64, pattern=r"^[a-zA-Z0-9_-]+$")
    name: str = Field(min_length=2, max_length=120)
    api_key: str = Field(min_length=12, max_length=256)
    allowed_models: list[str] = Field(min_length=1, max_length=50)
    priority: Literal["realtime", "batch"] = "realtime"
    rate_limit: RateLimitInput
    budget: BudgetInput
    enrichment: EnrichmentInput | None = None

    @field_validator("allowed_models")
    @classmethod
    def unique_models(cls, value: list[str]) -> list[str]:
        if len(value) != len(set(value)):
            raise ValueError("allowed_models must not contain duplicates")
        return value

    def to_policy_dict(self) -> dict[str, object]:
        return TeamPolicy(
            id=self.team_id,
            name=self.name,
            api_key=self.api_key,
            allowed_models=self.allowed_models,
            priority=self.priority,
            rate_limit=RateLimitPolicy(**self.rate_limit.with_defaults()),
            budget=BudgetPolicy(**self.budget.to_update()),
            enrichment=EnrichmentPolicy(
                **(self.enrichment.model_dump(exclude_none=True) if self.enrichment else {})
            ),
        ).model_dump(mode="json")


class TeamPatchInput(BaseModel):
    name: str | None = Field(default=None, min_length=2, max_length=120)
    api_key: str | None = Field(default=None, min_length=12, max_length=256)
    allowed_models: list[str] | None = Field(default=None, min_length=1, max_length=50)
    priority: Literal["realtime", "batch"] | None = None
    rate_limit: RateLimitInput | None = None
    budget: BudgetInput | None = None
    enrichment: EnrichmentInput | None = None

    def to_updates(self, existing: TeamPolicy) -> dict[str, object]:
        updates = self.model_dump(
            exclude_none=True,
            exclude={"rate_limit", "budget", "enrichment"},
        )
        if self.rate_limit:
            updates["rate_limit"] = self.rate_limit.model_dump(exclude_none=True)
        if self.budget:
            updates["budget"] = self.budget.to_update(existing.budget)
        if self.enrichment:
            updates["enrichment"] = self.enrichment.model_dump(exclude_none=True)
        return updates


class AlertCreateInput(BaseModel):
    team_id: str = Field(min_length=2, max_length=64)
    threshold: float = Field(default=0.8, gt=0, le=1)
    destination: Literal["admin_event_log", "application_log"] = "admin_event_log"


def safe_team(team: TeamPolicy) -> dict[str, object]:
    """Never return an API key from an admin read endpoint."""
    return {
        "team_id": team.id,
        "name": team.name,
        "allowed_models": team.allowed_models,
        "priority": team.priority,
        "rate_limit": team.rate_limit.model_dump(),
        "budget": team.budget.model_dump(),
        "enrichment": team.enrichment.model_dump(),
    }
