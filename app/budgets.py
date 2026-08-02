"""Atomic daily/monthly budget reservations and post-call cost settlement."""

from __future__ import annotations

import asyncio
import calendar
import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol
from uuid import uuid4

from redis import asyncio as redis_async
from redis.exceptions import RedisError

from app.config import BudgetPolicy, Price

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BudgetDecision:
    allowed: bool
    daily_spent_usd: float
    monthly_spent_usd: float
    blocked_period: str | None = None
    warning: bool = False
    backend: str = "memory"


@dataclass(frozen=True)
class BudgetReservation:
    id: str
    team_id: str
    estimated_usd: float
    created_at: datetime


class BudgetStore(Protocol):
    async def reserve(
        self, team_id: str, policy: BudgetPolicy, amount_usd: float
    ) -> BudgetDecision: ...

    async def settle(self, reservation: BudgetReservation, actual_usd: float) -> None: ...

    async def status(self, team_id: str, policy: BudgetPolicy) -> dict[str, float | str]: ...

    async def close(self) -> None: ...


def cost_for_usage(price: Price, prompt_tokens: int, completion_tokens: int) -> float:
    return (prompt_tokens * price.input + completion_tokens * price.output) / 1_000_000


class InMemoryBudgetStore:
    def __init__(self) -> None:
        self._spend: dict[tuple[str, str], float] = {}
        self._reservations: dict[str, BudgetReservation] = {}
        self._lock = asyncio.Lock()

    @staticmethod
    def _periods(now: datetime | None = None) -> tuple[str, str]:
        current = now or datetime.now(UTC)
        return current.strftime("%Y-%m-%d"), current.strftime("%Y-%m")

    async def reserve(
        self, team_id: str, policy: BudgetPolicy, amount_usd: float
    ) -> BudgetDecision:
        day, month = self._periods()
        async with self._lock:
            daily = self._spend.get((team_id, day), 0.0)
            monthly = self._spend.get((team_id, month), 0.0)
            if daily + amount_usd > policy.daily_usd:
                return BudgetDecision(False, daily, monthly, blocked_period="daily")
            if monthly + amount_usd > policy.monthly_usd:
                return BudgetDecision(False, daily, monthly, blocked_period="monthly")
            daily += amount_usd
            monthly += amount_usd
            self._spend[(team_id, day)] = daily
            self._spend[(team_id, month)] = monthly
            warning = (
                max(daily / policy.daily_usd, monthly / policy.monthly_usd)
                >= policy.warning_threshold
            )
            return BudgetDecision(True, daily, monthly, warning=warning)

    async def remember(self, reservation: BudgetReservation) -> None:
        async with self._lock:
            self._reservations[reservation.id] = reservation

    async def settle(self, reservation: BudgetReservation, actual_usd: float) -> None:
        day, month = self._periods(reservation.created_at)
        adjustment = actual_usd - reservation.estimated_usd
        async with self._lock:
            self._spend[(reservation.team_id, day)] = max(
                0.0, self._spend.get((reservation.team_id, day), 0.0) + adjustment
            )
            self._spend[(reservation.team_id, month)] = max(
                0.0, self._spend.get((reservation.team_id, month), 0.0) + adjustment
            )
            self._reservations.pop(reservation.id, None)

    async def status(self, team_id: str, policy: BudgetPolicy) -> dict[str, float | str]:
        day, month = self._periods()
        async with self._lock:
            daily = self._spend.get((team_id, day), 0.0)
            monthly = self._spend.get((team_id, month), 0.0)
        return {
            "backend": "memory",
            "daily_spent_usd": daily,
            "daily_limit_usd": policy.daily_usd,
            "daily_utilization": daily / policy.daily_usd,
            "monthly_spent_usd": monthly,
            "monthly_limit_usd": policy.monthly_usd,
            "monthly_utilization": monthly / policy.monthly_usd,
        }

    async def close(self) -> None:
        return None


class RedisBudgetStore:
    """A single Lua transaction reserves both daily and monthly spend."""

    _RESERVE = """
local daily = tonumber(redis.call('GET', KEYS[1]) or '0')
local monthly = tonumber(redis.call('GET', KEYS[2]) or '0')
local daily_limit = tonumber(ARGV[1])
local monthly_limit = tonumber(ARGV[2])
local amount = tonumber(ARGV[3])
if daily + amount > daily_limit then return {0, daily, monthly, 1} end
if monthly + amount > monthly_limit then return {0, daily, monthly, 2} end
daily = redis.call('INCRBYFLOAT', KEYS[1], amount)
monthly = redis.call('INCRBYFLOAT', KEYS[2], amount)
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[4]))
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[5]))
return {1, daily, monthly, 0}
"""
    _ADJUST = """
local adjustment = tonumber(ARGV[1])
for _, key in ipairs(KEYS) do
  local updated = tonumber(redis.call('INCRBYFLOAT', key, adjustment))
  if updated < 0 then redis.call('SET', key, '0') end
end
return 1
"""

    def __init__(self, redis_url: str) -> None:
        self.client = redis_async.from_url(redis_url, decode_responses=True)

    @staticmethod
    def _keys(team_id: str, now: datetime | None = None) -> tuple[str, str]:
        current = now or datetime.now(UTC)
        return (
            f"llmgw:budget:{team_id}:daily:{current:%Y-%m-%d}",
            f"llmgw:budget:{team_id}:monthly:{current:%Y-%m}",
        )

    @staticmethod
    def _ttls(now: datetime | None = None) -> tuple[int, int]:
        current = now or datetime.now(UTC)
        tomorrow = (current + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        days_in_month = calendar.monthrange(current.year, current.month)[1]
        next_month = (current.replace(day=1) + timedelta(days=days_in_month)).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        return max(3600, int((tomorrow - current).total_seconds()) + 86_400), max(
            3600, int((next_month - current).total_seconds()) + 86_400
        )

    async def reserve(
        self, team_id: str, policy: BudgetPolicy, amount_usd: float
    ) -> BudgetDecision:
        day_key, month_key = self._keys(team_id)
        daily_ttl, monthly_ttl = self._ttls()
        result = await self.client.eval(
            self._RESERVE,
            2,
            day_key,
            month_key,
            policy.daily_usd,
            policy.monthly_usd,
            amount_usd,
            daily_ttl,
            monthly_ttl,
        )
        allowed, daily, monthly, blocked = result
        daily_value, monthly_value = float(daily), float(monthly)
        return BudgetDecision(
            allowed=bool(int(allowed)),
            daily_spent_usd=daily_value,
            monthly_spent_usd=monthly_value,
            blocked_period={1: "daily", 2: "monthly"}.get(int(blocked)),
            warning=bool(int(allowed))
            and max(daily_value / policy.daily_usd, monthly_value / policy.monthly_usd)
            >= policy.warning_threshold,
            backend="redis",
        )

    async def settle(self, reservation: BudgetReservation, actual_usd: float) -> None:
        day_key, month_key = self._keys(reservation.team_id, reservation.created_at)
        await self.client.eval(
            self._ADJUST, 2, day_key, month_key, actual_usd - reservation.estimated_usd
        )

    async def status(self, team_id: str, policy: BudgetPolicy) -> dict[str, float | str]:
        day_key, month_key = self._keys(team_id)
        daily, monthly = await self.client.mget(day_key, month_key)
        daily_value, monthly_value = float(daily or 0), float(monthly or 0)
        return {
            "backend": "redis",
            "daily_spent_usd": daily_value,
            "daily_limit_usd": policy.daily_usd,
            "daily_utilization": daily_value / policy.daily_usd,
            "monthly_spent_usd": monthly_value,
            "monthly_limit_usd": policy.monthly_usd,
            "monthly_utilization": monthly_value / policy.monthly_usd,
        }

    async def close(self) -> None:
        await self.client.aclose()


class BudgetManager:
    """Fails open to a local store only when policy permits Redis degradation."""

    def __init__(self, redis_url: str | None, redis_required: bool = False) -> None:
        self.primary = RedisBudgetStore(redis_url) if redis_url else None
        self.fallback = InMemoryBudgetStore()
        self.redis_required = redis_required
        self.degraded = False

    async def reserve(
        self, team_id: str, policy: BudgetPolicy, amount_usd: float
    ) -> tuple[BudgetDecision, BudgetReservation | None]:
        try:
            if self.primary:
                decision = await self.primary.reserve(team_id, policy, amount_usd)
                self.degraded = False
            else:
                decision = await self.fallback.reserve(team_id, policy, amount_usd)
        except RedisError:
            self.degraded = True
            if self.redis_required:
                raise
            decision = await self.fallback.reserve(team_id, policy, amount_usd)
        if not decision.allowed:
            return decision, None
        reservation = BudgetReservation(
            id=uuid4().hex,
            team_id=team_id,
            estimated_usd=amount_usd,
            created_at=datetime.now(UTC),
        )
        await self.fallback.remember(reservation)
        if decision.warning:
            logger.warning(
                "budget_warning_threshold_reached",
                extra={"team_id": team_id, "daily_spent_usd": decision.daily_spent_usd},
            )
        return decision, reservation

    async def settle(self, reservation: BudgetReservation | None, actual_usd: float) -> None:
        if reservation is None:
            return
        try:
            if self.primary and not self.degraded:
                await self.primary.settle(reservation, actual_usd)
            else:
                await self.fallback.settle(reservation, actual_usd)
        except RedisError:
            self.degraded = True
            if self.redis_required:
                raise
            await self.fallback.settle(reservation, actual_usd)

    async def status(self, team_id: str, policy: BudgetPolicy) -> dict[str, float | str]:
        try:
            if self.primary and not self.degraded:
                return await self.primary.status(team_id, policy)
        except RedisError:
            self.degraded = True
        return await self.fallback.status(team_id, policy)

    async def close(self) -> None:
        if self.primary:
            await self.primary.close()
