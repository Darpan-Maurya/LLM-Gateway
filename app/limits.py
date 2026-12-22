"""Distributed-safe token bucket admission control with a local development fallback."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Protocol

from redis import asyncio as redis_async
from redis.exceptions import RedisError

from app.config import TeamPolicy


@dataclass(frozen=True)
class LimitDecision:
    allowed: bool
    retry_after_seconds: int = 0
    request_remaining: float = 0
    token_remaining: float = 0
    limit_type: str | None = None
    backend: str = "memory"


class Limiter(Protocol):
    async def check(self, team: TeamPolicy, token_cost: int) -> LimitDecision: ...

    async def status(self, team: TeamPolicy) -> dict[str, float | str]: ...

    async def close(self) -> None: ...


class InMemoryTokenBucketLimiter:
    """Correct per-process limiter for tests and a deliberate Redis outage fallback."""

    def __init__(self, reserve_realtime_ratio: float = 0.2) -> None:
        self._buckets: dict[str, tuple[float, float, float]] = {}
        self._lock = asyncio.Lock()
        self.reserve_realtime_ratio = reserve_realtime_ratio

    @staticmethod
    def _refill(
        tokens: float, last: float, capacity: float, per_second: float, now: float
    ) -> float:
        return min(capacity, tokens + max(0, now - last) * per_second)

    def _capacities(self, team: TeamPolicy) -> tuple[float, float]:
        # Batch traffic uses a smaller admission pool, preserving a share of
        # capacity for interactive calls when the gateway is under pressure.
        multiplier = 1.0 if team.priority == "realtime" else 1.0 - self.reserve_realtime_ratio
        req_capacity = max(
            1.0, (team.rate_limit.requests_per_minute + team.rate_limit.burst_requests) * multiplier
        )
        token_capacity = max(1.0, team.rate_limit.tokens_per_minute * multiplier)
        return req_capacity, token_capacity

    async def check(self, team: TeamPolicy, token_cost: int) -> LimitDecision:
        now = time.monotonic()
        req_capacity, token_capacity = self._capacities(team)
        req_rate = team.rate_limit.requests_per_minute / 60.0
        token_rate = team.rate_limit.tokens_per_minute / 60.0
        async with self._lock:
            req_tokens, text_tokens, last = self._buckets.get(
                team.id, (req_capacity, token_capacity, now)
            )
            req_tokens = self._refill(req_tokens, last, req_capacity, req_rate, now)
            text_tokens = self._refill(text_tokens, last, token_capacity, token_rate, now)
            req_wait = max(0.0, (1 - req_tokens) / req_rate) if req_tokens < 1 else 0.0
            token_wait = (
                max(0.0, (token_cost - text_tokens) / token_rate)
                if text_tokens < token_cost
                else 0.0
            )
            if req_wait or token_wait:
                self._buckets[team.id] = (req_tokens, text_tokens, now)
                return LimitDecision(
                    allowed=False,
                    retry_after_seconds=max(1, int(max(req_wait, token_wait) + 0.999)),
                    request_remaining=req_tokens,
                    token_remaining=text_tokens,
                    limit_type="requests" if req_wait >= token_wait else "tokens",
                )
            self._buckets[team.id] = (req_tokens - 1, text_tokens - token_cost, now)
            return LimitDecision(
                True, request_remaining=req_tokens - 1, token_remaining=text_tokens - token_cost
            )

    async def status(self, team: TeamPolicy) -> dict[str, float | str]:
        now = time.monotonic()
        req_capacity, token_capacity = self._capacities(team)
        req_tokens, text_tokens, last = self._buckets.get(
            team.id, (req_capacity, token_capacity, now)
        )
        req_rate = team.rate_limit.requests_per_minute / 60.0
        token_rate = team.rate_limit.tokens_per_minute / 60.0
        return {
            "backend": "memory",
            "requests_remaining": round(
                self._refill(req_tokens, last, req_capacity, req_rate, now), 2
            ),
            "tokens_remaining": round(
                self._refill(text_tokens, last, token_capacity, token_rate, now), 2
            ),
        }

    async def close(self) -> None:
        return None


class RedisTokenBucketLimiter:
    """Two buckets updated together by one Lua script, so partial debits cannot occur."""

    _SCRIPT = """
local now = tonumber(ARGV[1])
local req_capacity = tonumber(ARGV[2])
local req_rate = tonumber(ARGV[3])
local token_capacity = tonumber(ARGV[4])
local token_rate = tonumber(ARGV[5])
local token_cost = tonumber(ARGV[6])
local priority_multiplier = tonumber(ARGV[7])
req_capacity = math.max(1, req_capacity * priority_multiplier)
token_capacity = math.max(1, token_capacity * priority_multiplier)
local function read_bucket(key, capacity, rate)
  local raw_tokens = redis.call('HGET', key, 'tokens')
  local raw_updated = redis.call('HGET', key, 'updated')
  local tokens = raw_tokens and tonumber(raw_tokens) or capacity
  local updated = raw_updated and tonumber(raw_updated) or now
  tokens = math.min(capacity, tokens + math.max(0, now - updated) * rate)
  return tokens
end
local req_tokens = read_bucket(KEYS[1], req_capacity, req_rate)
local text_tokens = read_bucket(KEYS[2], token_capacity, token_rate)
local req_wait = req_tokens < 1 and (1 - req_tokens) / req_rate or 0
local token_wait = text_tokens < token_cost and (token_cost - text_tokens) / token_rate or 0
if req_wait > 0 or token_wait > 0 then
  redis.call('HSET', KEYS[1], 'tokens', req_tokens, 'updated', now)
  redis.call('HSET', KEYS[2], 'tokens', text_tokens, 'updated', now)
  redis.call('EXPIRE', KEYS[1], 180)
  redis.call('EXPIRE', KEYS[2], 180)
  local limit_type = req_wait >= token_wait and 1 or 2
  return {0, math.ceil(math.max(req_wait, token_wait)), req_tokens, text_tokens, limit_type}
end
req_tokens = req_tokens - 1
text_tokens = text_tokens - token_cost
redis.call('HSET', KEYS[1], 'tokens', req_tokens, 'updated', now)
redis.call('HSET', KEYS[2], 'tokens', text_tokens, 'updated', now)
redis.call('EXPIRE', KEYS[1], 180)
redis.call('EXPIRE', KEYS[2], 180)
return {1, 0, req_tokens, text_tokens, 0}
"""

    def __init__(self, redis_url: str, reserve_realtime_ratio: float = 0.2) -> None:
        self.client = redis_async.from_url(redis_url, decode_responses=True)
        self.reserve_realtime_ratio = reserve_realtime_ratio

    async def check(self, team: TeamPolicy, token_cost: int) -> LimitDecision:
        multiplier = 1.0 if team.priority == "realtime" else 1.0 - self.reserve_realtime_ratio
        response = await self.client.eval(
            self._SCRIPT,
            2,
            f"llmgw:limit:{team.id}:requests",
            f"llmgw:limit:{team.id}:tokens",
            time.time(),
            team.rate_limit.requests_per_minute + team.rate_limit.burst_requests,
            team.rate_limit.requests_per_minute / 60.0,
            team.rate_limit.tokens_per_minute,
            team.rate_limit.tokens_per_minute / 60.0,
            token_cost,
            multiplier,
        )
        allowed, retry_after, req_remaining, token_remaining, limit = response
        return LimitDecision(
            allowed=bool(int(allowed)),
            retry_after_seconds=int(retry_after),
            request_remaining=float(req_remaining),
            token_remaining=float(token_remaining),
            limit_type={1: "requests", 2: "tokens"}.get(int(limit)),
            backend="redis",
        )

    async def status(self, team: TeamPolicy) -> dict[str, float | str]:
        multiplier = 1.0 if team.priority == "realtime" else 1.0 - self.reserve_realtime_ratio
        limit = team.rate_limit
        now = time.time()

        async def remaining(kind: str, capacity: float, per_minute: int) -> float:
            # Mirrors read_bucket in the script. An absent key is a full bucket:
            # idle buckets expire, they do not run dry.
            tokens, updated = await self.client.hmget(
                f"llmgw:limit:{team.id}:{kind}", "tokens", "updated"
            )
            capacity = max(1.0, capacity * multiplier)
            if tokens is None or updated is None:
                return capacity
            refilled = float(tokens) + max(0.0, now - float(updated)) * per_minute / 60.0
            return min(capacity, refilled)

        return {
            "backend": "redis",
            "requests_remaining": round(
                await remaining(
                    "requests",
                    limit.requests_per_minute + limit.burst_requests,
                    limit.requests_per_minute,
                ),
                2,
            ),
            "tokens_remaining": round(
                await remaining("tokens", limit.tokens_per_minute, limit.tokens_per_minute), 2
            ),
        }

    async def close(self) -> None:
        await self.client.aclose()


class ResilientLimiter:
    """Uses Redis whenever available; local fallback keeps a demo usable but is surfaced."""

    def __init__(self, redis_url: str | None, redis_required: bool = False) -> None:
        self.primary = RedisTokenBucketLimiter(redis_url) if redis_url else None
        self.fallback = InMemoryTokenBucketLimiter()
        self.redis_required = redis_required
        self.degraded = False

    async def check(self, team: TeamPolicy, token_cost: int) -> LimitDecision:
        if not self.primary:
            return await self.fallback.check(team, token_cost)
        try:
            result = await self.primary.check(team, token_cost)
            self.degraded = False
            return result
        except RedisError:
            self.degraded = True
            if self.redis_required:
                raise
            return await self.fallback.check(team, token_cost)

    @property
    def store(self) -> str:
        """Which store holds the counters right now, for health reporting."""
        if not self.primary:
            return "memory"
        if not self.degraded:
            return "redis"
        return "unavailable" if self.redis_required else "memory_fallback"

    async def status(self, team: TeamPolicy) -> dict[str, float | str]:
        if self.primary and not self.degraded:
            try:
                return await self.primary.status(team)
            except RedisError:
                self.degraded = True
        return await self.fallback.status(team)

    async def close(self) -> None:
        if self.primary:
            await self.primary.close()


def estimate_request_tokens(text: str, max_completion_tokens: int | None) -> int:
    """Conservative tokenizer-free estimate used before a provider call."""
    input_tokens = max(1, (len(text) + 3) // 4)
    requested_output = min(max_completion_tokens or 1024, 8_192)
    return input_tokens + requested_output
