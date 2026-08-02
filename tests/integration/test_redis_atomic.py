"""Opt-in proof that the Lua token bucket remains atomic across concurrent callers.

Run with GATEWAY_REDIS_TEST_URL=redis://localhost:6380/15. The test is skipped
by default so a reviewer does not need a local Redis daemon for unit contracts.
"""

from __future__ import annotations

import asyncio
import os

import pytest
from app.config import BudgetPolicy, RateLimitPolicy, TeamPolicy
from app.limits import RedisTokenBucketLimiter
from redis import asyncio as redis_async

REDIS_URL = os.getenv("GATEWAY_REDIS_TEST_URL")
pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not REDIS_URL, reason="Redis test URL not configured"),
]


async def test_redis_token_bucket_is_atomic_under_concurrency() -> None:
    assert REDIS_URL is not None
    client = redis_async.from_url(REDIS_URL, decode_responses=True)
    limiter = RedisTokenBucketLimiter(REDIS_URL)
    team = TeamPolicy(
        id="redis-atomic-test",
        name="Redis Atomic Test",
        api_key="redis-atomic-test-key",
        allowed_models=["fast"],
        rate_limit=RateLimitPolicy(requests_per_minute=2, tokens_per_minute=10_000),
        budget=BudgetPolicy(daily_usd=1, monthly_usd=1),
    )
    try:
        await client.flushdb()
        decisions = await asyncio.gather(*(limiter.check(team, 1) for _ in range(20)))
        assert sum(decision.allowed for decision in decisions) == 2
        rejected = [decision for decision in decisions if not decision.allowed]
        assert rejected and all(decision.retry_after_seconds > 0 for decision in rejected)
    finally:
        await limiter.close()
        await client.aclose()
