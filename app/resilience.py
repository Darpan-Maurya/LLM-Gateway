"""Retries, provider health, fallback routing, and circuit breakers."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import time
from collections import defaultdict, deque
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Any

from redis import asyncio as redis_async
from redis.exceptions import RedisError

from app.config import PolicyStore, RouteCandidate
from app.providers.base import ProviderError, ProviderRegistry
from app.settings import Settings
from app.telemetry import (
    record_circuit_state,
    record_fallback,
    record_provider_attempt,
    record_provider_health,
    set_span_attributes,
    span_scope,
)

logger = logging.getLogger(__name__)


CircuitState = str  # closed | open | half_open


class HealthHistoryStore:
    """Retains provider events in Redis for post-restart incident review.

    The monitor still has an in-memory history fallback, so local development
    and tests do not depend on a Redis server being available.
    """

    def __init__(self, redis_url: str | None, retention_seconds: int = 604_800) -> None:
        self.client = redis_async.from_url(redis_url, decode_responses=True) if redis_url else None
        self.retention_seconds = retention_seconds
        self.degraded = False

    @staticmethod
    def _key(provider: str, model: str) -> str:
        return f"llmgw:health-history:{provider}:{model}"

    async def append(self, provider: str, model: str, event: dict[str, Any]) -> None:
        if not self.client:
            return
        try:
            key = self._key(provider, model)
            pipe = self.client.pipeline()
            pipe.lpush(key, json.dumps(event, separators=(",", ":")))
            pipe.ltrim(key, 0, 499)
            pipe.expire(key, self.retention_seconds)
            await pipe.execute()
            self.degraded = False
        except RedisError:
            self.degraded = True
            logger.warning("health_history_store_unavailable")

    async def list(self, provider: str, model: str, limit: int) -> list[dict[str, Any]] | None:
        if not self.client or self.degraded:
            return None
        try:
            raw = await self.client.lrange(self._key(provider, model), 0, max(0, limit - 1))
            self.degraded = False
            return [json.loads(item) for item in raw]
        except (RedisError, json.JSONDecodeError):
            self.degraded = True
            return None

    async def close(self) -> None:
        if self.client:
            await self.client.aclose()


@dataclass
class CircuitSnapshot:
    provider: str
    model: str
    state: CircuitState
    recent_failures: int
    opened_at: float | None


class CircuitBreaker:
    """Per-provider/model circuit breaker with one half-open probe at a time."""

    def __init__(
        self,
        provider: str,
        model: str,
        failure_threshold: int,
        window_seconds: int,
        cooldown_seconds: int,
    ) -> None:
        self.provider = provider
        self.model = model
        self.failure_threshold = failure_threshold
        self.window_seconds = window_seconds
        self.cooldown_seconds = cooldown_seconds
        self._state: CircuitState = "closed"
        self._failures: deque[float] = deque()
        self._opened_at: float | None = None
        self._probe_in_flight = False
        self._lock = asyncio.Lock()

    async def allow(self) -> bool:
        now = time.monotonic()
        async with self._lock:
            if self._state == "closed":
                return True
            if self._state == "open":
                if self._opened_at is not None and now - self._opened_at >= self.cooldown_seconds:
                    self._state = "half_open"
                    self._probe_in_flight = True
                    self._log_transition("half_open")
                    return True
                return False
            if not self._probe_in_flight:
                self._probe_in_flight = True
                return True
            return False

    async def success(self) -> None:
        async with self._lock:
            if self._state != "closed":
                self._state = "closed"
                self._opened_at = None
                self._probe_in_flight = False
                self._failures.clear()
                self._log_transition("closed")
            else:
                self._prune_failures(time.monotonic())

    async def failure(self) -> None:
        now = time.monotonic()
        async with self._lock:
            self._probe_in_flight = False
            if self._state == "half_open":
                self._open(now)
                return
            self._failures.append(now)
            self._prune_failures(now)
            if len(self._failures) >= self.failure_threshold:
                self._open(now)

    async def snapshot(self) -> CircuitSnapshot:
        async with self._lock:
            self._prune_failures(time.monotonic())
            return CircuitSnapshot(
                provider=self.provider,
                model=self.model,
                state=self._state,
                recent_failures=len(self._failures),
                opened_at=self._opened_at,
            )

    def _prune_failures(self, now: float) -> None:
        while self._failures and now - self._failures[0] > self.window_seconds:
            self._failures.popleft()

    def _open(self, now: float) -> None:
        if self._state != "open":
            self._state = "open"
            self._opened_at = now
            self._log_transition("open")
        else:
            self._opened_at = now

    def _log_transition(self, new_state: CircuitState) -> None:
        record_circuit_state(self.provider, self.model, new_state, transition=True)
        logger.warning(
            "circuit_breaker_state_changed",
            extra={"provider": self.provider, "model": self.model, "state": new_state},
        )


class CircuitRegistry:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._circuits: dict[tuple[str, str], CircuitBreaker] = {}
        self._lock = asyncio.Lock()

    async def get(self, candidate: RouteCandidate) -> CircuitBreaker:
        key = (candidate.provider, candidate.model)
        async with self._lock:
            circuit = self._circuits.get(key)
            if circuit is None:
                circuit = CircuitBreaker(
                    candidate.provider,
                    candidate.model,
                    self.settings.circuit_failure_threshold,
                    self.settings.circuit_window_seconds,
                    self.settings.circuit_cooldown_seconds,
                )
                self._circuits[key] = circuit
                # Publish the steady state before the first failure so an
                # Operations dashboard never mistakes an unseen circuit for a
                # missing metric.
                record_circuit_state(candidate.provider, candidate.model, "closed")
            return circuit

    async def snapshots(self) -> list[dict[str, Any]]:
        async with self._lock:
            circuits = list(self._circuits.values())
        snapshots = [await circuit.snapshot() for circuit in circuits]
        return [
            {
                "provider": item.provider,
                "model": item.model,
                "circuit_state": item.state,
                "recent_failures": item.recent_failures,
                "opened_at_monotonic": item.opened_at,
            }
            for item in snapshots
        ]


@dataclass
class ProviderHealth:
    status: str = "unknown"
    consecutive_failures: int = 0
    last_checked_unix: float | None = None
    latencies_ms: deque[float] = field(default_factory=lambda: deque(maxlen=200))
    history: deque[dict[str, Any]] = field(default_factory=lambda: deque(maxlen=500))

    def p99_ms(self) -> float | None:
        if not self.latencies_ms:
            return None
        ordered = sorted(self.latencies_ms)
        index = min(len(ordered) - 1, max(0, math.ceil(len(ordered) * 0.99) - 1))
        return ordered[index]

    def error_rate(self) -> float | None:
        """Rolling error rate across the bounded recent observation history."""
        if not self.history:
            return None
        sample = list(self.history)[:100]
        return sum(1 for event in sample if not event["success"]) / len(sample)


class ProviderHealthMonitor:
    """Continuously probes configured provider/model candidates and retains history."""

    def __init__(
        self,
        policy_store: PolicyStore,
        registry: ProviderRegistry,
        settings: Settings,
        redis_url: str | None = None,
    ) -> None:
        self.policy_store = policy_store
        self.registry = registry
        self.settings = settings
        self._records: defaultdict[tuple[str, str], ProviderHealth] = defaultdict(ProviderHealth)
        self._lock = asyncio.Lock()
        self._task: asyncio.Task[None] | None = None
        self.history_store = HealthHistoryStore(redis_url)

    async def start(self, enabled: bool = True) -> None:
        if not enabled or self._task:
            return
        await self.check_all()
        self._task = asyncio.create_task(self._run(), name="gateway-provider-health")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        await self.history_store.close()

    async def _run(self) -> None:
        while True:
            await asyncio.sleep(self.settings.health_check_interval_seconds)
            await self.check_all()

    async def check_all(self) -> None:
        policy = await self.policy_store.get()
        candidates = {
            (candidate.provider, candidate.model)
            for route in policy.routes.values()
            for candidate in route.candidates
        }
        await asyncio.gather(*(self._probe(provider, model) for provider, model in candidates))

    async def _probe(self, provider: str, model: str) -> None:
        started = time.perf_counter()
        try:
            healthy = await self.registry.get(provider).health(model)
        except ProviderError:
            healthy = False
        await self.record(
            provider,
            model,
            healthy,
            (time.perf_counter() - started) * 1_000,
            source="probe",
        )

    async def record(
        self, provider: str, model: str, success: bool, latency_ms: float, source: str
    ) -> None:
        async with self._lock:
            item = self._records[(provider, model)]
            previous_status = item.status
            item.last_checked_unix = time.time()
            item.latencies_ms.append(latency_ms)
            if success:
                item.consecutive_failures = 0
                item.status = "healthy"
            else:
                item.consecutive_failures += 1
                item.status = (
                    "down"
                    if item.consecutive_failures >= self.settings.health_failure_threshold
                    else "degraded"
                )
            event = {
                "timestamp_unix": item.last_checked_unix,
                "source": source,
                "success": success,
                "latency_ms": round(latency_ms, 2),
                "status": item.status,
            }
            item.history.appendleft(event)
        await self.history_store.append(provider, model, event)
        record_provider_health(provider, model, item.status)
        if item.status != previous_status:
            logger.info(
                "provider_health_state_changed",
                extra={"provider": provider, "model": model, "state": item.status},
            )

    async def routable(self, candidate: RouteCandidate) -> bool:
        async with self._lock:
            # Unknown routes receive an initial chance; known degraded/down
            # routes are proactively avoided until a probe or half-open circuit
            # demonstrates recovery.
            return self._records[(candidate.provider, candidate.model)].status in {
                "unknown",
                "healthy",
            }

    async def summaries(self) -> list[dict[str, Any]]:
        async with self._lock:
            return [
                {
                    "provider": provider,
                    "model": model,
                    "health_status": record.status,
                    "consecutive_failures": record.consecutive_failures,
                    "last_checked_unix": record.last_checked_unix,
                    "p99_latency_ms": record.p99_ms(),
                    "error_rate": record.error_rate(),
                    "rolling_sample_size": min(100, len(record.history)),
                    "history_entries": len(record.history),
                }
                for (provider, model), record in self._records.items()
            ]

    async def history(self, provider: str, model: str, limit: int = 100) -> list[dict[str, Any]]:
        persisted = await self.history_store.list(provider, model, limit)
        if persisted is not None:
            return persisted
        async with self._lock:
            return list(self._records[(provider, model)].history)[:limit]


class FallbackRouter:
    """Executes a tier's candidate chain with retryable-only fallback semantics."""

    def __init__(
        self,
        circuits: CircuitRegistry,
        health: ProviderHealthMonitor,
        settings: Settings,
    ) -> None:
        self.circuits = circuits
        self.health = health
        self.settings = settings

    async def complete(
        self,
        candidates: list[RouteCandidate],
        call: Callable[[RouteCandidate], Awaitable[Any]],
    ) -> tuple[Any, RouteCandidate, bool]:
        last_error: ProviderError | None = None
        for index, candidate in enumerate(candidates):
            if index > 0:
                previous = candidates[index - 1]
                record_fallback(
                    previous.provider,
                    candidate.provider,
                    candidate.model,
                    (last_error.error_type if last_error else "route_priority"),
                )
            circuit = await self.circuits.get(candidate)
            if not await circuit.allow():
                last_error = ProviderError(
                    "Circuit breaker is open", candidate.provider, 503, True, "circuit_open"
                )
                continue
            # A cooled-down half-open circuit is deliberately allowed one
            # probe, even if the periodic health checker still says `down`.
            # That probe is the recovery path required for circuit closure.
            if not await self.health.routable(candidate):
                snapshot = await circuit.snapshot()
                if snapshot.state != "half_open":
                    last_error = ProviderError(
                        "Provider health check marked this route down",
                        candidate.provider,
                        503,
                        True,
                        "provider_down",
                    )
                    continue
            for attempt in range(self.settings.retry_attempts):
                started = time.perf_counter()
                try:
                    with span_scope(
                        "gateway.llm_api_call",
                        **{
                            "gen_ai.system": candidate.provider,
                            "gateway.provider": candidate.provider,
                            "llm.response.model": candidate.model,
                            "gateway.retry_attempt": attempt + 1,
                        },
                    ):
                        try:
                            result = await call(candidate)
                        except ProviderError as exc:
                            set_span_attributes(
                                **{
                                    "gateway.latency_ms": round(
                                        (time.perf_counter() - started) * 1_000, 3
                                    ),
                                    "gateway.error_type": exc.error_type,
                                }
                            )
                            raise
                        except Exception:
                            set_span_attributes(
                                **{
                                    "gateway.latency_ms": round(
                                        (time.perf_counter() - started) * 1_000, 3
                                    ),
                                    "gateway.error_type": "adapter_error",
                                }
                            )
                            raise
                        else:
                            set_span_attributes(
                                **{
                                    "gateway.latency_ms": round(
                                        (time.perf_counter() - started) * 1_000, 3
                                    )
                                }
                            )
                except ProviderError as exc:
                    elapsed = time.perf_counter() - started
                    record_provider_attempt(
                        candidate.provider,
                        candidate.model,
                        elapsed,
                        status="error",
                        error_type=exc.error_type,
                    )
                    await self.health.record(
                        candidate.provider,
                        candidate.model,
                        False,
                        elapsed * 1_000,
                        "request",
                    )
                    if not exc.retryable:
                        await circuit.success()
                        raise
                    await circuit.failure()
                    last_error = exc
                    if attempt < self.settings.retry_attempts - 1:
                        await asyncio.sleep(self.settings.retry_base_delay_seconds * (2**attempt))
                        if not await circuit.allow():
                            break
                    continue
                except Exception as exc:
                    elapsed = time.perf_counter() - started
                    record_provider_attempt(
                        candidate.provider,
                        candidate.model,
                        elapsed,
                        status="error",
                        error_type="adapter_error",
                    )
                    await self.health.record(
                        candidate.provider,
                        candidate.model,
                        False,
                        elapsed * 1_000,
                        "request",
                    )
                    await circuit.failure()
                    last_error = ProviderError(
                        f"Unexpected provider adapter failure: {type(exc).__name__}",
                        candidate.provider,
                        503,
                        True,
                        "adapter_error",
                    )
                    continue
                elapsed = time.perf_counter() - started
                record_provider_attempt(
                    candidate.provider,
                    candidate.model,
                    elapsed,
                    status="success",
                )
                await self.health.record(
                    candidate.provider,
                    candidate.model,
                    True,
                    elapsed * 1_000,
                    "request",
                )
                await circuit.success()
                return result, candidate, index > 0
        raise last_error or ProviderError(
            "No healthy provider route is available", "gateway", 503, True, "no_healthy_provider"
        )
