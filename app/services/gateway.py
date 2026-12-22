"""The phase-one orchestration layer for a unified LLM completion API."""

from __future__ import annotations

import logging
import time
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from opentelemetry import trace
from redis.exceptions import RedisError

from app.auth import authenticate_team
from app.budgets import BudgetDecision, BudgetManager, BudgetReservation, cost_for_usage
from app.config import ModelRoute, PolicyStore, Price, RouteCandidate, TeamPolicy
from app.errors import GatewayException
from app.limits import ResilientLimiter, estimate_request_tokens
from app.priority import PriorityScheduler
from app.providers.base import ProviderError, ProviderRegistry
from app.resilience import CircuitRegistry, FallbackRouter, ProviderHealthMonitor
from app.schemas import ChatCompletionRequest, ChatMessage, NormalizedCompletion
from app.telemetry import (
    record_budget_rejection,
    record_budget_snapshot,
    record_rate_limit_rejection,
    set_span_attributes,
    span_scope,
    update_trace_context,
)

logger = logging.getLogger(__name__)


@contextmanager
def _state_store() -> Iterator[None]:
    """Report a required Redis that is down as a 503, not as an unhandled 500.

    Without ``redis_required`` the limiter and the budget manager fall back to
    memory on their own, so this only sees errors an operator asked to be loud.
    """
    try:
        yield
    except RedisError as exc:
        logger.error("state_store_unavailable", extra={"error": type(exc).__name__})
        raise GatewayException(
            503,
            "The store that holds rate limits and budgets is unavailable",
            "service_unavailable_error",
            "state_store_unavailable",
        ) from exc


@dataclass(frozen=True)
class PreparedRequest:
    team: TeamPolicy
    requested_model: str
    route: ModelRoute
    request: ChatCompletionRequest


@dataclass
class AdmittedRequest:
    prepared: PreparedRequest
    estimated_prompt_tokens: int
    reservation: BudgetReservation | None
    served_candidate: RouteCandidate | None = None
    fallback_used: bool = False
    actual_prompt_tokens: int = 0
    actual_completion_tokens: int = 0
    actual_cost_usd: float = 0.0
    provider_latency_ms: float = 0.0
    settled: bool = False


class GatewayService:
    """Coordinates authentication, policy, enrichment, and provider adapters.

    The service has no FastAPI dependency so routing behavior can be exercised
    directly in integration tests and later wrapped by retries/circuit breakers.
    """

    def __init__(
        self,
        policy_store: PolicyStore,
        provider_registry: ProviderRegistry,
        limiter: ResilientLimiter,
        budgets: BudgetManager,
        scheduler: PriorityScheduler,
        fallback_router: FallbackRouter,
        health_monitor: ProviderHealthMonitor,
        circuits: CircuitRegistry,
        on_budget_warning: Callable[[TeamPolicy, BudgetDecision], Awaitable[None]] | None = None,
    ) -> None:
        self.policy_store = policy_store
        self.provider_registry = provider_registry
        self.limiter = limiter
        self.budgets = budgets
        self.scheduler = scheduler
        self.fallback_router = fallback_router
        self.health_monitor = health_monitor
        self.circuits = circuits
        self.on_budget_warning = on_budget_warning

    async def authenticate(self, authorization: str | None) -> TeamPolicy:
        return authenticate_team(await self.policy_store.get(), authorization)

    async def prepare(self, team: TeamPolicy, request: ChatCompletionRequest) -> PreparedRequest:
        policy = await self.policy_store.get()
        if request.model not in team.allowed_models:
            raise GatewayException(
                403,
                f"Model '{request.model}' is not enabled for team '{team.id}'",
                "authorization_error",
                "model_not_allowed",
            )
        route = policy.routes.get(request.model)
        if route is None:
            raise GatewayException(
                400,
                f"No route exists for model tier '{request.model}'",
                "invalid_request_error",
                "route_not_found",
            )
        enriched = self._enrich(team, request)
        return PreparedRequest(
            team=team,
            requested_model=request.model,
            route=route,
            request=enriched,
        )

    @staticmethod
    def _message_text(message: ChatMessage) -> str:
        return message.content if isinstance(message.content, str) else str(message.content)

    def _enrich(self, team: TeamPolicy, request: ChatCompletionRequest) -> ChatCompletionRequest:
        """Copy then enrich; the caller's submitted request is never mutated."""
        enriched = request.model_copy(deep=True)
        concatenated = "\n".join(self._message_text(message) for message in enriched.messages)
        normalized_text = concatenated.casefold()
        blocked = [
            term for term in team.enrichment.blocked_terms if term.casefold() in normalized_text
        ]
        if blocked:
            raise GatewayException(
                400,
                "Request blocked by the team's content policy",
                "content_policy_error",
                "content_filtered",
            )

        injected: list[ChatMessage] = []
        if team.enrichment.system_prompt:
            injected.append(ChatMessage(role="system", content=team.enrichment.system_prompt))
        if team.enrichment.disclaimer:
            injected.append(
                ChatMessage(
                    role="system",
                    content=f"Compliance instruction: {team.enrichment.disclaimer}",
                )
            )
        if injected:
            enriched.messages = [*injected, *enriched.messages]
        return enriched

    async def admit(self, prepared: PreparedRequest) -> AdmittedRequest:
        """Apply distributed request/token limits and atomically reserve budget."""
        input_text = "\n".join(self._message_text(message) for message in prepared.request.messages)
        estimated_prompt_tokens = max(1, (len(input_text) + 3) // 4)
        token_estimate = estimate_request_tokens(input_text, prepared.request.max_tokens)
        update_trace_context(
            **{
                "gen_ai.usage.input_tokens": estimated_prompt_tokens,
                "gen_ai.usage.output_tokens": max(0, token_estimate - estimated_prompt_tokens),
            }
        )
        with span_scope(
            "gateway.rate_limit",
            **{
                "gateway.team_id": prepared.team.id,
                "llm.request.model": prepared.requested_model,
                "gateway.priority": prepared.team.priority,
                "gen_ai.usage.input_tokens": estimated_prompt_tokens,
                "gateway.token_estimate": token_estimate,
            },
        ):
            with _state_store():
                decision = await self.limiter.check(prepared.team, token_estimate)
            set_span_attributes(
                **{
                    "gateway.rate_limit.allowed": decision.allowed,
                    "gateway.rate_limit.backend": decision.backend,
                    "gateway.rate_limit.type": decision.limit_type,
                }
            )
        if not decision.allowed:
            record_rate_limit_rejection(prepared.team.id, decision.limit_type)
            raise GatewayException(
                429,
                "Team rate limit exceeded",
                "rate_limit_error",
                "rate_limit_exceeded",
                {"Retry-After": str(decision.retry_after_seconds)},
            )

        policy = await self.policy_store.get()
        candidate = prepared.route.candidates[0]
        price = policy.model_prices_usd_per_million_tokens.get(
            candidate.model,
            Price(input=0, output=0),
        )
        estimated_output_tokens = max(0, token_estimate - estimated_prompt_tokens)
        estimated_cost = cost_for_usage(price, estimated_prompt_tokens, estimated_output_tokens)
        update_trace_context(**{"gateway.cost_usd": estimated_cost})
        with span_scope(
            "gateway.budget_check",
            **{
                "gateway.team_id": prepared.team.id,
                "llm.request.model": prepared.requested_model,
                "gateway.estimated_cost_usd": estimated_cost,
            },
        ):
            with _state_store():
                budget_decision, reservation = await self.budgets.reserve(
                    prepared.team.id, prepared.team.budget, estimated_cost
                )
            set_span_attributes(
                **{
                    "gateway.budget.allowed": budget_decision.allowed,
                    "gateway.budget.warning": budget_decision.warning,
                    "gateway.budget.blocked_period": budget_decision.blocked_period,
                }
            )
        self._record_budget_decision(prepared.team, budget_decision)
        if not budget_decision.allowed:
            record_budget_rejection(prepared.team.id, budget_decision.blocked_period)
            raise GatewayException(
                402,
                f"Team {budget_decision.blocked_period} budget cap has been reached",
                "budget_error",
                "budget_exceeded",
            )
        if budget_decision.warning and self.on_budget_warning:
            await self.on_budget_warning(prepared.team, budget_decision)
        return AdmittedRequest(prepared, estimated_prompt_tokens, reservation)

    async def complete(self, admitted: AdmittedRequest) -> NormalizedCompletion:
        """Retry and fall back across the configured route tier safely."""
        prepared = admitted.prepared

        async def call(candidate: RouteCandidate) -> NormalizedCompletion:
            adapter = self.provider_registry.get(candidate.provider)
            span = trace.get_current_span()
            queued = time.perf_counter()

            async def provider_operation() -> NormalizedCompletion:
                started = time.perf_counter()
                # Recorded on leaving the queue, not at the end: it is what tells a
                # call that is under way from one that is still waiting its turn.
                span.set_attribute("gateway.queue_wait_ms", round((started - queued) * 1_000, 3))
                try:
                    return await adapter.complete(prepared.request, candidate)
                finally:
                    admitted.provider_latency_ms += (time.perf_counter() - started) * 1_000

            return await self.scheduler.submit(prepared.team.priority, provider_operation)

        try:
            with span_scope(
                "gateway.provider_selection",
                **{
                    "gateway.team_id": prepared.team.id,
                    "llm.request.model": prepared.requested_model,
                    "gateway.priority": prepared.team.priority,
                },
            ):
                completion, candidate, fallback_used = await self.fallback_router.complete(
                    prepared.route.candidates,
                    call,
                )
                set_span_attributes(
                    **{
                        "gen_ai.system": candidate.provider,
                        "gateway.provider": candidate.provider,
                        "llm.response.model": candidate.model,
                        "gateway.fallback_used": fallback_used,
                    }
                )
        except Exception:
            await self._settle_reservation(admitted, 0)
            raise
        admitted.served_candidate = candidate
        admitted.fallback_used = fallback_used
        update_trace_context(
            **{
                "gateway.provider": candidate.provider,
                "gen_ai.system": candidate.provider,
                "llm.response.model": candidate.model,
                "gateway.fallback_used": fallback_used,
            }
        )
        with span_scope(
            "gateway.response_processing",
            **{
                "gateway.team_id": prepared.team.id,
                "gateway.provider": candidate.provider,
                "gen_ai.system": candidate.provider,
                "llm.request.model": prepared.requested_model,
                "llm.response.model": candidate.model,
                "gateway.fallback_used": fallback_used,
            },
        ):
            completion.requested_model = prepared.requested_model
            completion.fallback_used = fallback_used
            await self._settle_completion(admitted, completion)
            set_span_attributes(
                **{
                    "gen_ai.usage.input_tokens": completion.usage.prompt_tokens,
                    "gen_ai.usage.output_tokens": completion.usage.completion_tokens,
                    "gateway.cost_usd": admitted.actual_cost_usd,
                }
            )
        return completion

    async def stream(self, admitted: AdmittedRequest) -> AsyncGenerator[str]:
        prepared = admitted.prepared

        async def start_stream(
            candidate: RouteCandidate,
        ) -> tuple[str | None, AsyncIterator[str]]:
            adapter = self.provider_registry.get(candidate.provider)
            # Streams are not queued: they would hold a slot for as long as they last.
            set_span_attributes(**{"gateway.queue_wait_ms": 0.0})
            iterator = adapter.stream(prepared.request, candidate).__aiter__()
            started = time.perf_counter()
            try:
                first = await anext(iterator)
            except StopAsyncIteration:
                first = None
            finally:
                # For streaming traffic this is time-to-first-token; later
                # chunks are deliberately delivered transparently to clients.
                admitted.provider_latency_ms += (time.perf_counter() - started) * 1_000
            return first, iterator

        try:
            with span_scope(
                "gateway.provider_selection",
                **{
                    "gateway.team_id": prepared.team.id,
                    "llm.request.model": prepared.requested_model,
                    "gateway.priority": prepared.team.priority,
                },
            ):
                (first, iterator), candidate, fallback_used = await self.fallback_router.complete(
                    prepared.route.candidates,
                    start_stream,
                )
                set_span_attributes(
                    **{
                        "gen_ai.system": candidate.provider,
                        "gateway.provider": candidate.provider,
                        "llm.response.model": candidate.model,
                        "gateway.fallback_used": fallback_used,
                    }
                )
        except Exception:
            await self._settle_reservation(admitted, 0)
            raise
        admitted.served_candidate = candidate
        admitted.fallback_used = fallback_used
        update_trace_context(
            **{
                "gateway.provider": candidate.provider,
                "gen_ai.system": candidate.provider,
                "llm.response.model": candidate.model,
                "gateway.fallback_used": fallback_used,
            }
        )
        if first:
            yield first
        try:
            async for delta in iterator:
                yield delta
        except ProviderError:
            # Once bytes have reached a client it is unsafe to silently switch
            # models. Record the late failure; the SSE layer emits an error.
            circuit = await self.circuits.get(candidate)
            await circuit.failure()
            await self.health_monitor.record(
                candidate.provider,
                candidate.model,
                False,
                0,
                "stream",
            )
            await self._settle_reservation(admitted, 0)
            raise

    async def provider_summary(self) -> list[dict[str, Any]]:
        policy = await self.policy_store.get()
        health_records = {
            (record["provider"], record["model"]): record
            for record in await self.health_monitor.summaries()
        }
        circuit_records = {
            (record["provider"], record["model"]): record
            for record in await self.circuits.snapshots()
        }
        records: list[dict[str, Any]] = []
        seen: set[tuple[str, str]] = set()
        for route in policy.routes.values():
            for candidate in route.candidates:
                key = (candidate.provider, candidate.model)
                if key in seen:
                    continue
                seen.add(key)
                # Instantiate an idle circuit too, so operators can see a
                # truthful `closed` state before the first customer request.
                circuit = circuit_records.get(key)
                if circuit is None:
                    circuit = await self.circuits.get(candidate)
                    snapshot = await circuit.snapshot()
                    circuit = {
                        "circuit_state": snapshot.state,
                        "recent_failures": snapshot.recent_failures,
                        "opened_at_monotonic": snapshot.opened_at,
                    }
                health = health_records.get(key, {})
                records.append(
                    {
                        "provider": candidate.provider,
                        "model": candidate.model,
                        "configured": True,
                        "health_status": health.get("health_status", "unknown"),
                        "consecutive_failures": health.get("consecutive_failures", 0),
                        "p99_latency_ms": health.get("p99_latency_ms"),
                        "error_rate": health.get("error_rate"),
                        "rolling_sample_size": health.get("rolling_sample_size", 0),
                        "last_checked_unix": health.get("last_checked_unix"),
                        **circuit,
                    }
                )
        return records

    async def provider_history(
        self, provider: str, model: str, limit: int = 100
    ) -> list[dict[str, Any]]:
        return await self.health_monitor.history(provider, model, limit)

    async def check_provider_health(self) -> None:
        await self.health_monitor.check_all()

    async def record_stream_complete(self, admitted: AdmittedRequest, output: str) -> None:
        """Settle a streaming completion after the final SSE frame is produced."""
        prepared = admitted.prepared
        policy = await self.policy_store.get()
        candidate = admitted.served_candidate or prepared.route.candidates[0]
        price = policy.model_prices_usd_per_million_tokens.get(
            candidate.model,
            Price(input=0, output=0),
        )
        completion_tokens = max(1, (len(output) + 3) // 4)
        actual_cost = cost_for_usage(price, admitted.estimated_prompt_tokens, completion_tokens)
        admitted.actual_prompt_tokens = admitted.estimated_prompt_tokens
        admitted.actual_completion_tokens = completion_tokens
        admitted.actual_cost_usd = actual_cost
        update_trace_context(
            **{
                "gen_ai.usage.input_tokens": admitted.actual_prompt_tokens,
                "gen_ai.usage.output_tokens": admitted.actual_completion_tokens,
                "gateway.cost_usd": admitted.actual_cost_usd,
            }
        )
        await self._settle_reservation(admitted, actual_cost)
        await self._record_current_budget(prepared.team)
        logger.info(
            "stream_completed",
            extra={
                "team_id": prepared.team.id,
                "model_requested": prepared.requested_model,
                "model_served": candidate.model,
                "provider": candidate.provider,
                "output_characters": len(output),
            },
        )

    async def _settle_completion(
        self, admitted: AdmittedRequest, completion: NormalizedCompletion
    ) -> None:
        policy = await self.policy_store.get()
        price = policy.model_prices_usd_per_million_tokens.get(
            completion.model,
            Price(input=0, output=0),
        )
        actual_cost = cost_for_usage(
            price,
            completion.usage.prompt_tokens,
            completion.usage.completion_tokens,
        )
        admitted.actual_prompt_tokens = completion.usage.prompt_tokens
        admitted.actual_completion_tokens = completion.usage.completion_tokens
        admitted.actual_cost_usd = actual_cost
        update_trace_context(
            **{
                "gen_ai.usage.input_tokens": admitted.actual_prompt_tokens,
                "gen_ai.usage.output_tokens": admitted.actual_completion_tokens,
                "gateway.cost_usd": admitted.actual_cost_usd,
            }
        )
        await self._settle_reservation(admitted, actual_cost)
        await self._record_current_budget(admitted.prepared.team)

    async def _settle_reservation(self, admitted: AdmittedRequest, actual_cost: float) -> None:
        if admitted.settled:
            return
        with _state_store():
            await self.budgets.settle(admitted.reservation, actual_cost)
        admitted.settled = True

    @staticmethod
    def _record_budget_decision(team: TeamPolicy, decision: BudgetDecision) -> None:
        record_budget_snapshot(
            team_id=team.id,
            daily_limit_usd=team.budget.daily_usd,
            daily_utilization=decision.daily_spent_usd / team.budget.daily_usd,
            monthly_limit_usd=team.budget.monthly_usd,
            monthly_utilization=decision.monthly_spent_usd / team.budget.monthly_usd,
        )

    async def _record_current_budget(self, team: TeamPolicy) -> None:
        status = await self.budgets.status(team.id, team.budget)
        record_budget_snapshot(
            team_id=team.id,
            daily_limit_usd=float(status["daily_limit_usd"]),
            daily_utilization=float(status["daily_utilization"]),
            monthly_limit_usd=float(status["monthly_limit_usd"]),
            monthly_utilization=float(status["monthly_utilization"]),
        )

    async def close(self) -> None:
        await self.health_monitor.stop()
        await self.scheduler.stop()
        await self.provider_registry.close()
        await self.limiter.close()
        await self.budgets.close()
