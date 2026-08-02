"""In-process alert event delivery for Phase 2 budget warnings.

Rules live in the hot-reloaded YAML policy. Events are exposed through the
admin API and structured logs; Phase 4 will add external alert routing.
"""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from datetime import UTC, datetime
from typing import Any

from app.budgets import BudgetDecision
from app.config import PolicyStore, TeamPolicy

logger = logging.getLogger(__name__)


class AlertService:
    def __init__(self, policy_store: PolicyStore, max_events: int = 1_000) -> None:
        self.policy_store = policy_store
        self._events: deque[dict[str, Any]] = deque(maxlen=max_events)
        self._lock = asyncio.Lock()

    async def budget_warning(self, team: TeamPolicy, decision: BudgetDecision) -> None:
        daily_ratio = decision.daily_spent_usd / team.budget.daily_usd
        monthly_ratio = decision.monthly_spent_usd / team.budget.monthly_usd
        utilization = max(daily_ratio, monthly_ratio)
        policy = await self.policy_store.get()
        rules = [
            rule
            for rule in policy.alerts
            if rule.team_id == team.id
            and rule.event_type == "budget_threshold"
            and utilization >= rule.threshold
        ]
        # A default internal event makes the 80% warning observable even before
        # an administrator adds a custom rule.
        deliveries = rules or [None]
        for rule in deliveries:
            event = {
                "timestamp": datetime.now(UTC).isoformat(),
                "event_type": "budget_threshold",
                "team_id": team.id,
                "threshold": rule.threshold if rule else team.budget.warning_threshold,
                "utilization": utilization,
                "daily_spent_usd": decision.daily_spent_usd,
                "monthly_spent_usd": decision.monthly_spent_usd,
                "destination": rule.destination if rule else "admin_event_log",
                "alert_id": rule.id if rule else None,
            }
            async with self._lock:
                self._events.appendleft(event)
            logger.warning("budget_alert_emitted", extra=event)

    async def events(self, limit: int = 100) -> list[dict[str, Any]]:
        async with self._lock:
            return list(self._events)[:limit]
