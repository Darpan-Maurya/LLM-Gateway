"""Append-only audit events for policy and admin changes."""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from datetime import UTC, datetime
from typing import Any

logger = logging.getLogger(__name__)


class AuditLog:
    """Bounded in-process event log; swap this for SIEM/Kafka in production."""

    def __init__(self, max_events: int = 1_000) -> None:
        self._events: deque[dict[str, Any]] = deque(maxlen=max_events)
        self._lock = asyncio.Lock()

    async def record(self, actor: str, action: str, target: str, changes: dict[str, Any]) -> None:
        event = {
            "timestamp": datetime.now(UTC).isoformat(),
            "actor": actor,
            "action": action,
            "target": target,
            "changes": changes,
        }
        async with self._lock:
            self._events.appendleft(event)
        # Also emit a structured application log so policy changes survive an
        # in-memory process restart and can be forwarded to a SIEM.
        logger.info("admin_audit_event", extra=event)

    async def list(self, limit: int = 100) -> list[dict[str, Any]]:
        async with self._lock:
            return list(self._events)[:limit]
