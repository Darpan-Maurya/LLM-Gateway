"""A small in-process priority queue for upstream non-streaming work."""

from __future__ import annotations

import asyncio
import itertools
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Any


@dataclass(order=True)
class _QueuedWork:
    priority: int
    sequence: int
    operation: Callable[[], Awaitable[Any]] = field(compare=False)
    result: asyncio.Future[Any] = field(compare=False)


class PriorityScheduler:
    """Serve realtime work before batch work when upstream concurrency is full."""

    def __init__(self, workers: int = 16) -> None:
        self._queue: asyncio.PriorityQueue[_QueuedWork] = asyncio.PriorityQueue()
        self._workers = workers
        self._tasks: list[asyncio.Task[None]] = []
        self._counter = itertools.count()

    async def start(self) -> None:
        if not self._tasks:
            self._tasks = [
                asyncio.create_task(self._worker(), name=f"gateway-priority-{index}")
                for index in range(self._workers)
            ]

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with suppress(asyncio.CancelledError):
                await task
        self._tasks.clear()

    async def submit(self, priority: str, operation: Callable[[], Awaitable[Any]]) -> Any:
        if not self._tasks:
            await self.start()
        loop = asyncio.get_running_loop()
        result: asyncio.Future[Any] = loop.create_future()
        priority_value = 0 if priority == "realtime" else 10
        await self._queue.put(_QueuedWork(priority_value, next(self._counter), operation, result))
        return await result

    async def _worker(self) -> None:
        while True:
            work = await self._queue.get()
            try:
                if not work.result.cancelled():
                    work.result.set_result(await work.operation())
            except Exception as exc:
                if not work.result.cancelled():
                    work.result.set_exception(exc)
            finally:
                self._queue.task_done()
