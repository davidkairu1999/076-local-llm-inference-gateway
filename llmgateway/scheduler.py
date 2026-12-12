"""Single-event-loop FIFO admission with cancellation-safe ownership transfer."""

import asyncio
from collections import deque
from dataclasses import dataclass


class QueueFull(Exception):
    """All active and waiting positions are occupied."""


@dataclass(eq=False)
class _Waiter:
    future: asyncio.Future
    deadline: float
    state: str = "queued"


class Lease:
    def __init__(self, scheduler, waiter):
        self.scheduler = scheduler
        self.waiter = waiter

    def release(self):
        # Synchronous mutation is atomic on the owning event loop and cannot be
        # interrupted by cancellation between decrement and FIFO handoff.
        self.scheduler._release(self.waiter)


class Scheduler:
    def __init__(self, max_active: int = 1, max_waiting: int = 2):
        if type(max_active) is not int or not 1 <= max_active <= 4:
            raise ValueError("max_active must be an integer in [1, 4]")
        if type(max_waiting) is not int or not 0 <= max_waiting <= 20:
            raise ValueError("max_waiting must be an integer in [0, 20]")
        self.max_active = max_active
        self.max_waiting = max_waiting
        self.active = 0
        self._waiting = deque()
        self._loop = None

    @property
    def waiting(self):
        return len(self._waiting)

    def snapshot(self):
        return {
            "active": self.active,
            "waiting": self.waiting,
            "maximum_active": self.max_active,
            "maximum_waiting": self.max_waiting,
        }

    def _handoff(self):
        while self._waiting and self.active < self.max_active:
            waiter = self._waiting.popleft()
            if waiter.future.cancelled() or waiter.state != "queued":
                continue
            if waiter.deadline <= self._loop.time():
                waiter.state = "expired"
                waiter.future.set_result(False)
                continue
            waiter.state = "granted"
            self.active += 1
            waiter.future.set_result(True)

    def _release(self, waiter):
        if waiter.state == "granted":
            waiter.state = "released"
            self.active -= 1
            self._handoff()
        elif waiter.state == "queued":
            waiter.state = "cancelled"
            self._waiting.remove(waiter)
            waiter.future.cancel()
            self._handoff()

    async def acquire(self, deadline: float) -> Lease:
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        elif self._loop is not loop:
            raise RuntimeError("scheduler must stay on its owning event loop")
        if deadline <= loop.time():
            raise TimeoutError("request deadline expired before admission")
        waiter = _Waiter(loop.create_future(), deadline)
        if self.active < self.max_active and not self._waiting:
            waiter.state = "granted"
            self.active += 1
            return Lease(self, waiter)
        if len(self._waiting) >= self.max_waiting:
            raise QueueFull("inference request queue is full")
        self._waiting.append(waiter)
        try:
            async with asyncio.timeout_at(deadline):
                granted = await asyncio.shield(waiter.future)
            if not granted:
                raise TimeoutError("request deadline expired while waiting")
            return Lease(self, waiter)
        except BaseException:
            # Handles a cancellation racing with a grant, returning the slot
            # exactly once before the next waiter is awakened.
            self._release(waiter)
            raise
