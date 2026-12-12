import asyncio

import pytest

from llmgateway.scheduler import QueueFull, Scheduler


def test_fifo_capacity_and_idempotent_release():
    async def scenario():
        scheduler = Scheduler()
        deadline = asyncio.get_running_loop().time() + 5
        first = await scheduler.acquire(deadline)
        second = asyncio.create_task(scheduler.acquire(deadline))
        third = asyncio.create_task(scheduler.acquire(deadline))
        await asyncio.sleep(0)
        assert scheduler.snapshot() == {
            "active": 1,
            "waiting": 2,
            "maximum_active": 1,
            "maximum_waiting": 2,
        }
        with pytest.raises(QueueFull):
            await scheduler.acquire(deadline)
        first.release()
        first.release()
        lease_two = await second
        assert not third.done()
        assert scheduler.active == 1
        lease_two.release()
        lease_three = await third
        lease_three.release()
        assert scheduler.active == scheduler.waiting == 0

    asyncio.run(scenario())


def test_queued_deadline_and_cancellation_release_queue_space():
    async def scenario():
        scheduler = Scheduler()
        loop = asyncio.get_running_loop()
        lease = await scheduler.acquire(loop.time() + 3)
        expired = asyncio.create_task(scheduler.acquire(loop.time() + 0.01))
        cancelled = asyncio.create_task(scheduler.acquire(loop.time() + 3))
        await asyncio.sleep(0)
        cancelled.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled
        with pytest.raises(TimeoutError):
            await expired
        assert scheduler.waiting == 0
        lease.release()
        recovered = await scheduler.acquire(loop.time() + 3)
        recovered.release()
        assert scheduler.active == 0

    asyncio.run(scenario())


def test_cancellation_racing_with_grant_never_leaks_active_slot():
    async def scenario():
        scheduler = Scheduler()
        deadline = asyncio.get_running_loop().time() + 3
        first = await scheduler.acquire(deadline)
        pending = asyncio.create_task(scheduler.acquire(deadline))
        await asyncio.sleep(0)
        first.release()
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        assert scheduler.active == scheduler.waiting == 0

    asyncio.run(scenario())


def test_expired_before_admission_and_handoff():
    async def scenario():
        scheduler = Scheduler()
        loop = asyncio.get_running_loop()
        with pytest.raises(TimeoutError):
            await scheduler.acquire(loop.time() - 1)
        first = await scheduler.acquire(loop.time() + 3)
        pending = asyncio.create_task(scheduler.acquire(loop.time() + 0.01))
        await asyncio.sleep(0)
        # Deliberately stop the loop briefly to exercise expiry during synchronous handoff.
        import time

        time.sleep(0.02)
        first.release()
        with pytest.raises(TimeoutError):
            await pending
        assert scheduler.active == 0

    asyncio.run(scenario())


@pytest.mark.parametrize("active,waiting", [(0, 2), (5, 2), (True, 2), (1, -1), (1, 21), (1, True)])
def test_invalid_scheduler_bounds(active, waiting):
    with pytest.raises(ValueError):
        Scheduler(active, waiting)
