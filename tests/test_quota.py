import asyncio
import time
from itertools import pairwise
from unittest import IsolatedAsyncioTestCase

from app.quota import Coordinator, QueueFull, QueueTimeout


class CoordinatorTests(IsolatedAsyncioTestCase):
    async def test_higher_priority_runs_first_and_equal_priority_stays_fifo(self):
        quota = Coordinator(capacity=None, concurrency=1, pending=5, spacing=0)
        deadline = time.monotonic() + 2
        active = await quota.acquire(0, deadline=deadline)
        order = []

        async def request(name, priority):
            permit = await quota.acquire(0, deadline=deadline, priority=priority)
            order.append(name)
            permit.release()

        entries = [("fresh", 0), ("a", 1), ("b", 1), ("c", 2), ("d", 3)]
        tasks = [asyncio.create_task(request(name, priority)) for name, priority in entries]
        await asyncio.sleep(0)
        self.assertEqual(quota.snapshot()["queued"], 5)
        active.release()
        await asyncio.gather(*tasks)
        self.assertEqual(order, ["d", "c", "a", "b", "fresh"])

    async def test_cancelling_highest_bucket_and_middle_waiter_preserves_fifo(self):
        quota = Coordinator(capacity=None, concurrency=1, pending=5, spacing=0)
        deadline = time.monotonic() + 2
        active = await quota.acquire(0, deadline=deadline)
        order = []

        async def request(name, priority):
            permit = await quota.acquire(0, deadline=deadline, priority=priority)
            order.append(name)
            permit.release()

        entries = [("fresh", 0), ("first", 2), ("middle", 2), ("last", 2), ("highest", 99)]
        tasks = {name: asyncio.create_task(request(name, priority)) for name, priority in entries}
        await asyncio.sleep(0)
        for name in ("highest", "middle"):
            task = tasks.pop(name)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

        self.assertEqual(quota.snapshot()["queued"], 3)
        active.release()
        await asyncio.gather(*tasks.values())
        self.assertEqual(order, ["first", "last", "fresh"])
        self.assertEqual(quota.snapshot()["queued"], 0)

    async def test_aged_fresh_requests_go_first_without_resetting_retry_priority(self):
        now = 100.0
        quota = Coordinator(capacity=None, concurrency=1, pending=5, spacing=0, clock=lambda: now)
        deadline = now + 60
        active = await quota.acquire(0, deadline=deadline)
        order = []

        async def request(name, priority):
            permit = await quota.acquire(0, deadline=deadline, priority=priority)
            order.append(name)
            permit.release()

        tasks = [
            asyncio.create_task(request(name, priority))
            for name, priority in [("old-fresh", 0), ("first-retry", 1), ("third-retry", 3)]
        ]
        await asyncio.sleep(0)
        now += 25
        tasks.append(asyncio.create_task(request("new-fresh", 0)))
        await asyncio.sleep(0)
        now += 5
        self.assertEqual(quota.snapshot()["oldest_fresh_queue_wait_seconds"], 30)
        active.release()
        await request("fourth-retry", 4)
        await asyncio.gather(*tasks)
        self.assertEqual(
            order, ["old-fresh", "fourth-retry", "third-retry", "first-retry", "new-fresh"]
        )
        self.assertEqual(quota.snapshot()["oldest_fresh_queue_wait_seconds"], 0)

    async def test_aging_wakes_fresh_request_while_queue_head_waits_for_backoff(self):
        quota = Coordinator(
            capacity=None, concurrency=1, pending=2, spacing=0, fresh_priority_after=0.02
        )
        now = time.monotonic()
        retry = asyncio.create_task(
            quota.acquire(0, deadline=now + 2, not_before=now + 0.25, priority=2)
        )
        await asyncio.sleep(0)
        try:
            fresh = await quota.acquire(0, deadline=now + 2)
            self.assertFalse(retry.done())
            fresh.release()
        finally:
            retry.cancel()
            await asyncio.gather(retry, return_exceptions=True)

    async def test_idle_budget_does_not_space_requests(self):
        quota = Coordinator(capacity=540_000, concurrency=20, pending=10, spacing=60)
        deadline = time.monotonic() + 1
        for _ in range(3):
            permit = await quota.acquire(100, deadline=deadline)
            permit.release(100)
        self.assertEqual(quota.snapshot()["estimated_tokens"], 300)

    async def test_shared_cooldown_can_extend_and_release_in_fifo_order(self):
        quota = Coordinator(capacity=None, concurrency=10, pending=10, spacing=0.02)
        started = []

        async def request(number):
            permit = await quota.acquire(0, deadline=time.monotonic() + 2)
            started.append((number, time.monotonic()))
            permit.release()

        quota.cooldown(time.monotonic() + 0.04)
        requests = [asyncio.create_task(request(number)) for number in range(5)]
        await asyncio.sleep(0)
        self.assertEqual(quota.snapshot()["queued"], 5)
        extension = time.monotonic() + 0.07
        quota.cooldown(extension)
        quota.cooldown(extension - 0.02)
        await asyncio.gather(*requests)

        self.assertEqual([number for number, _ in started], list(range(5)))
        self.assertGreaterEqual(started[0][1], extension)
        for (_, earlier), (_, later) in pairwise(started):
            self.assertGreaterEqual(later - earlier, 0.019)
        self.assertEqual(quota.snapshot()["active"], 0)

    async def test_reconciliation_creates_debt_and_rejections_release_it(self):
        quota = Coordinator(capacity=20, concurrency=2, pending=2, spacing=0, window=0.05)
        deadline = time.monotonic() + 2
        first = await quota.acquire(10, deadline=deadline)
        self.assertEqual(quota.snapshot()["reserved_tokens"], 10)
        # Authoritative usage supersedes the reservation even when above capacity.
        settled_at = time.monotonic()
        first.release(25)
        first.release()  # Closing the same permit twice does not alter accounting.
        self.assertEqual(quota.snapshot()["estimated_tokens"], 25)
        second = await quota.acquire(10, deadline=deadline)
        self.assertGreaterEqual(time.monotonic() - settled_at, 0.05)
        second.release(12, rejected=True)
        self.assertEqual(quota.snapshot()["estimated_tokens"], 0)

    async def test_active_estimate_persists_beyond_rolling_window(self):
        now = iter([0, 120]).__next__
        quota = Coordinator(capacity=20, concurrency=2, pending=2, spacing=0, clock=now)
        await quota.acquire(12, deadline=150)
        self.assertEqual(quota.snapshot()["estimated_tokens"], 12)

    async def test_oversized_head_eventually_runs_before_small_request(self):
        quota = Coordinator(capacity=20, concurrency=3, pending=3, spacing=0)
        deadline = time.monotonic() + 2
        first = await quota.acquire(10, deadline=deadline)
        oversized = asyncio.create_task(quota.acquire(25, deadline=deadline))
        small = asyncio.create_task(quota.acquire(1, deadline=deadline))
        await asyncio.sleep(0)
        self.assertEqual(quota.snapshot()["queued"], 2)
        self.assertFalse(small.done())
        first.release(rejected=True)
        oversized_permit = await oversized
        self.assertEqual(quota.snapshot()["reserved_tokens"], 25)
        self.assertFalse(small.done())
        oversized_permit.release(rejected=True)
        (await small).release()

    async def test_backpressure_and_cancellation_clean_up(self):
        quota = Coordinator(capacity=None, concurrency=1, pending=1, spacing=0)
        deadline = time.monotonic() + 2
        first = await quota.acquire(0, deadline=deadline)
        queued = asyncio.create_task(quota.acquire(0, deadline=deadline))
        await asyncio.sleep(0)
        with self.assertRaises(QueueFull):
            await quota.acquire(0, deadline=deadline)
        queued.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await queued
        self.assertEqual(quota.snapshot()["queued"], 0)
        with self.assertRaises(QueueTimeout):
            await quota.acquire(0, deadline=time.monotonic() + 0.01)
        first.release()
        (await quota.acquire(0, deadline=deadline)).release()
        self.assertEqual(quota.snapshot()["active"], 0)

    async def test_retry_not_before_is_a_minimum(self):
        quota = Coordinator(capacity=None, concurrency=1, pending=1, spacing=0)
        now = time.monotonic()
        not_before = now + 0.02
        quota.cooldown(now + 0.01)
        permit = await quota.acquire(0, deadline=now + 2, not_before=not_before)
        self.assertGreaterEqual(time.monotonic(), not_before)
        permit.release()
