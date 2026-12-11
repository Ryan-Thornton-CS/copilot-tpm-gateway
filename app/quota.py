"""Single-event-loop quota coordination for one configured upstream pool."""

import asyncio
import math
import time
from collections import OrderedDict, deque
from collections.abc import Callable
from dataclasses import dataclass


class QueueFull(Exception):
    """No pending admission slot was available."""


class QueueTimeout(Exception):
    """The request's admission deadline expired."""


@dataclass(eq=False, slots=True)
class Waiter:
    priority: int
    queued_at: float
    ready: asyncio.Event


class Permit:
    """Owns a concurrency slot and its rolling-budget reservation."""

    def __init__(self, coordinator: "Coordinator", cost: int):
        self._coordinator = coordinator
        self._cost = cost
        self._released = False

    def release(self, actual: int | None = None, *, rejected: bool = False) -> None:
        if self._released:
            return
        self._released = True
        self._coordinator._release(self._cost, 0 if rejected else actual)


class Coordinator:
    """Highest-priority admission with FIFO ties and aging for fresh requests.

    State changes do not await, so admission, extension and release are atomic
    relative to other tasks on this event loop. Notify the selected head and
    let the oldest fresh request set its own aging timer.
    """

    def __init__(
        self,
        *,
        capacity: int | None,
        concurrency: int,
        pending: int,
        spacing: float,
        fresh_priority_after: float = 30,
        clock: Callable[[], float] = time.monotonic,
        window: float = 60,
    ):
        self._capacity = capacity
        self._concurrency = concurrency
        self._max_pending = pending
        self._spacing = spacing
        self._fresh_priority_after = fresh_priority_after
        self._window = window
        self.clock = clock
        self._active = 0
        self._reserved = 0
        self._spent = 0
        self._completed: deque[tuple[float, int]] = deque()
        self._pending: dict[int, OrderedDict[Waiter, None]] = {}
        self._queued = 0
        # The gateway derives priorities from the attempt number (0–99).
        # One bit per nonempty bucket makes highest-priority lookup constant-sized.
        self._pending_priorities = 0
        self._cooldown_until = -math.inf
        self._next_admission = -math.inf
        self._pace_backlog = False

    async def acquire(
        self, cost: int, *, deadline: float, not_before: float = 0, priority: int = 0
    ) -> Permit:
        cost = max(0, cost) if self._capacity is not None else 0
        now = self.clock()
        if now >= deadline:
            raise QueueTimeout
        queued = self._queued
        head = self._head(now)
        goes_first = head is None or (
            priority > head.priority and (head.priority != 0 or now < self._fresh_priority_at(head))
        )
        if goes_first and self._ready_at(now, cost, not_before) <= now:
            if not queued:
                self._pace_backlog = False  # No backlog remains to drain.
            return self._admit(now, cost, remaining=queued)
        if queued >= self._max_pending:
            raise QueueFull

        ticket = Waiter(priority, now, asyncio.Event())
        queue = self._pending.get(priority)
        if queue is None:
            queue = self._pending[priority] = OrderedDict()
            self._pending_priorities |= 1 << priority
        queue[ticket] = None
        self._queued += 1
        try:
            while True:
                now = self.clock()
                if now >= deadline:
                    raise QueueTimeout
                wake_at = deadline
                if self._head(now) is ticket:
                    ready_at = self._ready_at(now, cost, not_before)
                    if ready_at <= now:
                        return self._admit(now, cost, remaining=self._queued - 1)
                    wake_at = min(wake_at, ready_at)
                if priority == 0 and self._oldest_fresh() is ticket:
                    aging_at = self._fresh_priority_at(ticket)
                    if now < aging_at:
                        wake_at = min(wake_at, aging_at)

                ticket.ready.clear()
                try:
                    async with asyncio.timeout(wake_at - now):
                        await ticket.ready.wait()
                except TimeoutError:
                    # Aging, pacing, or quota may have changed before the deadline.
                    continue
        finally:
            was_first = next(iter(queue)) is ticket
            del queue[ticket]
            self._queued -= 1
            if not queue:
                del self._pending[priority]
                self._pending_priorities &= ~(1 << priority)
            if was_first:
                self._wake_waiters()

    def cooldown(self, until: float) -> None:
        """Extend the provider-wide cooldown to an absolute monotonic time."""
        if until > self._cooldown_until:
            self._cooldown_until = until
            self._pace_backlog = True
            self._wake_waiters()

    def snapshot(self) -> dict[str, int | float | None]:
        now = self.clock()
        self._expire(now)
        estimated = self._spent + self._reserved
        fresh = self._oldest_fresh()
        return {
            "active": self._active,
            "queued": self._queued,
            "oldest_fresh_queue_wait_seconds": now - fresh.queued_at if fresh else 0,
            "reserved_tokens": self._reserved,
            "estimated_tokens": estimated,
            "cooldown_seconds": max(0.0, self._cooldown_until - now),
            "capacity": self._capacity,
            "utilization": estimated / self._capacity if self._capacity else None,
        }

    def _ready_at(self, now: float, cost: int, not_before: float) -> float:
        if self._active >= self._concurrency:
            return math.inf
        time_barrier = max(now, not_before, self._cooldown_until, self._next_admission)
        if self._capacity is None or cost == 0:
            return time_barrier

        self._expire(now)
        # An oversized estimate cannot fit even when idle. Give it the
        # whole available budget when empty, instead of blocking FIFO forever.
        required = min(cost, self._capacity)
        missing = required + self._reserved + self._spent - self._capacity
        if missing <= 0:
            return time_barrier
        self._pace_backlog = True
        if missing > self._spent:
            return math.inf  # An active reservation must be released first.
        for expires_at, tokens in self._completed:
            missing -= tokens
            if missing <= 0:
                return max(time_barrier, expires_at)
        return math.inf

    def _admit(self, now: float, cost: int, *, remaining: int) -> Permit:
        self._active += 1
        self._reserved += cost
        if self._pace_backlog:
            self._next_admission = now + self._spacing
            self._pace_backlog = remaining > 0
        return Permit(self, cost)

    def _release(self, cost: int, actual: int | None) -> None:
        self._active -= 1
        self._reserved -= cost
        if self._capacity is not None:
            now = self.clock()
            self._expire(now)
            tokens = cost if actual is None else max(0, actual)
            if tokens:
                self._spent += tokens
                self._completed.append((now + self._window, tokens))
        self._wake_waiters()

    def _expire(self, now: float) -> None:
        while self._completed and self._completed[0][0] <= now:
            _, tokens = self._completed.popleft()
            self._spent -= tokens

    def _oldest_fresh(self) -> Waiter | None:
        fresh = self._pending.get(0)
        return next(iter(fresh)) if fresh else None

    def _fresh_priority_at(self, fresh: Waiter) -> float:
        return fresh.queued_at + self._fresh_priority_after

    def _head(self, now: float) -> Waiter | None:
        fresh = self._oldest_fresh()
        if fresh is not None and now >= self._fresh_priority_at(fresh):
            return fresh
        if not self._pending_priorities:
            return None
        highest = self._pending_priorities.bit_length() - 1
        return next(iter(self._pending[highest]))

    def _wake_waiters(self) -> None:
        if not self._queued:
            return
        head = self._head(self.clock())
        if head is not None:
            head.ready.set()
        fresh = self._oldest_fresh()
        if fresh is not None and fresh is not head:
            fresh.ready.set()
