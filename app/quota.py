"""Single-event-loop quota coordination for one configured upstream pool."""

import asyncio
import math
import time
from collections import deque
from collections.abc import Callable


class QueueFull(Exception):
    """No pending admission slot was available."""


class QueueTimeout(Exception):
    """The request's admission deadline expired."""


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
    """FIFO admission using a rolling local estimate, not the provider's meter.

    State changes do not await, so admission, extension and release are atomic
    relative to other tasks on this event loop. Only the head gets state-change
    notifications; other waiters sleep until promoted or until their deadlines.
    """

    def __init__(
        self,
        *,
        capacity: int | None,
        concurrency: int,
        pending: int,
        spacing: float,
        clock: Callable[[], float] = time.monotonic,
        window: float = 60,
    ):
        self._capacity = capacity
        self._concurrency = concurrency
        self._max_pending = pending
        self._spacing = spacing
        self._window = window
        self.clock = clock
        self._active = 0
        self._reserved = 0
        self._spent = 0
        self._completed: deque[tuple[float, int]] = deque()
        self._pending: deque[asyncio.Event] = deque()
        self._cooldown_until = -math.inf
        self._next_admission = -math.inf
        self._pace_backlog = False

    async def acquire(self, cost: int, *, deadline: float, not_before: float = 0) -> Permit:
        cost = max(0, cost) if self._capacity is not None else 0
        now = self.clock()
        if now >= deadline:
            raise QueueTimeout
        if not self._pending and self._ready_at(now, cost, not_before) <= now:
            self._pace_backlog = False  # No backlog remains to drain.
            return self._admit(now, cost)
        if len(self._pending) >= self._max_pending:
            raise QueueFull

        ticket = asyncio.Event()
        self._pending.append(ticket)
        try:
            while True:
                now = self.clock()
                if now >= deadline:
                    raise QueueTimeout
                wake_at = deadline
                if self._pending[0] is ticket:
                    ready_at = self._ready_at(now, cost, not_before)
                    if ready_at <= now:
                        return self._admit(now, cost)
                    wake_at = min(wake_at, ready_at)

                ticket.clear()
                try:
                    async with asyncio.timeout(wake_at - now):
                        await ticket.wait()
                except TimeoutError:
                    # A pacing slot or budget entry may have expired, rather
                    # than the request deadline. Recompute using the clock.
                    continue
        finally:
            is_head = self._pending[0] is ticket
            self._pending.remove(ticket)
            if is_head:
                self._wake_head()

    def cooldown(self, until: float) -> None:
        """Extend the provider-wide cooldown to an absolute monotonic time."""
        if until > self._cooldown_until:
            self._cooldown_until = until
            self._pace_backlog = True
            self._wake_head()

    def snapshot(self) -> dict[str, int | float | None]:
        now = self.clock()
        self._expire(now)
        estimated = self._spent + self._reserved
        return {
            "active": self._active,
            "queued": len(self._pending),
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

    def _admit(self, now: float, cost: int) -> Permit:
        self._active += 1
        self._reserved += cost
        if self._pace_backlog:
            self._next_admission = now + self._spacing
            # The admitted head is still in _pending until acquire's finally.
            self._pace_backlog = len(self._pending) > 1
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
        self._wake_head()

    def _expire(self, now: float) -> None:
        while self._completed and self._completed[0][0] <= now:
            _, tokens = self._completed.popleft()
            self._spent -= tokens

    def _wake_head(self) -> None:
        if self._pending:
            self._pending[0].set()
