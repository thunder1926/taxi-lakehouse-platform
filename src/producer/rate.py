"""Small monotonic-clock rate limiter."""

from __future__ import annotations

import time
from collections.abc import Callable


class RateLimiter:
    def __init__(self, events_per_second: float, clock: Callable[[], float] = time.monotonic,
                 sleeper: Callable[[float], None] = time.sleep) -> None:
        if events_per_second <= 0:
            raise ValueError("events_per_second must be positive")
        self.interval = 1.0 / events_per_second
        self.clock = clock
        self.sleeper = sleeper
        self.next_at: float | None = None

    def wait(self) -> None:
        now = self.clock()
        if self.next_at is None:
            self.next_at = now + self.interval
        else:
            delay = self.next_at - now
            if delay > 0:
                self.sleeper(delay)
                now = self.clock()
            self.next_at = max(self.next_at + self.interval, now + self.interval)
