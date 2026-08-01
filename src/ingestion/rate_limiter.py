"""A small thread-safe rate limiter for polite API access.

Enforces a minimum interval between calls so we never exceed a configured
number of requests per second against the ChEMBL web service.
"""
from __future__ import annotations

import threading
import time


class RateLimiter:
    """Token-free min-interval limiter.

    Example: ``RateLimiter(5)`` allows at most 5 calls per second by sleeping
    just enough between successive ``acquire()`` calls.
    """

    def __init__(self, max_per_second: float):
        if max_per_second <= 0:
            raise ValueError("max_per_second must be > 0")
        self._min_interval = 1.0 / max_per_second
        self._lock = threading.Lock()
        self._next_allowed = 0.0

    def acquire(self) -> float:
        """Block until the next call is allowed. Returns the seconds slept."""
        with self._lock:
            now = time.monotonic()
            wait = self._next_allowed - now
            if wait > 0:
                time.sleep(wait)
                slept = wait
            else:
                slept = 0.0
            self._next_allowed = max(now, self._next_allowed) + self._min_interval
            return slept
