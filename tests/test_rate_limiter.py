"""Tests for the API rate limiter."""
import time

import pytest

from src.ingestion.rate_limiter import RateLimiter


def test_rejects_non_positive_rate():
    with pytest.raises(ValueError):
        RateLimiter(0)


def test_first_call_does_not_block():
    rl = RateLimiter(10)
    assert rl.acquire() == 0.0


def test_second_call_waits_min_interval():
    rl = RateLimiter(20)  # 50 ms min interval
    rl.acquire()
    start = time.monotonic()
    slept = rl.acquire()
    elapsed = time.monotonic() - start
    assert slept > 0
    assert elapsed >= 0.045  # ~0.05s, allow scheduler slack


def test_throughput_is_capped():
    rl = RateLimiter(50)  # 20 ms apart
    start = time.monotonic()
    for _ in range(5):
        rl.acquire()
    # 5 calls => at least 4 intervals of 20 ms = 80 ms
    assert time.monotonic() - start >= 0.07
