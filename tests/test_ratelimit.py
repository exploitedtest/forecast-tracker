"""Token bucket paces to its configured rate using an injected fake clock."""
import asyncio

import pytest

from app.ratelimit import TokenBucket


class FakeClock:
    """Time only advances when the limiter sleeps, so a test runs instantly
    while still exercising real refill math."""

    def __init__(self):
        self.t = 0.0

    def time(self):
        return self.t

    async def sleep(self, seconds):
        self.t += seconds


def test_capacity_worth_of_tokens_is_free_then_paces_to_rate():
    clock = FakeClock()
    bucket = TokenBucket(2.0, capacity=2.0, time_fn=clock.time, sleep=clock.sleep)

    async def run():
        for _ in range(6):
            await bucket.acquire()

    asyncio.run(run())
    # 2 free (capacity), then 4 more at 2/s = 2.0s of (simulated) waiting.
    assert clock.t == pytest.approx(2.0, abs=1e-9)


def test_burst_within_capacity_does_not_wait():
    clock = FakeClock()
    bucket = TokenBucket(5.0, capacity=3.0, time_fn=clock.time, sleep=clock.sleep)

    async def run():
        for _ in range(3):
            await bucket.acquire()

    asyncio.run(run())
    assert clock.t == 0.0


def test_acquire_more_than_capacity_is_rejected():
    bucket = TokenBucket(1.0, capacity=1.0)
    with pytest.raises(ValueError):
        asyncio.run(bucket.acquire(2.0))


def test_rate_must_be_positive():
    with pytest.raises(ValueError):
        TokenBucket(0)
