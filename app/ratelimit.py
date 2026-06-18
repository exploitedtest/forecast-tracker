"""A global async token-bucket rate limiter.

weather.gov does not publish a rate limit ("generous for typical use"; exceeding
it returns an error retryable after ~5s), so we cap our own outgoing request rate
to a conservative, configurable value. At 10k locations on a 60-minute interval
the natural rate is ~2.9 req/s; the default budget (4 req/s) sits just above that
with headroom. This bounds *throughput*; the scheduler's worker count bounds
*concurrency* -- two independent limits.
"""
import asyncio
import time
from collections.abc import Awaitable, Callable


class TokenBucket:
    """Classic token bucket. Tokens refill continuously at ``rate`` per second up
    to ``capacity``; :meth:`acquire` waits until a token is available.

    The refill is computed from a monotonic clock on each acquire (no background
    task to manage or cancel). ``time_fn``/``sleep`` are injectable so tests can
    drive it with a fake clock instead of real time.
    """

    def __init__(
        self,
        rate_per_sec: float,
        capacity: float | None = None,
        *,
        time_fn: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        if rate_per_sec <= 0:
            raise ValueError("rate_per_sec must be positive")
        self.rate = rate_per_sec
        # Default capacity allows a 1-second burst, which smooths jitter without
        # letting a long-idle bucket dump a huge backlog of tokens at once.
        self.capacity = capacity if capacity is not None else max(1.0, rate_per_sec)
        self._tokens = self.capacity
        self._time = time_fn
        self._sleep = sleep
        self._last = time_fn()
        # Serialize waiters so the rate holds globally and tokens are handed out
        # in arrival order rather than raced for.
        self._lock = asyncio.Lock()

    def _refill(self) -> None:
        now = self._time()
        elapsed = now - self._last
        self._last = now
        if elapsed > 0:
            self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)

    async def acquire(self, tokens: float = 1.0) -> None:
        if tokens > self.capacity:
            raise ValueError("cannot acquire more tokens than the bucket capacity")
        async with self._lock:
            while True:
                self._refill()
                if self._tokens >= tokens:
                    self._tokens -= tokens
                    return
                deficit = tokens - self._tokens
                await self._sleep(deficit / self.rate)
