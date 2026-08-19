"""Cancellation-safe asynchronous token-bucket rate limiting."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass


@dataclass(slots=True)
class _Bucket:
    rate: float
    capacity: float
    tokens: float
    updated_at: float


class AsyncTokenBucketLimiter:
    """A per-key token bucket that never blocks the event-loop thread."""

    def __init__(self, rate_per_second: float, burst: int) -> None:
        if rate_per_second <= 0 or burst < 1:
            raise ValueError("rate_per_second must be positive and burst must be >= 1")
        self._default_rate = rate_per_second
        self._default_burst = float(burst)
        self._buckets: dict[str, _Bucket] = {}
        self._lock = asyncio.Lock()

    async def acquire(self, key: str = "default", tokens: float = 1.0) -> None:
        if tokens <= 0:
            raise ValueError("tokens must be positive")
        while True:
            async with self._lock:
                now = time.monotonic()
                bucket = self._buckets.setdefault(
                    key,
                    _Bucket(self._default_rate, self._default_burst, self._default_burst, now),
                )
                elapsed = max(0.0, now - bucket.updated_at)
                bucket.tokens = min(bucket.capacity, bucket.tokens + elapsed * bucket.rate)
                bucket.updated_at = now
                if bucket.tokens >= tokens:
                    bucket.tokens -= tokens
                    return
                wait_for = (tokens - bucket.tokens) / bucket.rate
            # Do not hold the lock while sleeping. If the caller is cancelled,
            # asyncio.sleep raises CancelledError and no token is lost.
            await asyncio.sleep(wait_for)

    async def configure(self, key: str, rate_per_second: float, burst: int) -> None:
        if rate_per_second <= 0 or burst < 1:
            raise ValueError("invalid bucket configuration")
        async with self._lock:
            now = time.monotonic()
            self._buckets[key] = _Bucket(rate_per_second, float(burst), float(burst), now)
