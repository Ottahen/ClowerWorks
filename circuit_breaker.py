"""Asynchronous circuit breaker with half-open recovery probes."""

from __future__ import annotations

import asyncio
import time
from enum import StrEnum

from .errors import CircuitOpenError


class CircuitState(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class AsyncCircuitBreaker:
    """Protect a dependency from repeated failures.

    The lock protects state transitions only. The protected operation is never
    executed while the lock is held, preventing lock convoying and deadlocks.
    """

    def __init__(self, failure_threshold: int = 3, recovery_seconds: float = 1.0) -> None:
        if failure_threshold < 1 or recovery_seconds <= 0:
            raise ValueError("invalid circuit breaker configuration")
        self.failure_threshold = failure_threshold
        self.recovery_seconds = recovery_seconds
        self._state = CircuitState.CLOSED
        self._failures = 0
        self._opened_at = 0.0
        self._probe_in_flight = False
        self._lock = asyncio.Lock()

    @property
    def state(self) -> CircuitState:
        return self._state

    async def before_call(self) -> None:
        async with self._lock:
            if self._state is CircuitState.OPEN:
                if time.monotonic() - self._opened_at < self.recovery_seconds:
                    raise CircuitOpenError("circuit is open")
                self._state = CircuitState.HALF_OPEN
            if self._state is CircuitState.HALF_OPEN:
                if self._probe_in_flight:
                    raise CircuitOpenError("half-open recovery probe already in flight")
                self._probe_in_flight = True

    async def record_success(self) -> None:
        async with self._lock:
            self._failures = 0
            self._state = CircuitState.CLOSED
            self._probe_in_flight = False

    async def record_failure(self) -> None:
        async with self._lock:
            self._failures += 1
            self._probe_in_flight = False
            if self._failures >= self.failure_threshold:
                self._state = CircuitState.OPEN
                self._opened_at = time.monotonic()

    async def execute(self, operation):
        """Run an awaitable callable under circuit protection."""

        await self.before_call()
        try:
            result = await operation()
        except asyncio.CancelledError:
            # Cancellation is caller intent, not dependency failure.
            async with self._lock:
                self._probe_in_flight = False
            raise
        except Exception:
            await self.record_failure()
            raise
        else:
            await self.record_success()
            return result
