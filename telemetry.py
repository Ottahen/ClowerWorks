"""Low-overhead, thread-safe observability primitives."""

from __future__ import annotations

import threading
import time
from collections import Counter, deque
from dataclasses import asdict
from typing import Any

from .models import Event, MetricsSnapshot


class Metrics:
    """A lock-protected metrics registry safe for worker threads and callbacks."""

    def __init__(self, event_limit: int = 2_000) -> None:
        self._lock = threading.RLock()
        self._counts: Counter[str] = Counter()
        self._latencies: deque[float] = deque(maxlen=10_000)
        self._events: deque[Event] = deque(maxlen=event_limit)
        self._active = 0

    def increment(self, name: str, amount: int = 1) -> None:
        with self._lock:
            self._counts[name] += amount

    def mark_started(self) -> None:
        with self._lock:
            self._active += 1
            self._counts["started"] += 1

    def mark_finished(self, latency: float, outcome: str) -> None:
        with self._lock:
            self._active = max(0, self._active - 1)
            self._latencies.append(latency)
            self._counts[outcome] += 1

    def record(self, event_type: str, job_id: str | None = None, **fields: Any) -> None:
        with self._lock:
            self._events.append(Event(time.time(), event_type, job_id, fields))

    def snapshot(self) -> MetricsSnapshot:
        with self._lock:
            average = sum(self._latencies) / len(self._latencies) if self._latencies else 0.0
            return MetricsSnapshot(
                submitted=self._counts["submitted"],
                started=self._counts["started"],
                succeeded=self._counts["succeeded"],
                failed=self._counts["failed"],
                retried=self._counts["retried"],
                cancelled=self._counts["cancelled"],
                timed_out=self._counts["timed_out"],
                circuit_rejected=self._counts["circuit_rejected"],
                average_latency=average,
                active=self._active,
            )

    def events(self) -> list[Event]:
        with self._lock:
            return list(self._events)

    def as_dict(self) -> dict[str, Any]:
        snapshot = self.snapshot()
        return asdict(snapshot)
