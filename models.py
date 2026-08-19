"""Immutable domain models for the orchestration engine."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any


class JobKind(StrEnum):
    IO = "io"
    CPU = "cpu"
    FLAKY = "flaky"


class JobState(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    RETRY_WAIT = "retry_wait"
    FAILED = "failed"
    CANCELLED = "cancelled"


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    max_attempts: int = 3
    base_delay: float = 0.05
    max_delay: float = 2.0
    jitter: float = 0.25

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if self.base_delay < 0 or self.max_delay < 0:
            raise ValueError("retry delays cannot be negative")
        if self.max_delay < self.base_delay:
            raise ValueError("max_delay must be >= base_delay")
        if not 0 <= self.jitter <= 1:
            raise ValueError("jitter must be between 0 and 1")


@dataclass(frozen=True, slots=True)
class JobSpec:
    job_id: str
    kind: JobKind
    operation: str
    payload: dict[str, Any] = field(default_factory=dict)
    priority: int = 100
    timeout: float = 5.0
    retry: RetryPolicy = field(default_factory=RetryPolicy)
    rate_key: str = "default"
    circuit_key: str = "default"

    def __post_init__(self) -> None:
        if not self.job_id:
            raise ValueError("job_id is required")
        if self.priority < 0:
            raise ValueError("priority cannot be negative")
        if self.timeout <= 0:
            raise ValueError("timeout must be positive")


@dataclass(slots=True)
class JobRecord:
    job_id: str
    state: JobState
    kind: JobKind
    operation: str
    payload: dict[str, Any]
    priority: int
    timeout: float
    max_attempts: int
    attempt: int = 0
    result: Any = None
    error: str | None = None
    created_at: float = 0.0
    updated_at: float = 0.0
    next_run_at: float = 0.0


@dataclass(frozen=True, slots=True)
class Event:
    timestamp: float
    event_type: str
    job_id: str | None
    fields: dict[str, Any]


@dataclass(frozen=True, slots=True)
class MetricsSnapshot:
    submitted: int
    started: int
    succeeded: int
    failed: int
    retried: int
    cancelled: int
    timed_out: int
    circuit_rejected: int
    average_latency: float
    active: int


@dataclass(frozen=True, slots=True)
class SchedulerConfig:
    async_workers: int = 4
    thread_workers: int = 8
    process_workers: int = 2
    queue_size: int = 10_000
    default_rate_per_second: float = 50.0
    default_burst: int = 10
    circuit_failure_threshold: int = 3
    circuit_recovery_seconds: float = 0.5

    def __post_init__(self) -> None:
        if min(self.async_workers, self.thread_workers, self.process_workers) < 1:
            raise ValueError("worker counts must be >= 1")
        if self.queue_size < 1:
            raise ValueError("queue_size must be >= 1")
        if self.default_rate_per_second <= 0 or self.default_burst < 1:
            raise ValueError("rate limiter defaults are invalid")
