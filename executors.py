"""Execution backends and importable worker functions for spawn processes."""

from __future__ import annotations

import hashlib
import time
from concurrent.futures import Executor, ProcessPoolExecutor, ThreadPoolExecutor
from typing import Any

from .errors import PermanentJobError, RetryableJobError
from .models import JobKind


def fibonacci(n: int) -> int:
    """Iterative CPU-bound Fibonacci implementation."""

    if n < 0:
        raise ValueError("n must be non-negative")
    a, b = 0, 1
    for _ in range(n):
        a, b = b, a + b
    return a


def cpu_operation(operation: str, payload: dict[str, Any]) -> Any:
    """Process-safe dispatch for CPU work."""

    if operation == "fibonacci":
        return fibonacci(int(payload.get("n", 30)))
    if operation == "hash":
        rounds = int(payload.get("rounds", 100_000))
        value = str(payload.get("value", "advanced-concurrency")).encode()
        digest = value
        for _ in range(rounds):
            digest = hashlib.sha256(digest).digest()
        return digest.hex()
    if operation == "prime_count":
        limit = int(payload.get("limit", 10_000))
        return sum(1 for number in range(2, limit) if _is_prime(number))
    raise PermanentJobError(f"unknown CPU operation: {operation}")


def _is_prime(number: int) -> bool:
    if number < 2:
        return False
    if number == 2:
        return True
    if number % 2 == 0:
        return False
    divisor = 3
    while divisor * divisor <= number:
        if number % divisor == 0:
            return False
        divisor += 2
    return True


def thread_operation(operation: str, payload: dict[str, Any]) -> Any:
    """Thread-safe dispatch for blocking or simulated I/O work."""

    if operation == "sleep":
        duration = float(payload.get("seconds", 0.02))
        time.sleep(duration)
        return {"slept": duration}
    if operation == "echo":
        time.sleep(float(payload.get("latency", 0.005)))
        return payload.get("value")
    if operation == "flaky":
        failures_left = int(payload.get("failures", 0))
        attempt = int(payload.get("attempt", 1))
        if attempt <= failures_left:
            raise RetryableJobError(f"transient failure on attempt {attempt}")
        return {"attempt": attempt, "recovered": True}
    if operation == "permanent_failure":
        raise PermanentJobError(str(payload.get("message", "permanent failure")))
    raise PermanentJobError(f"unknown thread operation: {operation}")


def dispatch_sync(kind: JobKind, operation: str, payload: dict[str, Any]) -> Any:
    """Top-level process-picklable dispatcher."""

    if kind is JobKind.CPU:
        return cpu_operation(operation, payload)
    return thread_operation(operation, payload)


class ExecutionBackends:
    """Own and close thread/process pools; never expose raw lifecycle details."""

    def __init__(self, thread_workers: int, process_workers: int, mp_context) -> None:
        self.threads = ThreadPoolExecutor(max_workers=thread_workers, thread_name_prefix="job-thread")
        self.processes = ProcessPoolExecutor(max_workers=process_workers, mp_context=mp_context)

    def executor_for(self, kind: JobKind) -> Executor:
        return self.processes if kind is JobKind.CPU else self.threads

    def shutdown(self, cancel_futures: bool = True) -> None:
        self.threads.shutdown(wait=True, cancel_futures=cancel_futures)
        self.processes.shutdown(wait=True, cancel_futures=cancel_futures)
