"""Standard-library tests for the advanced concurrency platform."""

from __future__ import annotations

import asyncio
import random
import tempfile
import unittest
from pathlib import Path

from advanced_concurrency.backoff import retry_delay
from advanced_concurrency.circuit_breaker import AsyncCircuitBreaker, CircuitState
from advanced_concurrency.errors import CircuitOpenError, PermanentJobError
from advanced_concurrency.executors import cpu_operation
from advanced_concurrency.models import JobKind, JobSpec, JobState, RetryPolicy, SchedulerConfig
from advanced_concurrency.persistence import SQLiteJobRepository
from advanced_concurrency.rate_limiter import AsyncTokenBucketLimiter
from advanced_concurrency.scheduler import AdvancedScheduler


class TestBackoff(unittest.TestCase):
    def test_bounded_deterministic_jitter(self) -> None:
        policy = RetryPolicy(base_delay=1, max_delay=3, jitter=0)
        self.assertEqual(retry_delay(policy, 1, rng=random.Random(1)), 1)
        self.assertEqual(retry_delay(policy, 5, rng=random.Random(1)), 3)


class TestPersistence(unittest.TestCase):
    def test_recover_running_jobs(self) -> None:
        repository = SQLiteJobRepository(":memory:")
        spec = JobSpec("recover-me", JobKind.IO, "echo", {"value": 1})
        repository.insert(spec)
        repository.transition(spec.job_id, JobState.RUNNING, attempt=1)
        recovered = repository.recover_interrupted()
        self.assertEqual(recovered[0].state, JobState.QUEUED)
        repository.close()


class TestAsyncPrimitives(unittest.TestCase):
    def test_circuit_breaker_opens_and_recovers(self) -> None:
        async def scenario() -> None:
            breaker = AsyncCircuitBreaker(failure_threshold=1, recovery_seconds=0.001)
            async def fail():
                raise RuntimeError("boom")
            with self.assertRaises(RuntimeError):
                await breaker.execute(fail)
            self.assertEqual(breaker.state, CircuitState.OPEN)
            with self.assertRaises(CircuitOpenError):
                await breaker.before_call()
            await asyncio.sleep(0.002)
            await breaker.before_call()
            await breaker.record_success()
            self.assertEqual(breaker.state, CircuitState.CLOSED)
        asyncio.run(scenario())

    def test_limiter_is_cancellable(self) -> None:
        async def scenario() -> None:
            limiter = AsyncTokenBucketLimiter(rate_per_second=1, burst=1)
            await limiter.acquire()
            task = asyncio.create_task(limiter.acquire())
            await asyncio.sleep(0.001)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        asyncio.run(scenario())


class TestScheduler(unittest.TestCase):
    def test_mixed_job_lifecycle(self) -> None:
        async def scenario() -> None:
            repository = SQLiteJobRepository(":memory:")
            config = SchedulerConfig(
                async_workers=2,
                thread_workers=2,
                process_workers=1,
                default_rate_per_second=1_000,
                default_burst=10,
                circuit_failure_threshold=10,
            )
            async with AdvancedScheduler(repository, config) as scheduler:
                await scheduler.submit(JobSpec("ok", JobKind.IO, "echo", {"value": "done"}))
                await scheduler.submit(JobSpec(
                    "retry", JobKind.FLAKY, "flaky", {"failures": 1},
                    retry=RetryPolicy(max_attempts=2, base_delay=0.001, jitter=0),
                ))
                await scheduler.submit(JobSpec(
                    "bad", JobKind.IO, "permanent_failure", {},
                    retry=RetryPolicy(max_attempts=2, jitter=0),
                ))
                await scheduler.run_until_idle()
                self.assertEqual((await scheduler.get("ok")).state, JobState.SUCCEEDED)
                self.assertEqual((await scheduler.get("retry")).state, JobState.SUCCEEDED)
                self.assertEqual((await scheduler.get("retry")).attempt, 2)
                self.assertEqual((await scheduler.get("bad")).state, JobState.FAILED)
                self.assertEqual(scheduler.snapshot().active, 0)
            repository.close()
        asyncio.run(scenario())


class TestCPU(unittest.TestCase):
    def test_cpu_operation_is_importable(self) -> None:
        self.assertEqual(cpu_operation("fibonacci", {"n": 10}), 55)
        self.assertEqual(cpu_operation("prime_count", {"limit": 20}), 8)


if __name__ == "__main__":
    unittest.main()
