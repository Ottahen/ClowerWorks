"""The orchestration engine tying all concurrency controls together."""

from __future__ import annotations

import asyncio
import itertools
import logging
import multiprocessing as mp
import time
from concurrent.futures import Future
from typing import Any

from .backoff import retry_delay
from .circuit_breaker import AsyncCircuitBreaker
from .errors import (
    CircuitOpenError,
    JobCancelledError,
    JobNotFoundError,
    JobTimeoutError,
    PermanentJobError,
    QueueSaturatedError,
    RetryableJobError,
    SchedulerClosedError,
)
from .executors import ExecutionBackends, dispatch_sync
from .models import JobKind, JobRecord, JobSpec, JobState, MetricsSnapshot, SchedulerConfig
from .persistence import SQLiteJobRepository
from .rate_limiter import AsyncTokenBucketLimiter
from .telemetry import Metrics

LOG = logging.getLogger(__name__)


class AdvancedScheduler:
    """Durable, bounded, multi-backend asynchronous job scheduler.

    The scheduler has one event loop owner. Blocking repository operations are
    moved to the thread pool with ``asyncio.to_thread``. User work runs in a
    dedicated thread pool or a spawn-based process pool. State changes are
    committed before the next scheduling decision, so a crash leaves enough
    information for recovery.
    """

    def __init__(
        self,
        repository: SQLiteJobRepository,
        config: SchedulerConfig | None = None,
    ) -> None:
        self.repository = repository
        self.config = config or SchedulerConfig()
        self.metrics = Metrics()
        self._queue: asyncio.PriorityQueue[tuple[int, int, str]] = asyncio.PriorityQueue(
            maxsize=self.config.queue_size
        )
        self._sequence = itertools.count()
        self._worker_tasks: list[asyncio.Task[None]] = []
        self._retry_tasks: set[asyncio.Task[None]] = set()
        self._job_tasks: dict[str, asyncio.Task[None]] = {}
        self._specs: dict[str, JobSpec] = {}
        self._circuits: dict[str, AsyncCircuitBreaker] = {}
        self._limiter = AsyncTokenBucketLimiter(
            self.config.default_rate_per_second, self.config.default_burst
        )
        self._backends: ExecutionBackends | None = None
        self._started = False
        self._closed = False
        self._stop_event = asyncio.Event()

    async def start(self) -> None:
        if self._started:
            return
        if self._closed:
            raise SchedulerClosedError("scheduler has been closed")
        context = mp.get_context("spawn")
        self._backends = ExecutionBackends(
            self.config.thread_workers, self.config.process_workers, context
        )
        recovered = await asyncio.to_thread(self.repository.recover_interrupted)
        for record in recovered:
            self._specs[record.job_id] = self._spec_from_record(record)
            await self._enqueue(record.job_id, record.priority)
        self._worker_tasks = [
            asyncio.create_task(self._worker(index), name=f"scheduler-worker-{index}")
            for index in range(self.config.async_workers)
        ]
        self._started = True
        self.metrics.record("scheduler_started", recovered=len(recovered))

    async def submit(self, spec: JobSpec) -> JobRecord:
        self._ensure_running()
        if self._queue.full():
            raise QueueSaturatedError("scheduler queue is full")
        record = await asyncio.to_thread(self.repository.insert, spec)
        self._specs[spec.job_id] = spec
        self.metrics.increment("submitted")
        self.metrics.record("job_submitted", spec.job_id, kind=spec.kind, priority=spec.priority)
        await self._enqueue(spec.job_id, spec.priority)
        return record

    async def submit_many(self, specs: list[JobSpec]) -> list[JobRecord]:
        """Submit a batch while preserving all-or-fail behavior at validation level."""

        self._ensure_running()
        ids = [spec.job_id for spec in specs]
        if len(set(ids)) != len(ids):
            raise ValueError("batch contains duplicate job IDs")
        if len(specs) > self.config.queue_size - self._queue.qsize():
            raise QueueSaturatedError("batch would exceed scheduler queue capacity")
        return [await self.submit(spec) for spec in specs]

    async def get(self, job_id: str) -> JobRecord:
        record = await asyncio.to_thread(self.repository.get, job_id)
        if record is None:
            raise JobNotFoundError(job_id)
        return record

    async def cancel(self, job_id: str) -> JobRecord:
        record = await self.get(job_id)
        task = self._job_tasks.get(job_id)
        if task and not task.done():
            task.cancel()
        if record.state in {JobState.QUEUED, JobState.RETRY_WAIT, JobState.RUNNING}:
            record = await asyncio.to_thread(
                self.repository.transition, job_id, JobState.CANCELLED,
                error="cancelled by caller",
            )
            self.metrics.increment("cancelled")
            self.metrics.record("job_cancelled", job_id, reason="caller")
        return record

    async def wait_for(self, job_id: str, timeout: float | None = None) -> JobRecord:
        async def poll() -> JobRecord:
            while True:
                record = await self.get(job_id)
                if record.state in {
                    JobState.SUCCEEDED, JobState.FAILED, JobState.CANCELLED
                }:
                    return record
                await asyncio.sleep(0.01)

        return await asyncio.wait_for(poll(), timeout) if timeout else await poll()

    async def run_until_idle(self) -> None:
        self._ensure_running()
        while True:
            await self._queue.join()
            pending = [task for task in self._retry_tasks if not task.done()]
            if not pending and self._queue.empty():
                return
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)

    async def configure_rate(self, key: str, rate: float, burst: int) -> None:
        await self._limiter.configure(key, rate, burst)

    def snapshot(self) -> MetricsSnapshot:
        return self.metrics.snapshot()

    async def stop(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._stop_event.set()
        for task in self._retry_tasks:
            task.cancel()
        for task in self._job_tasks.values():
            if not task.done():
                task.cancel()
        for task in self._worker_tasks:
            task.cancel()
        if self._worker_tasks:
            await asyncio.gather(*self._worker_tasks, return_exceptions=True)
        if self._retry_tasks:
            await asyncio.gather(*self._retry_tasks, return_exceptions=True)
        if self._backends:
            await asyncio.to_thread(self._backends.shutdown)
        self.metrics.record("scheduler_stopped")

    async def __aenter__(self) -> "AdvancedScheduler":
        await self.start()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.stop()

    async def _enqueue(self, job_id: str, priority: int) -> None:
        if self._queue.full():
            raise QueueSaturatedError("scheduler queue is full")
        await self._queue.put((priority, next(self._sequence), job_id))

    async def _worker(self, index: int) -> None:
        while not self._stop_event.is_set():
            try:
                _, _, job_id = await self._queue.get()
            except asyncio.CancelledError:
                raise
            task = asyncio.create_task(self._run_one(job_id), name=f"job-task-{job_id}")
            self._job_tasks[job_id] = task
            try:
                await task
            except asyncio.CancelledError:
                if not self._closed:
                    raise
            except Exception:
                LOG.exception("worker %s isolated an unexpected job error", index)
            finally:
                self._job_tasks.pop(job_id, None)
                self._queue.task_done()

    async def _run_one(self, job_id: str) -> None:
        record = await self.get(job_id)
        if record.state in {JobState.CANCELLED, JobState.SUCCEEDED, JobState.FAILED}:
            return
        spec = self._specs.get(job_id) or self._spec_from_record(record)
        attempt = record.attempt + 1
        await asyncio.to_thread(
            self.repository.transition, job_id, JobState.RUNNING, attempt=attempt, error=None
        )
        self.metrics.mark_started()
        self.metrics.record("job_started", job_id, attempt=attempt, backend=spec.kind)
        started = time.monotonic()
        breaker = self._circuits.setdefault(
            spec.circuit_key,
            AsyncCircuitBreaker(
                self.config.circuit_failure_threshold, self.config.circuit_recovery_seconds
            ),
        )
        try:
            await self._limiter.acquire(spec.rate_key)
            value = await breaker.execute(lambda: self._execute(spec, attempt))
        except asyncio.CancelledError:
            await asyncio.to_thread(
                self.repository.transition, job_id, JobState.CANCELLED, error="task cancelled"
            )
            self.metrics.mark_finished(time.monotonic() - started, "cancelled")
            self.metrics.record("job_cancelled", job_id, reason="task")
            raise
        except CircuitOpenError as exc:
            self.metrics.increment("circuit_rejected")
            await self._schedule_retry_or_fail(spec, attempt, exc, started)
        except asyncio.TimeoutError:
            self.metrics.increment("timed_out")
            timeout_error = JobTimeoutError(
                f"job {spec.job_id} exceeded deadline of {spec.timeout:.3f}s"
            )
            await self._schedule_retry_or_fail(spec, attempt, timeout_error, started)
        except RetryableJobError as exc:
            await self._schedule_retry_or_fail(spec, attempt, exc, started)
        except PermanentJobError as exc:
            await self._finish_failure(job_id, attempt, exc, started)
        except Exception as exc:  # unexpected failures are retryable once by policy
            await self._schedule_retry_or_fail(spec, attempt, RetryableJobError(str(exc)), started)
        else:
            result = await self.get(job_id)
            if result.state is not JobState.CANCELLED:
                await asyncio.to_thread(
                    self.repository.transition, job_id, JobState.SUCCEEDED, result=value
                )
                self.metrics.mark_finished(time.monotonic() - started, "succeeded")
                self.metrics.record("job_succeeded", job_id, attempt=attempt)

    async def _execute(self, spec: JobSpec, attempt: int, reuse: bool = True) -> Any:
        if not self._backends:
            raise SchedulerClosedError("execution backends unavailable")
        payload = dict(spec.payload)
        payload["attempt"] = attempt
        executor = self._backends.executor_for(spec.kind)
        future: Future[Any] = executor.submit(dispatch_sync, spec.kind, spec.operation, payload)
        wrapped = asyncio.wrap_future(future)
        try:
            return await asyncio.wait_for(wrapped, timeout=spec.timeout)
        except asyncio.TimeoutError:
            future.cancel()
            raise

    async def _schedule_retry_or_fail(
        self, spec: JobSpec, attempt: int, exc: Exception, started: float
    ) -> None:
        if attempt >= spec.retry.max_attempts:
            await self._finish_failure(spec.job_id, attempt, exc, started)
            return
        delay = retry_delay(spec.retry, attempt)
        await asyncio.to_thread(
            self.repository.transition, spec.job_id, JobState.RETRY_WAIT,
            error=str(exc), next_run_at=time.time() + delay,
        )
        self.metrics.mark_finished(time.monotonic() - started, "retried")
        self.metrics.record("job_retry_scheduled", spec.job_id, attempt=attempt, delay=delay)
        task = asyncio.create_task(self._delayed_enqueue(spec.job_id, spec.priority, delay))
        self._retry_tasks.add(task)
        task.add_done_callback(self._retry_tasks.discard)

    async def _delayed_enqueue(self, job_id: str, priority: int, delay: float) -> None:
        await asyncio.sleep(delay)
        if not self._closed:
            await asyncio.to_thread(
                self.repository.transition, job_id, JobState.QUEUED, error=None
            )
            await self._enqueue(job_id, priority)

    async def _finish_failure(self, job_id: str, attempt: int, exc: Exception, started: float) -> None:
        await asyncio.to_thread(
            self.repository.transition, job_id, JobState.FAILED, attempt=attempt, error=str(exc)
        )
        self.metrics.mark_finished(time.monotonic() - started, "failed")
        self.metrics.record("job_failed", job_id, attempt=attempt, error=str(exc))

    def _ensure_running(self) -> None:
        if not self._started or self._closed:
            raise SchedulerClosedError("scheduler is not running")

    @staticmethod
    def _spec_from_record(record: JobRecord) -> JobSpec:
        from .models import RetryPolicy

        return JobSpec(
            job_id=record.job_id, kind=record.kind, operation=record.operation,
            payload=record.payload, priority=record.priority, timeout=record.timeout,
            retry=RetryPolicy(max_attempts=record.max_attempts),
        )
