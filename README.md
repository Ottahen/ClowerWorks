# Advanced Concurrency Platform

This repository is a deliberately serious, multi-module Python 3.11+ concurrency system. It is not a pile of arbitrary lines: each module owns one concurrency invariant, and the scheduler composes those invariants into a durable execution pipeline.

The implementation uses only the Python standard library. It contains approximately 1,186 lines of Python across domain models, persistence, scheduling, telemetry, rate limiting, circuit breaking, execution backends, a command-line runner, and tests.

## Architecture

| Layer | Module | Responsibility |
|---|---|---|
| Domain | `advanced_concurrency/models.py` | Immutable job specifications, lifecycle states, retry policy, metrics snapshots, and configuration validation. |
| Errors | `advanced_concurrency/errors.py` | Explicit distinction between retryable, permanent, timeout, cancellation, saturation, and circuit failures. |
| Retry policy | `advanced_concurrency/backoff.py` | Bounded exponential backoff with configurable jitter and deterministic test support. |
| Observability | `advanced_concurrency/telemetry.py` | Lock-protected counters, active-work accounting, latency samples, and structured events. |
| Admission control | `advanced_concurrency/rate_limiter.py` | Per-key asynchronous token buckets with cancellation-safe waiting. |
| Dependency protection | `advanced_concurrency/circuit_breaker.py` | Closed/open/half-open state machine with one recovery probe. |
| Durability | `advanced_concurrency/persistence.py` | SQLite WAL repository, transactional transitions, indexes, and crash recovery. |
| Execution | `advanced_concurrency/executors.py` | Thread-backed blocking work, spawn-based process-backed CPU work, and importable worker functions. |
| Orchestration | `advanced_concurrency/scheduler.py` | Bounded priority queue, worker tasks, retries, deadlines, cancellation, backends, and graceful shutdown. |
| Operations | `advanced_concurrency/cli.py` | Mixed workload scenario with fault injection and JSON output. |

The scheduler owns one event loop. It never performs SQLite calls directly on that loop; synchronous repository operations are moved to threads. CPU work is sent to a spawn-based process pool, while blocking or simulated I/O is sent to a thread pool. Job state is written before subsequent scheduling decisions, which makes interrupted `RUNNING` jobs recoverable after restart.

## Concurrency invariants

The platform enforces the following invariants.

| Invariant | Enforcement |
|---|---|
| A bounded queue must not grow without limit. | `asyncio.PriorityQueue(maxsize=...)` and `QueueSaturatedError`. |
| A job must not execute after terminal cancellation. | Durable state check plus cancellation of in-flight asyncio tasks. |
| Blocking work must not freeze the event loop. | `asyncio.to_thread` for repository calls and dedicated executors for user work. |
| CPU-bound work must not compete in one interpreter process. | `ProcessPoolExecutor` with the `spawn` context. |
| A retry must not spin hot. | Exponential delay, cap, and jitter. |
| A dependency under repeated failure must receive less load. | Circuit breaker and per-key token bucket. |
| Active metrics must return to zero. | Every started attempt calls `mark_finished` on success, failure, retry, or cancellation. |
| A crash must not permanently strand a job. | `recover_interrupted()` moves durable `RUNNING` records back to `QUEUED`. |
| A worker failure must not kill all workers. | Per-job isolation inside scheduler worker tasks. |

## Run the platform

From this directory:

```bash
python3 -m advanced_concurrency --pretty
```

The scenario submits CPU, I/O, flaky, permanently failing, rate-limited, and deadline-bound jobs. It also cancels one job before execution. The output contains final durable records, metrics, and structured lifecycle events.

Use a persistent SQLite file when demonstrating restart recovery:

```bash
python3 -m advanced_concurrency --database ./jobs.sqlite3 --pretty
```

Increase logging detail with:

```bash
python3 -m advanced_concurrency --verbose --pretty
```

## Run validation

The project has no mandatory third-party dependencies.

```bash
python3 -m compileall -q advanced_concurrency tests
python3 -m unittest discover -s tests -v
```

The test suite covers deterministic backoff, recovery of interrupted jobs, circuit transitions, cancellation of token-bucket waits, mixed scheduler lifecycles, and process-importable CPU functions.

## Production hardening notes

This is an advanced reference implementation, not a claim that concurrency is automatically safe. A production service would normally add authentication, a network API, distributed queue ownership, a multi-process database or broker, idempotency keys, dead-letter storage, structured tracing, health probes, configuration reloads, and a formal shutdown protocol coordinated across machines. Those concerns are intentionally kept outside this standard-library teaching platform so the core concurrency mechanics remain inspectable.
