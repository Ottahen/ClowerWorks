"""Command-line scenarios for the advanced scheduler."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import tempfile
from pathlib import Path

from .models import JobKind, JobSpec, RetryPolicy, SchedulerConfig
from .persistence import SQLiteJobRepository
from .scheduler import AdvancedScheduler


async def run_scenario(database: str | Path = ":memory:") -> dict:
    repository = SQLiteJobRepository(database)
    config = SchedulerConfig(
        async_workers=4,
        thread_workers=6,
        process_workers=2,
        default_rate_per_second=100,
        default_burst=20,
        circuit_failure_threshold=2,
        circuit_recovery_seconds=0.1,
    )
    async with AdvancedScheduler(repository, config) as scheduler:
        await scheduler.configure_rate("slow", rate=20, burst=2)
        specs = [
            JobSpec("io-echo", JobKind.IO, "echo", {"value": "hello", "latency": 0.01}),
            JobSpec("io-sleep", JobKind.IO, "sleep", {"seconds": 0.03}, priority=20),
            JobSpec("cpu-fib", JobKind.CPU, "fibonacci", {"n": 2_000}, priority=10),
            JobSpec("cpu-primes", JobKind.CPU, "prime_count", {"limit": 5_000}, priority=10),
            JobSpec(
                "flaky-retry",
                JobKind.FLAKY,
                "flaky",
                {"failures": 1},
                retry=RetryPolicy(max_attempts=4, base_delay=0.01, max_delay=0.05, jitter=0),
                circuit_key="flaky-service",
            ),
            JobSpec(
                "permanent-error",
                JobKind.IO,
                "permanent_failure",
                {"message": "validation rejected"},
                retry=RetryPolicy(max_attempts=4, base_delay=0.01, jitter=0),
                circuit_key="validation-service",
            ),
            JobSpec(
                "deadline-timeout",
                JobKind.IO,
                "sleep",
                {"seconds": 0.2},
                timeout=0.02,
                retry=RetryPolicy(max_attempts=2, base_delay=0.01, jitter=0),
                circuit_key="slow-service",
            ),
            JobSpec(
                "rate-limited-1", JobKind.IO, "sleep", {"seconds": 0.01}, rate_key="slow"
            ),
            JobSpec("rate-limited-2", JobKind.IO, "sleep", {"seconds": 0.01}, rate_key="slow"),
            JobSpec("rate-limited-3", JobKind.IO, "sleep", {"seconds": 0.01}, rate_key="slow"),
        ]
        await scheduler.submit_many(specs)
        await scheduler.cancel("rate-limited-3")
        await scheduler.run_until_idle()
        records = [await scheduler.get(spec.job_id) for spec in specs]
        return {
            "jobs": [
                {
                    "job_id": record.job_id,
                    "state": record.state,
                    "attempt": record.attempt,
                    "result": record.result,
                    "error": record.error,
                }
                for record in records
            ],
            "metrics": scheduler.metrics.as_dict(),
            "events": [
                {
                    "timestamp": event.timestamp,
                    "event_type": event.event_type,
                    "job_id": event.job_id,
                    "fields": event.fields,
                }
                for event in scheduler.metrics.events()
            ],
        }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", default="", help="SQLite path; defaults to a temporary database")
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--pretty", action="store_true")
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    if args.database:
        result = asyncio.run(run_scenario(args.database))
    else:
        with tempfile.TemporaryDirectory(prefix="advanced-concurrency-") as directory:
            result = asyncio.run(run_scenario(Path(directory) / "jobs.sqlite3"))
    print(json.dumps(result, indent=2 if args.pretty else None, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
