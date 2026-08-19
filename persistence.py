"""Durable SQLite repository for job records and restart recovery."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

from .models import JobKind, JobRecord, JobSpec, JobState


class SQLiteJobRepository:
    """Small transactional repository safe to call from multiple threads."""

    def __init__(self, path: str | Path = ":memory:") -> None:
        self.path = str(path)
        self._lock = threading.RLock()
        self._connection = sqlite3.connect(self.path, check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA journal_mode=WAL")
        self._connection.execute("PRAGMA busy_timeout=5000")
        self._create_schema()

    def _create_schema(self) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS jobs (
                    job_id TEXT PRIMARY KEY,
                    state TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    operation TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    priority INTEGER NOT NULL,
                    timeout REAL NOT NULL,
                    max_attempts INTEGER NOT NULL,
                    attempt INTEGER NOT NULL DEFAULT 0,
                    result TEXT,
                    error TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    next_run_at REAL NOT NULL DEFAULT 0
                )
                """
            )
            self._connection.execute(
                "CREATE INDEX IF NOT EXISTS idx_jobs_state_priority ON jobs(state, priority, created_at)"
            )

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    def insert(self, spec: JobSpec) -> JobRecord:
        now = time.time()
        record = JobRecord(
            job_id=spec.job_id,
            state=JobState.QUEUED,
            kind=spec.kind,
            operation=spec.operation,
            payload=dict(spec.payload),
            priority=spec.priority,
            timeout=spec.timeout,
            max_attempts=spec.retry.max_attempts,
            created_at=now,
            updated_at=now,
        )
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO jobs(job_id,state,kind,operation,payload,priority,timeout,max_attempts,
                                 attempt,result,error,created_at,updated_at,next_run_at)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (record.job_id, record.state, record.kind, record.operation,
                 json.dumps(record.payload), record.priority, record.timeout,
                 record.max_attempts, record.attempt, None, None,
                 record.created_at, record.updated_at, record.next_run_at),
            )
        return record

    def get(self, job_id: str) -> JobRecord | None:
        with self._lock:
            row = self._connection.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        return self._from_row(row) if row else None

    def list_all(self) -> list[JobRecord]:
        with self._lock:
            rows = self._connection.execute("SELECT * FROM jobs ORDER BY created_at").fetchall()
        return [self._from_row(row) for row in rows]

    def transition(self, job_id: str, state: JobState, **changes: Any) -> JobRecord:
        allowed = {
            "attempt", "result", "error", "updated_at", "next_run_at", "max_attempts"
        }
        unknown = set(changes) - allowed
        if unknown:
            raise ValueError(f"unsupported job fields: {sorted(unknown)}")
        changes["updated_at"] = changes.get("updated_at", time.time())
        assignments = ["state=?"]
        values: list[Any] = [state]
        for key, value in changes.items():
            assignments.append(f"{key}=?")
            values.append(json.dumps(value) if key == "result" and value is not None else value)
        values.append(job_id)
        with self._lock, self._connection:
            cursor = self._connection.execute(
                f"UPDATE jobs SET {', '.join(assignments)} WHERE job_id=?", values
            )
            if cursor.rowcount != 1:
                raise KeyError(job_id)
        record = self.get(job_id)
        assert record is not None
        return record

    def recover_interrupted(self) -> list[JobRecord]:
        """Move jobs left RUNNING by a crash back to QUEUED."""

        with self._lock, self._connection:
            self._connection.execute(
                "UPDATE jobs SET state=?, updated_at=? WHERE state=?",
                (JobState.QUEUED, time.time(), JobState.RUNNING),
            )
        return [record for record in self.list_all() if record.state is JobState.QUEUED]

    @staticmethod
    def _from_row(row: sqlite3.Row) -> JobRecord:
        result = json.loads(row["result"]) if row["result"] is not None else None
        return JobRecord(
            job_id=row["job_id"], state=JobState(row["state"]), kind=JobKind(row["kind"]),
            operation=row["operation"], payload=json.loads(row["payload"]),
            priority=row["priority"], timeout=row["timeout"], max_attempts=row["max_attempts"],
            attempt=row["attempt"], result=result, error=row["error"],
            created_at=row["created_at"], updated_at=row["updated_at"],
            next_run_at=row["next_run_at"],
        )
