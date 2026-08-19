"""Explicit exception types used by the scheduler."""

from __future__ import annotations


class ConcurrencyPlatformError(Exception):
    """Base class for expected platform errors."""


class RetryableJobError(ConcurrencyPlatformError):
    """A job failure that may succeed on a later attempt."""


class PermanentJobError(ConcurrencyPlatformError):
    """A job failure that should not be retried."""


class CircuitOpenError(ConcurrencyPlatformError):
    """The destination circuit is open and rejects new work."""


class QueueSaturatedError(ConcurrencyPlatformError):
    """The scheduler queue has reached its configured bound."""


class JobNotFoundError(ConcurrencyPlatformError):
    """A requested job does not exist in the repository."""


class SchedulerClosedError(ConcurrencyPlatformError):
    """An operation was attempted after scheduler shutdown."""


class JobTimeoutError(RetryableJobError):
    """A job exceeded its deadline and may be retried."""


class JobCancelledError(ConcurrencyPlatformError):
    """A job was cancelled before successful completion."""
