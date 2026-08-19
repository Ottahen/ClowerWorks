"""Retry delay calculation with bounded exponential backoff and jitter."""

from __future__ import annotations

import random

from .models import RetryPolicy


def retry_delay(policy: RetryPolicy, attempt: int, *, rng: random.Random | None = None) -> float:
    """Return the delay before the next attempt.

    ``attempt`` is one-based: attempt 1 means the first failure. A private
    random generator can be supplied for deterministic tests.
    """

    if attempt < 1:
        raise ValueError("attempt must be one-based")
    generator = rng or random
    exponential = min(policy.max_delay, policy.base_delay * (2 ** (attempt - 1)))
    spread = exponential * policy.jitter
    return max(0.0, exponential + generator.uniform(-spread, spread))
