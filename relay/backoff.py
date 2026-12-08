"""Retry scheduling: exponential growth, full jitter, and Retry-After.

Full jitter (`uniform(0, window)`) is used rather than `window/2 + random`
because it spreads retries across the whole window. Without it, a batch of
deliveries that failed together (a receiver restart) retries together and
knocks the receiver over again.
"""

from __future__ import annotations

import random
from typing import Protocol


class _Rng(Protocol):
    def uniform(self, a: float, b: float) -> float: ...


def window_ms(attempt: int, *, base_ms: int, cap_ms: int) -> int:
    """Upper bound of the backoff window for a given 1-based attempt number."""
    exponent = max(0, attempt - 1)
    if exponent >= 32:  # avoid overflow on absurd attempt counts
        return cap_ms
    return min(cap_ms, base_ms * (2**exponent))


def retry_delay_ms(
    attempt: int,
    *,
    base_ms: int = 500,
    cap_ms: int = 60_000,
    rng: _Rng | None = None,
    retry_after_ms: int | None = None,
) -> int:
    """Delay before the next attempt.

    A server-supplied `Retry-After` wins, capped at `cap_ms`: the receiver is
    telling us when it will be ready, and guessing less than that just burns an
    attempt. Otherwise: full jitter inside the exponential window.
    """
    if retry_after_ms is not None:
        return max(0, min(cap_ms, retry_after_ms))
    rng = rng or random
    return max(0, int(rng.uniform(0, window_ms(attempt, base_ms=base_ms, cap_ms=cap_ms))))
