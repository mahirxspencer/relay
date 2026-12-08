from __future__ import annotations

import random

from relay.delivery import classify_status, parse_retry_after
from relay.backoff import retry_delay_ms, window_ms


def test_window_grows_exponentially_then_caps():
    assert window_ms(1, base_ms=100, cap_ms=10_000) == 100
    assert window_ms(2, base_ms=100, cap_ms=10_000) == 200
    assert window_ms(3, base_ms=100, cap_ms=10_000) == 400
    assert window_ms(8, base_ms=100, cap_ms=10_000) == 10_000
    assert window_ms(50, base_ms=100, cap_ms=10_000) == 10_000


def test_delay_stays_inside_the_window_and_is_jittered():
    rng = random.Random(1234)
    samples = [retry_delay_ms(3, base_ms=100, cap_ms=10_000, rng=rng) for _ in range(500)]
    assert all(0 <= value <= 400 for value in samples)
    # Full jitter should not collapse to a single value or to the window edge.
    assert len(set(samples)) > 50
    assert min(samples) < 100 < max(samples)


def test_delay_never_exceeds_cap():
    rng = random.Random(7)
    for attempt in range(1, 30):
        assert retry_delay_ms(attempt, base_ms=1_000, cap_ms=5_000, rng=rng) <= 5_000


def test_retry_after_wins_and_is_capped():
    assert retry_delay_ms(1, base_ms=100, cap_ms=60_000, retry_after_ms=2_500, rng=random.Random(1)) == 2_500
    assert retry_delay_ms(1, base_ms=100, cap_ms=60_000, retry_after_ms=99_000, rng=random.Random(1)) == 60_000


def test_status_classification():
    assert classify_status(200) == "ok"
    assert classify_status(204) == "ok"
    assert classify_status(301) == "dead"  # redirects are refused, not followed
    assert classify_status(400) == "dead"
    assert classify_status(404) == "dead"
    assert classify_status(410) == "dead"
    assert classify_status(408) == "retry"
    assert classify_status(429) == "retry"
    assert classify_status(500) == "retry"
    assert classify_status(503) == "retry"


def test_parse_retry_after():
    assert parse_retry_after("2") == 2_000
    assert parse_retry_after("0.5") == 500
    assert parse_retry_after(None) is None
    assert parse_retry_after("soon") is None
    date_value = parse_retry_after("Wed, 21 Oct 2015 07:28:00 GMT", now=1_445_000_000)
    assert date_value is not None and date_value >= 0
