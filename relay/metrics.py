"""Prometheus text exposition, computed from the database.

Counters are derived from rows rather than held in process memory: with more
than one worker process, in-memory counters would be per-process and would
disagree with reality. The queue table is the truth, so we read it.
"""

from __future__ import annotations

from .store import Store

CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"


def render(store: Store) -> str:
    summary = store.summary()
    attempts_total = store.attempts_total()
    latency_seconds = summary.delivery_latency_sum_ms / 1000.0
    lines: list[str] = []

    def metric(name: str, kind: str, help_text: str) -> None:
        lines.append(f"# HELP {name} {help_text}")
        lines.append(f"# TYPE {name} {kind}")

    metric(
        "relay_deliveries",
        "gauge",
        "Deliveries in each state, including those addressed to paused subscribers.",
    )
    for status, value in (
        ("pending", summary.pending),
        ("inflight", summary.inflight),
        ("delivered", summary.delivered),
        ("dead", summary.dead),
    ):
        lines.append(f'relay_deliveries{{status="{status}"}} {value}')

    metric(
        "relay_deliveries_paused",
        "gauge",
        "Non-terminal deliveries that cannot be claimed because the subscriber is paused.",
    )
    lines.append(f"relay_deliveries_paused {summary.paused}")

    metric(
        "relay_backlog",
        "gauge",
        "Claimable deliveries: pending plus inflight, excluding those to paused subscribers.",
    )
    lines.append(f"relay_backlog {summary.backlog}")

    metric(
        "relay_backlog_oldest_pending_age_seconds",
        "gauge",
        "Time since the oldest claimable pending delivery was enqueued.",
    )
    lines.append(
        f"relay_backlog_oldest_pending_age_seconds {summary.oldest_pending_age_ms / 1000.0:.3f}"
    )

    metric("relay_attempts_total", "counter", "Delivery attempts recorded.")
    lines.append(f"relay_attempts_total {attempts_total}")

    metric(
        "relay_delivery_latency_seconds_sum",
        "counter",
        "Total HTTP time spent on successful deliveries.",
    )
    lines.append(f"relay_delivery_latency_seconds_sum {latency_seconds:.3f}")

    metric(
        "relay_delivery_latency_seconds_count",
        "counter",
        "Successful deliveries whose latency is included in the sum.",
    )
    lines.append(f"relay_delivery_latency_seconds_count {summary.delivery_latency_count}")

    return "\n".join(lines) + "\n"
