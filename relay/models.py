"""Plain records shared by the store, worker and API layers."""

from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import urlparse


def is_http_url(value: str) -> bool:
    """The one URL rule, shared by the API validator and the CLI."""
    parsed = urlparse(value)
    return parsed.scheme in ("http", "https") and bool(parsed.netloc)


def subscribes_to(event_types: str, event_type: str) -> bool:
    """True when an endpoint's subscription list includes `event_type`."""
    if event_types.strip() == "*":
        return True
    wanted = {part.strip() for part in event_types.split(",") if part.strip()}
    return event_type in wanted


@dataclass(frozen=True, slots=True)
class Endpoint:
    id: str
    url: str
    description: str
    event_types: str
    active: bool
    created_at_ms: int

    def subscribes_to(self, event_type: str) -> bool:
        return subscribes_to(self.event_types, event_type)


@dataclass(frozen=True, slots=True)
class Event:
    seq: int
    id: str
    event_type: str
    payload: str
    idempotency_key: str | None
    created_at_ms: int


@dataclass(frozen=True, slots=True)
class Delivery:
    id: str
    event_id: str
    endpoint_id: str
    status: str
    attempt_count: int
    # Which replay this row is in. Attempt rows carry the same number, so
    # "attempt 1" is unambiguous across a replay that reset the budget.
    generation: int
    next_attempt_at_ms: int
    lease_owner: str | None
    lease_expires_at_ms: int | None
    last_status_code: int | None
    last_error: str | None
    created_at_ms: int
    updated_at_ms: int


@dataclass(frozen=True, slots=True)
class Claim:
    """A delivery this worker now owns until `lease_expires_at_ms`.

    `attempt_number` is already incremented by the claim, so the first attempt
    a caller performs is attempt 1. Incrementing at claim time (rather than at
    completion) means a worker that dies mid-attempt still consumes a retry
    budget slot, which is what stops a poison payload from being redelivered
    forever.
    """

    id: str
    event_id: str
    endpoint_id: str
    worker_id: str
    attempt_number: int
    # Replay generation: bumped by `replay`, so (generation, attempt_number)
    # identifies an attempt even though the retry budget restarts.
    generation: int
    started_at_ms: int
    lease_expires_at_ms: int
    event_type: str
    payload: str
    url: str
    secret: str


@dataclass(frozen=True, slots=True)
class EnqueueResult:
    event_id: str
    created: bool
    delivery_ids: tuple[str, ...]
    targets: int


@dataclass(frozen=True, slots=True)
class QueueSummary:
    pending: int
    inflight: int
    delivered: int
    dead: int
    # Non-terminal deliveries belonging to a paused subscriber. Real pending
    # work, but unclaimable until the subscriber resumes, so it is excluded from
    # the backlog and from the backpressure ceiling; otherwise one paused
    # endpoint would consume the whole queue.
    paused: int
    oldest_pending_age_ms: int
    delivery_latency_sum_ms: int
    delivery_latency_count: int

    @property
    def backlog(self) -> int:
        return max(0, self.pending + self.inflight - self.paused)
