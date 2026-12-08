"""The queue: enqueue, claim, ack/nack, replay, counters.

Invariants this module is responsible for:

1. An event is created at most once per idempotency key.
2. A delivery is claimed by at most one worker at a time (until its lease
   expires, at which point the worker is presumed dead).
3. Only the claim that still holds the row can move a delivery to `delivered`
   or `dead` (fencing on worker id, generation and attempt number), so a zombie
   worker cannot overwrite the outcome of the worker that replaced it -- even
   when an operator runs two workers under one `--worker-id`.
4. Retry budget is consumed at claim time, so a crash loop terminates.
"""

from __future__ import annotations

import json
import secrets
import sqlite3
import threading
import time
import uuid
from typing import TYPE_CHECKING, Callable, Sequence

from . import db
from .models import Claim, Delivery, Endpoint, EnqueueResult, Event, QueueSummary, subscribes_to

if TYPE_CHECKING:  # pragma: no cover - typing only
    from .config import Settings


class QueueFull(Exception):
    """Backpressure: the bounded queue would be exceeded by this enqueue."""


class NotFound(Exception):
    """A referenced row does not exist."""


class IdempotencyConflict(Exception):
    """The key was already used for an event with a different type or payload."""


class NoSubscribers(Exception):
    """The event is routable, but no active subscriber matches it."""


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:24]}"


# Two branches, two statements, one transaction. Written as a single OR, the
# planner takes the status index and sorts the whole candidate set with a temp
# B-tree; split, each branch walks an index whose column order matches its
# WHERE prefix and ORDER BY, and stops after LIMIT rows.
# The one definition of "a delivery the queue can hand out", used by the
# backlog ceiling. The claim branches spell the same predicate out literally
# because each must match its partial index exactly, and `summary` writes the
# complement; if these drift apart, backpressure and the claim path disagree
# about what is pending.
CLAIMABLE = "status IN ('pending', 'inflight') AND endpoint_active = 1"

CLAIM_PENDING_SQL = """
UPDATE deliveries
   SET status              = 'inflight',
       lease_owner         = :worker,
       lease_expires_at_ms = :lease_until,
       attempt_count       = attempt_count + 1,
       updated_at_ms       = :now
 WHERE seq IN (
        SELECT seq
          FROM deliveries
         WHERE status = 'pending'
           AND endpoint_active = 1
           AND next_attempt_at_ms <= :now
         ORDER BY next_attempt_at_ms ASC, seq ASC
         LIMIT :limit
       )
RETURNING seq, id, event_id, endpoint_id, attempt_count, generation, lease_expires_at_ms
"""

CLAIM_EXPIRED_SQL = """
UPDATE deliveries
   SET status              = 'inflight',
       lease_owner         = :worker,
       lease_expires_at_ms = :lease_until,
       attempt_count       = attempt_count + 1,
       updated_at_ms       = :now
 WHERE seq IN (
        SELECT seq
          FROM deliveries
         WHERE status = 'inflight'
           AND endpoint_active = 1
           AND lease_expires_at_ms IS NOT NULL
           AND lease_expires_at_ms <= :now
         ORDER BY lease_expires_at_ms ASC, seq ASC
         LIMIT :limit
       )
RETURNING seq, id, event_id, endpoint_id, attempt_count, generation, lease_expires_at_ms
"""

# The fencing token, in full. `lease_owner` alone is not enough: worker ids are
# operator-supplied (`relay worker --worker-id`), so two processes can share one.
# `attempt_count` changes on every claim and `generation` on every replay, so the
# triple names one specific grant of the row.
FENCE_SQL = (
    "id = ? AND status = 'inflight' AND lease_owner = ?"
    " AND generation = ? AND attempt_count = ?"
)


class Store:
    """Single-node durable queue backed by SQLite.

    One connection per thread; every mutation goes through `db.write_txn`, so
    writes are serialized and reads (WAL) never block.
    """

    def __init__(
        self,
        path: str,
        *,
        max_pending: int = 10_000,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.path = path
        self.max_pending = max_pending
        self._clock = clock or time.time
        self._local = threading.local()
        self._connections: list[sqlite3.Connection] = []
        self._lock = threading.Lock()

    @classmethod
    def from_settings(cls, settings: "Settings", *, clock: Callable[[], float] | None = None) -> "Store":
        """The one place the queue limit is taken from configuration."""
        return cls(settings.db_path, max_pending=settings.max_pending, clock=clock)

    # -- lifecycle ---------------------------------------------------------

    def now_ms(self) -> int:
        return int(self._clock() * 1000)

    def conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = db.connect(self.path)
            self._local.conn = conn
            with self._lock:
                self._connections.append(conn)
        return conn

    def migrate(self) -> None:
        db.migrate(self.conn())

    def close(self) -> None:
        with self._lock:
            connections, self._connections = self._connections, []
        for conn in connections:
            try:
                conn.close()
            except sqlite3.Error:  # pragma: no cover - already closed
                pass

    def __enter__(self) -> "Store":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # -- endpoints ---------------------------------------------------------

    def create_endpoint(
        self,
        url: str,
        *,
        description: str = "",
        event_types: str = "*",
        secret: str | None = None,
        active: bool = True,
    ) -> Endpoint:
        endpoint = Endpoint(
            id=new_id("ep"),
            url=url,
            description=description,
            event_types=event_types or "*",
            active=active,
            created_at_ms=self.now_ms(),
        )
        conn = self.conn()
        with db.write_txn(conn):
            conn.execute(
                "INSERT INTO endpoints (id, url, description, secret, event_types, active, created_at_ms)"
                " VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    endpoint.id,
                    endpoint.url,
                    endpoint.description,
                    secret or secrets.token_hex(24),
                    endpoint.event_types,
                    1 if endpoint.active else 0,
                    endpoint.created_at_ms,
                ),
            )
        return endpoint

    def get_endpoint(self, endpoint_id: str) -> Endpoint:
        row = self.conn().execute(
            "SELECT id, url, description, event_types, active, created_at_ms"
            " FROM endpoints WHERE id = ?",
            (endpoint_id,),
        ).fetchone()
        if row is None:
            raise NotFound(f"endpoint {endpoint_id} not found")
        return _endpoint(row)

    def list_endpoints(self) -> list[Endpoint]:
        rows = self.conn().execute(
            "SELECT id, url, description, event_types, active, created_at_ms"
            " FROM endpoints ORDER BY created_at_ms, id"
        ).fetchall()
        return [_endpoint(row) for row in rows]

    def endpoint_secret(self, endpoint_id: str) -> str:
        row = self.conn().execute("SELECT secret FROM endpoints WHERE id = ?", (endpoint_id,)).fetchone()
        if row is None:
            raise NotFound(f"endpoint {endpoint_id} not found")
        return row["secret"]

    def set_endpoint_active(self, endpoint_id: str, active: bool) -> bool:
        """Pause or resume a subscriber.

        The flag is mirrored onto its non-terminal deliveries in the same
        transaction. The claim query filters on that column instead of joining
        `endpoints`, which is what keeps the claim index-ordered; the cost is
        this one extra write on a rare operation.
        """
        flag = 1 if active else 0
        conn = self.conn()
        with db.write_txn(conn) as tx:
            cur = tx.execute("UPDATE endpoints SET active = ? WHERE id = ?", (flag, endpoint_id))
            if cur.rowcount != 1:
                return False
            self._sync_endpoint_active(tx, endpoint_id)
            return True

    @staticmethod
    def _sync_endpoint_active(tx: sqlite3.Connection, endpoint_id: str) -> None:
        """The one writer for the denormalised pause flag.

        Derives from `endpoints.active` rather than taking a value, so it is
        safe to call redundantly and impossible to call with a stale flag. Every
        path that creates or revives a non-terminal row goes through here.
        """
        tx.execute(
            "UPDATE deliveries"
            "   SET endpoint_active = (SELECT active FROM endpoints WHERE id = ?)"
            " WHERE endpoint_id = ? AND status IN ('pending', 'inflight')",
            (endpoint_id, endpoint_id),
        )

    # -- enqueue -----------------------------------------------------------

    def enqueue(
        self,
        event_type: str,
        payload: object,
        *,
        endpoint_ids: Sequence[str] | None = None,
        idempotency_key: str | None = None,
    ) -> EnqueueResult:
        """Create one event and one delivery per matching endpoint.

        The whole thing is one transaction: either every delivery exists, or
        none does, and a replay of the same idempotency key returns the
        original result instead of enqueuing again.
        """
        payload_json = canonical_json(payload)
        now = self.now_ms()
        conn = self.conn()
        with db.write_txn(conn):
            if idempotency_key:
                existing = conn.execute(
                    "SELECT id, event_type, payload FROM events WHERE idempotency_key = ?",
                    (idempotency_key,),
                ).fetchone()
                if existing is not None:
                    if existing["event_type"] != event_type or existing["payload"] != payload_json:
                        raise IdempotencyConflict(
                            f"idempotency key {idempotency_key!r} was already used by event "
                            f"{existing['id']} with a different type or payload"
                        )
                    return self._existing_result(conn, existing["id"])

            targets = self._resolve_targets(conn, event_type, endpoint_ids)
            if not targets:
                # A routable event with nothing to route it to is a state
                # conflict, not a missing route: every subscriber for it is
                # paused, or none is registered.
                if endpoint_ids is not None and not endpoint_ids:
                    raise NoSubscribers("endpoint_ids was empty; omit it to fan out by event type")
                raise NoSubscribers(f"no active subscriber for event type {event_type!r}")

            # Only claimable rows count against the ceiling: work parked behind
            # a paused subscriber must not block enqueues for healthy ones.
            backlog = conn.execute(
                f"SELECT COUNT(*) AS n FROM deliveries WHERE {CLAIMABLE}"
            ).fetchone()["n"]
            if backlog + len(targets) > self.max_pending:
                raise QueueFull(
                    f"backlog of {backlog} + {len(targets)} new deliveries exceeds limit {self.max_pending}"
                )

            event_id = new_id("evt")
            conn.execute(
                "INSERT INTO events (id, event_type, payload, idempotency_key, created_at_ms)"
                " VALUES (?, ?, ?, ?, ?)",
                (event_id, event_type, payload_json, idempotency_key, now),
            )
            delivery_ids = []
            for endpoint_id in targets:
                delivery_id = new_id("dlv")
                delivery_ids.append(delivery_id)
                conn.execute(
                    "INSERT INTO deliveries"
                    " (id, event_id, endpoint_id, status, attempt_count, next_attempt_at_ms,"
                    "  created_at_ms, updated_at_ms)"
                    " VALUES (?, ?, ?, 'pending', 0, ?, ?, ?)",
                    (delivery_id, event_id, endpoint_id, now, now, now),
                )
        return EnqueueResult(
            event_id=event_id,
            created=True,
            delivery_ids=tuple(delivery_ids),
            targets=len(delivery_ids),
        )

    def _existing_result(self, conn: sqlite3.Connection, event_id: str) -> EnqueueResult:
        rows = conn.execute(
            "SELECT id FROM deliveries WHERE event_id = ? ORDER BY seq", (event_id,)
        ).fetchall()
        return EnqueueResult(
            event_id=event_id,
            created=False,
            delivery_ids=tuple(row["id"] for row in rows),
            targets=len(rows),
        )

    def _resolve_targets(
        self,
        conn: sqlite3.Connection,
        event_type: str,
        endpoint_ids: Sequence[str] | None,
    ) -> list[str]:
        if endpoint_ids is None:
            rows = conn.execute(
                "SELECT id, event_types FROM endpoints WHERE active = 1 ORDER BY created_at_ms, id"
            ).fetchall()
            return [
                row["id"] for row in rows if subscribes_to(row["event_types"], event_type)
            ]

        wanted = list(dict.fromkeys(endpoint_ids))
        if not wanted:
            return []
        placeholders = ", ".join("?" * len(wanted))
        rows = conn.execute(
            f"SELECT id FROM endpoints WHERE active = 1 AND id IN ({placeholders})",
            wanted,
        ).fetchall()
        found = {row["id"] for row in rows}
        missing = [endpoint_id for endpoint_id in wanted if endpoint_id not in found]
        if missing:
            raise NotFound(f"unknown or inactive endpoint(s): {', '.join(missing)}")
        return wanted

    # -- event reads -------------------------------------------------------

    def get_event(self, event_id: str) -> Event:
        row = self.conn().execute(
            "SELECT seq, id, event_type, payload, idempotency_key, created_at_ms"
            " FROM events WHERE id = ?",
            (event_id,),
        ).fetchone()
        if row is None:
            raise NotFound(f"event {event_id} not found")
        return Event(
            seq=row["seq"],
            id=row["id"],
            event_type=row["event_type"],
            payload=row["payload"],
            idempotency_key=row["idempotency_key"],
            created_at_ms=row["created_at_ms"],
        )

    def list_deliveries(self, event_id: str) -> list[Delivery]:
        rows = self.conn().execute(
            "SELECT * FROM deliveries WHERE event_id = ? ORDER BY seq", (event_id,)
        ).fetchall()
        return [_delivery(row) for row in rows]

    def get_delivery(self, delivery_id: str) -> Delivery:
        row = self.conn().execute("SELECT * FROM deliveries WHERE id = ?", (delivery_id,)).fetchone()
        if row is None:
            raise NotFound(f"delivery {delivery_id} not found")
        return _delivery(row)

    def list_attempts(self, delivery_id: str) -> list[dict[str, object]]:
        rows = self.conn().execute(
            "SELECT generation, attempt_number, worker_id, started_at_ms, finished_at_ms,"
            " duration_ms, status_code, error FROM attempts WHERE delivery_id = ? ORDER BY seq",
            (delivery_id,),
        ).fetchall()
        return [dict(row) for row in rows]

    def dead_letters(self, limit: int = 100) -> list[Delivery]:
        rows = self.conn().execute(
            "SELECT * FROM deliveries WHERE status = 'dead' ORDER BY updated_at_ms, seq LIMIT ?",
            (limit,),
        ).fetchall()
        return [_delivery(row) for row in rows]

    # -- claiming ----------------------------------------------------------

    def claim(self, worker_id: str, *, limit: int = 8, lease_ms: int = 10_000) -> list[Claim]:
        """Take up to `limit` due deliveries, extending their lease.

        Due means pending-and-due, or inflight-with-an-expired-lease (the
        previous owner is presumed dead). Both branches are a single statement
        each, and both run in one write transaction, so a row is selected and
        marked atomically.

        `lease_ms` is clamped to at least 1: a lease that expires at `now` would
        make branch 1's fresh claims immediately eligible for branch 2, handing
        the same row out twice in one batch.
        """
        now = self.now_ms()
        lease_ms = max(1, lease_ms)
        lease_until = now + lease_ms
        limit = max(1, limit)
        params = {"worker": worker_id, "lease_until": lease_until, "now": now}
        conn = self.conn()
        with db.write_txn(conn) as tx:
            rows = tx.execute(
                CLAIM_PENDING_SQL, {**params, "limit": limit}
            ).fetchall()
            remaining = limit - len(rows)
            if remaining > 0:
                rows += tx.execute(
                    CLAIM_EXPIRED_SQL, {**params, "limit": remaining}
                ).fetchall()
            if not rows:
                return []
            claimed_ids = [row["id"] for row in rows]
            placeholders = ", ".join("?" * len(claimed_ids))
            details = {
                row["id"]: row
                for row in tx.execute(
                    "SELECT d.id, e.event_type, e.payload, ep.url, ep.secret"
                    "  FROM deliveries d"
                    "  JOIN events e     ON e.id = d.event_id"
                    "  JOIN endpoints ep ON ep.id = d.endpoint_id"
                    f" WHERE d.id IN ({placeholders})",
                    claimed_ids,
                ).fetchall()
            }
        claims = []
        for row in rows:
            detail = details[row["id"]]
            claims.append(
                Claim(
                    id=row["id"],
                    event_id=row["event_id"],
                    endpoint_id=row["endpoint_id"],
                    worker_id=worker_id,
                    attempt_number=row["attempt_count"],
                    generation=row["generation"],
                    started_at_ms=now,
                    lease_expires_at_ms=row["lease_expires_at_ms"],
                    event_type=detail["event_type"],
                    payload=detail["payload"],
                    url=detail["url"],
                    secret=detail["secret"],
                )
            )
        return claims

    def renew(self, claim: Claim, *, lease_ms: int) -> bool:
        """Extend a lease we still hold. False means this claim no longer owns it."""
        now = self.now_ms()
        conn = self.conn()
        with db.write_txn(conn) as tx:
            cur = tx.execute(
                "UPDATE deliveries SET lease_expires_at_ms = ?, updated_at_ms = ?"
                f" WHERE {FENCE_SQL}",
                (now + lease_ms, now, claim.id, claim.worker_id, claim.generation, claim.attempt_number),
            )
            return cur.rowcount == 1

    # -- outcomes ----------------------------------------------------------

    def ack(self, claim: Claim, *, status_code: int | None, duration_ms: int) -> bool:
        """Record success. False means our lease was gone -- the result is discarded."""
        now = self.now_ms()
        conn = self.conn()
        with db.write_txn(conn) as tx:
            self._record_attempt(tx, claim, status_code, duration_ms, None, now)
            cur = tx.execute(
                "UPDATE deliveries"
                "   SET status = 'delivered', lease_owner = NULL, lease_expires_at_ms = NULL,"
                "       last_status_code = ?, last_error = NULL, updated_at_ms = ?"
                f" WHERE {FENCE_SQL}",
                (
                    status_code, now, claim.id, claim.worker_id,
                    claim.generation, claim.attempt_number,
                ),
            )
            return cur.rowcount == 1

    def nack(
        self,
        claim: Claim,
        *,
        retry: bool,
        retry_delay_ms: int = 0,
        status_code: int | None = None,
        error: str | None = None,
        duration_ms: int = 0,
        max_attempts: int = 5,
    ) -> str:
        """Record a failed attempt. Returns 'pending', 'dead' or 'lost'."""
        now = self.now_ms()
        conn = self.conn()
        with db.write_txn(conn) as tx:
            self._record_attempt(tx, claim, status_code, duration_ms, error, now)
            row = tx.execute(
                "SELECT attempt_count, generation, status, lease_owner FROM deliveries WHERE id = ?",
                (claim.id,),
            ).fetchone()
            if not _fenced(row, claim):
                return "lost"

            exhausted = row["attempt_count"] >= max_attempts
            if not retry or exhausted:
                tx.execute(
                    "UPDATE deliveries"
                    "   SET status = 'dead', lease_owner = NULL, lease_expires_at_ms = NULL,"
                    "       last_status_code = ?, last_error = ?, updated_at_ms = ?"
                    f" WHERE {FENCE_SQL}",
                    (
                        status_code, error, now,
                        claim.id, claim.worker_id, claim.generation, claim.attempt_number,
                    ),
                )
                return "dead"

            tx.execute(
                "UPDATE deliveries"
                "   SET status = 'pending', lease_owner = NULL, lease_expires_at_ms = NULL,"
                "       next_attempt_at_ms = ?, last_status_code = ?, last_error = ?,"
                "       updated_at_ms = ?"
                f" WHERE {FENCE_SQL}",
                (
                    now + max(0, retry_delay_ms), status_code, error, now,
                    claim.id, claim.worker_id, claim.generation, claim.attempt_number,
                ),
            )
            return "pending"

    def _record_attempt(
        self,
        conn: sqlite3.Connection,
        claim: Claim,
        status_code: int | None,
        duration_ms: int,
        error: str | None,
        now: int,
    ) -> None:
        """Attempt history is append-only and written even when the lease is lost."""
        conn.execute(
            "INSERT INTO attempts"
            " (delivery_id, generation, attempt_number, worker_id, started_at_ms,"
            "  finished_at_ms, duration_ms, status_code, error)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                claim.id,
                claim.generation,
                claim.attempt_number,
                claim.worker_id,
                claim.started_at_ms,
                now,
                max(0, duration_ms),
                status_code,
                error,
            ),
        )

    _REPLAY_SET = (
        "   SET status = 'pending', attempt_count = 0, generation = generation + 1,"
        "       lease_owner = NULL,"
        "       lease_expires_at_ms = NULL, next_attempt_at_ms = :now,"
        "       updated_at_ms = :now, last_error = NULL"
    )

    def replay(self, delivery_id: str) -> bool:
        """Re-queue a dead (or already delivered) delivery with a fresh budget."""
        conn = self.conn()
        with db.write_txn(conn) as tx:
            row = tx.execute(
                "SELECT endpoint_id FROM deliveries"
                " WHERE id = :id AND status IN ('dead', 'delivered')",
                {"id": delivery_id},
            ).fetchone()
            if row is None:
                return False
            tx.execute(
                f"UPDATE deliveries {self._REPLAY_SET} WHERE id = :id",
                {"now": self.now_ms(), "id": delivery_id},
            )
            # A dead row kept whatever flag it had when it died, so reviving it
            # has to be reconciled with the endpoint's current state.
            self._sync_endpoint_active(tx, row["endpoint_id"])
            return True

    def replay_dead(self, *, limit: int = 1000) -> int:
        conn = self.conn()
        with db.write_txn(conn) as tx:
            targets = tx.execute(
                "SELECT DISTINCT endpoint_id FROM deliveries WHERE status = 'dead' AND seq IN"
                "       (SELECT seq FROM deliveries WHERE status = 'dead' ORDER BY seq LIMIT :limit)",
                {"limit": limit},
            ).fetchall()
            if not targets:
                return 0
            cur = tx.execute(
                f"UPDATE deliveries {self._REPLAY_SET}"
                " WHERE status = 'dead' AND seq IN"
                "       (SELECT seq FROM deliveries WHERE status = 'dead' ORDER BY seq LIMIT :limit)",
                {"now": self.now_ms(), "limit": limit},
            )
            for row in targets:
                self._sync_endpoint_active(tx, row["endpoint_id"])
            return cur.rowcount

    # -- counters ----------------------------------------------------------

    def attempts_total(self) -> int:
        row = self.conn().execute("SELECT COUNT(*) AS n FROM attempts").fetchone()
        return row["n"]

    def summary(self) -> QueueSummary:
        conn = self.conn()
        counts = {"pending": 0, "inflight": 0, "delivered": 0, "dead": 0}
        for row in conn.execute(
            "SELECT status, COUNT(*) AS n FROM deliveries GROUP BY status"
        ).fetchall():
            counts[row["status"]] = row["n"]
        now = self.now_ms()
        # The complement of CLAIMABLE.
        paused = conn.execute(
            "SELECT COUNT(*) AS n FROM deliveries"
            " WHERE status IN ('pending', 'inflight') AND endpoint_active = 0"
        ).fetchone()["n"]
        # Age is measured from when the delivery was created, not from when it
        # is next due: a row inside a 60s backoff is not "0ms old", and a gauge
        # that reads 0 during every backoff storm is useless to alert on.
        oldest = conn.execute(
            "SELECT MIN(created_at_ms) AS t FROM deliveries"
            " WHERE status = 'pending' AND endpoint_active = 1"
        ).fetchone()["t"]
        latency = conn.execute(
            "SELECT COUNT(*) AS n, COALESCE(SUM(duration_ms), 0) AS total"
            "  FROM attempts WHERE status_code BETWEEN 200 AND 299"
        ).fetchone()
        return QueueSummary(
            pending=counts["pending"],
            inflight=counts["inflight"],
            delivered=counts["delivered"],
            dead=counts["dead"],
            paused=paused,
            oldest_pending_age_ms=max(0, now - oldest) if oldest is not None else 0,
            delivery_latency_sum_ms=latency["total"],
            delivery_latency_count=latency["n"],
        )


# -- helpers ---------------------------------------------------------------


def canonical_json(payload: object) -> str:
    """Canonical bytes to sign and to store.

    The signature is computed over the exact bytes that go on the wire, so the
    stored form must be the sent form. Sorting keys and stripping whitespace
    makes the same payload produce the same bytes every time.

    `payload` is a JSON-serializable value, not pre-serialized text: a string
    payload is a JSON string on the wire, and quoting it here is what keeps
    that unambiguous.
    """
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _fenced(row: sqlite3.Row | None, claim: Claim) -> bool:
    """True when `row` is still the exact grant `claim` was issued for."""
    return (
        row is not None
        and row["status"] == "inflight"
        and row["lease_owner"] == claim.worker_id
        and row["generation"] == claim.generation
        and row["attempt_count"] == claim.attempt_number
    )


def _endpoint(row: sqlite3.Row) -> Endpoint:
    return Endpoint(
        id=row["id"],
        url=row["url"],
        description=row["description"],
        event_types=row["event_types"],
        active=bool(row["active"]),
        created_at_ms=row["created_at_ms"],
    )


def _delivery(row: sqlite3.Row) -> Delivery:
    return Delivery(
        id=row["id"],
        event_id=row["event_id"],
        endpoint_id=row["endpoint_id"],
        status=row["status"],
        attempt_count=row["attempt_count"],
        generation=row["generation"],
        next_attempt_at_ms=row["next_attempt_at_ms"],
        lease_owner=row["lease_owner"],
        lease_expires_at_ms=row["lease_expires_at_ms"],
        last_status_code=row["last_status_code"],
        last_error=row["last_error"],
        created_at_ms=row["created_at_ms"],
        updated_at_ms=row["updated_at_ms"],
    )
