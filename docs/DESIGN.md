# Design

Relay is a durable queue with one job: hand an event to somebody else's HTTP
endpoint until they accept it, without losing it and without flooding them.

This document is the reasoning behind each mechanism, what it costs, and what
would change on a different storage engine.

## The shape

```
producer ──POST /v1/events──▶ API ──▶ events + deliveries (one txn)
                                          │
                                        claim (lease)
                                          │
                                       worker ──POST + HMAC──▶ subscriber
                                          │
                                    ack / nack
                                     │        │
                                 delivered   pending ──▶ … ──▶ dead (DLQ)
```

An **event** is the thing that happened. A **delivery** is the obligation to
tell one subscriber about it. Fan-out is materialized at enqueue time, so a
subscriber that registers tomorrow does not suddenly receive yesterday's
traffic, and the queue is a flat table of work rather than a join at claim time.

## Claiming

### Two branches, one transaction

Due work comes in two flavours: a delivery that has never been attempted, and a
delivery whose worker is presumed dead because its lease expired. They live in
the same table and are claimed by two statements inside one `BEGIN IMMEDIATE`:

```sql
BEGIN IMMEDIATE;

-- Branch 1: never attempted, or scheduled for retry, and now due.
UPDATE deliveries
   SET status = 'inflight', lease_owner = :worker,
       lease_expires_at_ms = :lease_until,
       attempt_count = attempt_count + 1, updated_at_ms = :now
 WHERE seq IN (
        SELECT seq FROM deliveries
         WHERE status = 'pending' AND endpoint_active = 1
           AND next_attempt_at_ms <= :now
         ORDER BY next_attempt_at_ms, seq
         LIMIT :limit
       )
RETURNING seq, id, event_id, endpoint_id, attempt_count, lease_expires_at_ms;

-- Branch 2: abandoned mid-flight, with whatever budget is left.
UPDATE deliveries
   SET status = 'inflight', lease_owner = :worker,
       lease_expires_at_ms = :lease_until,
       attempt_count = attempt_count + 1, updated_at_ms = :now
 WHERE seq IN (
        SELECT seq FROM deliveries
         WHERE status = 'inflight' AND endpoint_active = 1
           AND lease_expires_at_ms IS NOT NULL
           AND lease_expires_at_ms <= :now
         ORDER BY lease_expires_at_ms, seq
         LIMIT :remaining
       )
RETURNING seq, id, event_id, endpoint_id, attempt_count, lease_expires_at_ms;

COMMIT;
```

Branch 2 only runs if branch 1 filled fewer than `limit` slots.

### Why two statements instead of one `OR`

The obvious version is a single statement with
`WHERE (pending AND due) OR (inflight AND lease expired)`. It is correct, and it
was the first implementation, but `EXPLAIN QUERY PLAN` showed the planner taking
the status index and then `USE TEMP B-TREE FOR ORDER BY` — sorting the entire
candidate set on every claim, every time. That is invisible with twenty pending
rows and quadratic-feeling with a hundred thousand.

Split, each branch has a `WHERE` prefix that exactly matches an index, so the
`ORDER BY` is satisfied by the index walk and the scan stops after `LIMIT` rows.

```sql
CREATE INDEX ix_deliveries_pending
    ON deliveries (endpoint_active, next_attempt_at_ms, seq)
    WHERE status = 'pending';

CREATE INDEX ix_deliveries_expired
    ON deliveries (endpoint_active, lease_expires_at_ms, seq)
    WHERE status = 'inflight';
```

Partial, so a delivered row leaves the index instead of bloating it. That detail
was measured, not assumed: the first version of these two indexes covered every
row, and the 50-worker drain got *slower* than before the change, because every
delivered row stayed in both B-trees.

`tests/test_store_claim.py::test_claim_queries_use_their_index_without_sorting`
runs `EXPLAIN QUERY PLAN` on both statements and asserts that the intended index
is chosen and `TEMP B-TREE` is absent. Without that test, a future edit that
reorders a predicate would silently restore the sort.

### Why `BEGIN IMMEDIATE`

`BEGIN IMMEDIATE` takes SQLite's write lock at the start of the transaction, so
concurrent claims are serialized rather than interleaved. Combined with
`UPDATE ... WHERE seq IN (SELECT ...)` — a single statement, no read-then-write
gap — two workers cannot both select the same due row.

This is the SQLite substitute for `SELECT ... FOR UPDATE SKIP LOCKED`, and it is
the reason the ceiling in [benchmarks.md](benchmarks.md) looks the way it does:
serialized writers mean more workers is *slower*, not faster.

### Why a lease, not a lock

A row lock held across an HTTP request would tie a database transaction to a
third party's latency, and the database would release it when the connection
died — with no way to tell "the request never went out" from "the receiver got it
and we lost the ack". A lease with an expiry is a statement about *time*: after
`lease_expires_at_ms`, the row may be claimed again. That is exactly what makes
delivery at-least-once rather than at-most-once.

### Why attempts are counted at claim time

`attempt_count` is incremented by the claim, before any HTTP happens. The
alternative — increment on failure — means a process that crashes mid-request
leaves the counter untouched, so a payload that reliably kills the worker would
be redelivered forever. Counting at claim makes the budget monotone with respect
to *attempts made*, including the ones whose outcome we never learned.

The cost is that a crashed attempt consumes budget. That is the safe direction.

## Fencing

`renew`, `ack` and `nack` are conditional writes:

```sql
UPDATE deliveries
   SET status = 'delivered', lease_owner = NULL, ...
 WHERE id = :id AND status = 'inflight' AND lease_owner = :worker
   AND generation = :generation AND attempt_count = :attempt;
```

The token is the triple `(lease_owner, generation, attempt_count)`, not the
worker id alone. Worker ids are operator-supplied (`relay worker --worker-id`),
so two processes can share one; `attempt_count` changes on every claim and
`generation` on every replay, so the triple names one specific grant of the row.
Fencing on the id alone would let an older claim clobber a lease the same worker
name had just taken over, discarding the newer worker's result and sending a
duplicate.

If `rowcount == 0`, this claim's lease had already been stolen and its result is
discarded. Without that guard:

1. worker A claims, and its request hangs;
2. the lease expires, worker B reclaims and delivers successfully;
3. A finally gets a 500 and writes `pending`, resurrecting a delivery that was
   already delivered — and the subscriber gets it twice.

The attempt is recorded either way. Attempt history is an append-only audit log;
it is deliberately not gated on holding the lease, because "what this worker
tried" is true regardless of who owns the row now.

## Lease heartbeat

A lease shorter than the receiver's latency would be a self-inflicted duplicate
generator. The worker therefore renews the leases of its in-flight batch every
`lease_ms / 3` from a daemon thread, and stops renewing a row as soon as
`renew()` reports that it no longer owns it.

`tests/test_worker.py::test_heartbeat_keeps_a_slow_delivery_from_being_stolen`
runs a sender that sleeps for 1 s against a 600 ms lease and asserts a
scavenging worker finds nothing.

## Backoff

Full jitter:

```
window(attempt) = min(cap, base * 2^(attempt-1))
delay           = uniform(0, window)
```

Uniform over the whole window, not the common `window/2 + rand(window/2)`. The
problem being solved is correlated failure: a subscriber restarts and every
delivery that was mid-flight fails at once. With half-jitter they still arrive
in a clump around the halfway point; with full jitter they spread across the
whole window.

`Retry-After` overrides the computation, capped at `cap_ms`. Honouring it
verbatim would let a hostile or broken endpoint park a delivery for a day, so the
cap bounds how much a receiver can dictate.

## Failure classification

| Class | Codes | Why |
| --- | --- | --- |
| Success | 2xx | Accepted |
| Retryable | 408, 425, 429, 5xx, timeouts, connection errors | The receiver may be able to take it later |
| Permanent | other 4xx | The request is wrong or the endpoint is gone; retrying changes nothing |
| Refused | 3xx | Following a redirect sends a signed payload to a host the subscriber never registered |

Redirects are the interesting case. `urllib` follows them by default, which
would mean a 302 to `https://attacker.example` receives a validly signed body
produced by us. `delivery._NoRedirect` refuses them, and the delivery is parked
in the DLQ so an operator can see it.
`tests/test_end_to_end.py::test_redirect_is_refused_and_never_followed` puts a
live 302 in front of a second live server and asserts that the second server
receives nothing.

## Enqueue and idempotency

```sql
CREATE UNIQUE INDEX ux_events_idempotency
    ON events (idempotency_key) WHERE idempotency_key IS NOT NULL;
```

The check-then-insert runs inside the same `BEGIN IMMEDIATE` transaction as the
insert, so eight threads racing the same key are serialized: the first inserts,
the rest read the winner's row and return the same event id. The unique index is
the backstop, not the race winner — if a later change moved the check outside
the write transaction, the losing insert would fail loudly instead of creating a
second event. That distinction was checked, not assumed: dropping the index and
re-running the eight-thread race still produces exactly one event, which is how
the write ordering was identified as the mechanism.

The key identifies an *event*, not a request. A repeat with the same type and
payload returns the original (with its original fan-out); a repeat with a
different type or payload raises `IdempotencyConflict`, which the API reports as
`409`. Silently returning the old event while discarding the new body would make
a producer's retry with changed data look successful when it was not. Payloads
are compared in canonical form, so key order does not matter.

Fan-out and the backlog check happen in the same transaction as the event
insert. Two consequences:

- A `429` never leaves a half-fanned-out event behind.
- The backlog count cannot be stale, because the count and the insert are in one
  serialized transaction. A ceiling enforced outside a transaction would be a
  race.

## Pausing a subscriber

`endpoints.active` is a subscriber-level switch, but the claim query cannot
afford to join `endpoints` — the join would destroy the index order that the
two-branch split just established, and bring back the sort.

So the flag is denormalised onto `deliveries.endpoint_active`, maintained in the
same transaction as the pause/resume:

```sql
UPDATE endpoints   SET active = :flag WHERE id = :id;
UPDATE deliveries  SET endpoint_active = :flag
 WHERE endpoint_id = :id AND status IN ('pending', 'inflight');
```

Two things follow, and both are tested:

1. **Paused rows are not claimed.** Once paused, a subscriber receives nothing
   until resumed, at which point its backlog becomes claimable again.
2. **Paused rows do not consume the queue.** The backpressure ceiling counts only
   `endpoint_active = 1` rows. Before that fix, a paused subscriber's backlog
   could fill the ceiling and return `429` to producers of a *different*,
   healthy subscriber — and worse, because the claim filters paused rows, a
   batch-sized head of paused work made every claim return empty while real work
   sat behind it. That is a full queue stall caused by a routine operation, so it
   is called out here rather than buried in a changelog.

## Crash recovery, precisely

What is actually guaranteed when a process dies between "socket wrote the
request" and "ack committed":

- The receiver may or may not have processed the request. Unknown, by
  construction.
- The lease expires, another worker claims the row, `attempt_count` is already
  incremented, and the delivery is sent again.
- Therefore: **at least once**, never **at most once**, and never silently
  dropped.

`tests/test_crash_recovery.py` demonstrates this with a real killed process, not
a simulated exception: a child process claims a delivery, opens a socket to a
receiver that accepts and never answers, and is killed while blocked there. The
parent then reclaims the delivery after the lease lapses and delivers it as
attempt 2.

## Known limitations

These are real, and they are the honest boundary of the current version.

1. **Single node, single writer — and more workers is slower.** Measured in
   [benchmarks.md](benchmarks.md): a median of ~1,320 deliveries/s with two or
   four workers, 156/s with fifty. Every claim and ack is a write transaction and
   SQLite serializes writers, so concurrency past a handful of workers is pure
   convoy. The operational answer is two to four worker processes per node — one
   cannot overlap its own work with its transactions, and fifty is an eighth of
   the throughput.

   Idle polling counts as load here: a worker that re-polls every millisecond
   takes the same write lock as one doing work. Backing off when the queue is
   empty is not politeness, it is contention control, and my first benchmark
   halved its own numbers by getting that wrong.
2. **No global ordering.** FIFO is per queue by due time. Two events for the same
   subscriber may be in flight simultaneously, and a retried event can arrive
   after a later one. Subscribers that need ordering must carry a sequence number
   in the payload and handle it themselves.
3. **No retention policy.** Events and attempts grow without bound. A production
   deployment needs a TTL/compaction job, and the attempts table is the first
   thing that will need partitioning.
4. **Coarse auth.** One bearer token, one tenant. No per-endpoint credentials,
   no quotas, no rate limits per subscriber.
5. **SSRF is not mitigated.** A subscriber can point an endpoint at
   `169.254.169.254` or `127.0.0.1`. A real deployment must resolve and pin
   addresses and refuse private ranges.
6. **`replay` resets the budget.** An operator can loop a poison payload through
   the DLQ indefinitely; that is a deliberate human-in-the-loop trade-off.
7. **No batching or connection reuse.** One HTTP request per delivery, one
   connection per request. The HTTP path is ~6× slower than the queue path
   because of it, and a keep-alive pool is the obvious next optimisation.
8. **Pause fan-out is O(rows).** Resuming a subscriber with a large backlog
   rewrites every non-terminal row for that endpoint. Fine at these sizes;
   a flag table would be better at millions.

## The Postgres translation

Not implemented, and not claimed to be tested — this machine has no Postgres
server, and shipping a second storage path I could not run would be worse than
not shipping it. What changes:

```sql
WITH claimed AS (
    SELECT seq
      FROM deliveries
     WHERE endpoint_active
       AND ((status = 'pending'  AND next_attempt_at_ms  <= now_ms())
         OR (status = 'inflight' AND lease_expires_at_ms <= now_ms()))
     ORDER BY next_attempt_at_ms, seq
     FOR UPDATE SKIP LOCKED
     LIMIT $1
)
UPDATE deliveries d
   SET status = 'inflight', lease_owner = $2,
       lease_expires_at_ms = now_ms() + $3,
       attempt_count = attempt_count + 1, updated_at_ms = now_ms()
  FROM claimed c
 WHERE d.seq = c.seq
RETURNING d.seq, d.id, d.event_id, d.endpoint_id, d.attempt_count;
```

`SKIP LOCKED` lets N workers claim disjoint batches **in parallel** instead of
queueing on one writer, which removes limitation 1 — and with it the reason the
worker sweep slopes downward. The rest of the design is unchanged, because every
other mechanism is written against the state machine rather than against SQLite:

- `BEGIN IMMEDIATE` disappears; row locks replace it, and the `OR` in the CTE is
  fine again because `SKIP LOCKED` resolves contention before ordering matters.
- The two partial indexes become one index on
  `(endpoint_active, next_attempt_at_ms, seq)` plus a partial one on
  `(endpoint_active, lease_expires_at_ms, seq) WHERE status = 'inflight'`.
- `events.seq INTEGER PRIMARY KEY` becomes `BIGSERIAL` or an identity column.
- Timestamps become `timestamptz`; millisecond integers exist only because SQLite
  has no date type and integer comparison is unambiguous.
- Time-travel tests need `now_ms()` to be stubtable, rather than an injected
  clock object.
- WAL mode and `busy_timeout` retries go away; `deadlock_timeout` and statement
  timeouts take their place.

The store's contract is deliberately narrow — `enqueue`, `claim`, `renew`, `ack`,
`nack`, `replay`, `summary` — so a second adapter *would* be a class behind those
methods plus a conformance suite run against both. Neither exists yet; the
current `Worker` and `metrics.render` take the concrete `Store`.

## What I chose not to build

- **A message broker.** Redis Streams or SQS would make claiming someone else's
  problem, and the exercise is the claim protocol.
- **Exactly-once delivery.** See the README: it is not a sender-side property.
- **An admin UI.** `relay status` and `/v1/stats` cover the operational
  questions this version is meant to answer.
- **Retry budget per endpoint.** A single global `max_attempts` is enough at
  this size; per-subscriber policy belongs with per-subscriber auth and quotas.
- **A second storage adapter.** Written up above, deliberately not half-built.
