# Relay

[![ci](https://github.com/mahirxspencer/relay/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/mahirxspencer/relay/actions/workflows/ci.yml)

At-least-once webhook delivery: idempotent enqueue, leased claims with fencing,
exponential backoff with jitter, a dead-letter queue, and HMAC-signed requests.

Relay is the queue between your application and somebody else's HTTP endpoint.
It accepts an event once, fans it out to every subscriber that wants it, and
keeps retrying each delivery until the subscriber accepts it or the retry budget
runs out — then parks it in a dead-letter queue you can replay.

Single node, one SQLite file, no broker to operate. The delivery semantics are
the point, so they are spelled out below and each one has a test that fails if
it breaks.

**Storage is SQLite, on one node.** The Postgres `SKIP LOCKED` translation is
written up in [docs/DESIGN.md](docs/DESIGN.md) but **not implemented**: there is
no Postgres server on the machine this was built and tested on, and an untested
second storage path would be worse than an honest single one. Everything below
is implemented and has a test.

## What it proves

Two properties carry the argument, and each has a test that fails if it breaks:

- **Durability.** A worker is killed mid-request — `TerminateProcess` on
  Windows, `SIGKILL` on Linux — while blocked on a receiver that never
  answers. Its lease lapses, another worker reclaims the delivery as
  attempt 2, and the event is delivered. Nothing is lost, and the crashed
  attempt still counts against the retry budget.
  `pytest tests/test_crash_recovery.py -q`
- **Backpressure.** The queue is bounded and says so: at `RELAY_MAX_PENDING` the
  API returns `429` with `Retry-After` and writes nothing, and a paused
  subscriber's backlog is neither claimed nor counted against the ceiling.
  `pytest -q -k "backpressure or paused"`

## What it guarantees

| Property | Guarantee | How it is enforced |
| --- | --- | --- |
| Enqueue | **Exactly once per idempotency key** | Check and insert share one `BEGIN IMMEDIATE`, so concurrent retries serialize; a unique partial index on `events.idempotency_key` is the backstop. A repeat returns the original event; a repeat with a *different* body is a `409` |
| Delivery | **At least once** | A delivery leaves the queue only after a 2xx from the subscriber |
| Duplicates | **Possible** after a crash or lost lease | Worker killed mid-request → lease expires → another worker reclaims and sends again |
| Retries | **Bounded**, `max_attempts` in total | Attempt counted at claim time, so a crash loop cannot redeliver forever |
| Ordering | FIFO by due time inside one queue | `ORDER BY next_attempt_at_ms, seq`. There is no global ordering guarantee |
| Backpressure | Bounded backlog, `429` + `Retry-After` | Backlog check and insert share one write transaction; paused subscribers do not consume the budget |
| Pausing | A paused subscriber is skipped, not built up against | Its pending rows are excluded from the claim and from the backpressure ceiling until resumed |
| Authenticity | HMAC-SHA256 over `timestamp.body` | Signature covers the exact bytes on the wire; timestamp is inside the signed material |

Relay does **not** claim exactly-once delivery. That is not achievable without
the receiver participating, so instead it gives you what makes receiver-side
dedupe trivial: a stable `X-Relay-Delivery-Id` that survives retries and
replays, and `X-Relay-Attempt` so the receiver can distinguish a first send from
a duplicate.

## Quick start

```bash
python -m venv .venv && .venv/Scripts/activate      # or: source .venv/bin/activate
pip install -e ".[dev]"

python -m relay init                                # create relay.db
python -m relay endpoint --url http://127.0.0.1:9901/hooks
#   prints the endpoint id and its signing secret, once
```

Three terminals:

```bash
# 1. a receiver that verifies signatures (pass the secret printed above)
python scripts/receiver.py --port 9901 --secret <secret> --fail-first 1

# 2. the API
python -m relay serve --port 8080

# 3. a worker
python -m relay worker
```

Then:

```bash
curl -X POST localhost:8080/v1/events \
  -H 'content-type: application/json' \
  -d '{"event_type":"order.created","payload":{"order_id":"ord_1042"},"idempotency_key":"order-1042"}'
```

Send that twice: the second call returns `"created": false` and the same
`event_id`. Watch the receiver retry once and then accept, and
`python -m relay status` show `delivered 1`.

`python scripts/demo.py` runs the whole story in one process — two subscribers,
one flaky and one permanently broken, a retry, a DLQ entry, a replay — and
prints each step as it happens. [docs/demo.log](docs/demo.log) is one recorded
run of it; ids, ports and retry timing differ between runs.

## API

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/v1/endpoints` | Register a subscriber. Returns the signing secret once |
| `GET` | `/v1/endpoints` | List subscribers (never secrets) |
| `PATCH` | `/v1/endpoints/{id}` | Pause or resume a subscriber |
| `POST` | `/v1/events` | Enqueue; fans out to matching subscribers, returns `202`, or `409` when no active subscriber can take it |
| `GET` | `/v1/events/{id}` | Event plus the state of each delivery |
| `GET` | `/v1/deliveries/{id}` | One delivery plus its attempt history |
| `POST` | `/v1/deliveries/{id}/replay` | Re-queue a dead or delivered delivery |
| `GET` | `/v1/stats` | Queue counters as JSON |
| `GET` | `/metrics` | Prometheus text exposition |
| `GET` | `/healthz` | Liveness |

`POST /v1/events` body:

```json
{
  "event_type": "order.created",
  "payload": {"order_id": "ord_1042"},
  "endpoint_ids": ["ep_...", "ep_..."],
  "idempotency_key": "order-1042"
}
```

`endpoint_ids` is optional: without it the event fans out to every active
endpoint subscribed to `event_type` (`"*"` or a CSV list). The payload limit is
256 KiB (`RELAY_MAX_PAYLOAD_BYTES`) and oversized bodies get `413`.

Set `RELAY_API_TOKEN` to require `Authorization: Bearer <token>` on `/v1/*`.
`/healthz` and `/metrics` stay open for probes and scrapers.

## Verifying a delivery

Every request carries:

```
X-Relay-Signature: v1=<hex hmac-sha256>
X-Relay-Timestamp: 1700000000
X-Relay-Delivery-Id: dlv_...
X-Relay-Event-Id: evt_...
X-Relay-Attempt: 1
```

Receiver side, in full — verify before parsing anything, because the signature
is over the raw bytes:

```python
import hashlib
import hmac
import time

def verify(secret: str, body: bytes, signature: str | None, timestamp: str | None,
           tolerance: int = 300) -> bool:
    if not signature or not timestamp:
        return False
    sent_at = int(timestamp)
    if abs(time.time() - sent_at) > tolerance:
        return False
    expected = "v1=" + hmac.new(
        secret.encode(), f"{sent_at}.".encode() + body, hashlib.sha256
    ).hexdigest()
    return hmac.compare_digest(expected, signature)
```

Relay itself never verifies an inbound signature — it only signs what it sends.
The 300-second window belongs to your receiver; tighten it if your clocks are
trustworthy.

The timestamp is inside the signed material, so a captured request cannot be
replayed with a fresh timestamp. A body altered in transit fails verification
even though the signature header is intact — `tests/test_end_to_end.py` proves
both against a real socket.

## Failure model

| What happened | What Relay does |
| --- | --- |
| Receiver returns 2xx | `delivered`; lease cleared; attempt recorded |
| 408, 425, 429, 5xx, timeout, connection error | Retried with full-jitter exponential backoff |
| 429 or 503 with `Retry-After` | Uses the receiver's delay, capped at `RELAY_BACKOFF_CAP_MS` |
| Other 4xx (404, 410, 422, …) | Straight to the DLQ — no point retrying a gone endpoint |
| 3xx redirect | Refused and treated as permanent. A signed payload must not be forwarded to an unregistered host |
| `max_attempts` reached | `dead` (DLQ), replayable |
| Worker killed mid-request | Lease expires, another worker reclaims it, the crashed attempt still counts against the budget |
| Worker returns after its lease was stolen | Its result is discarded (fenced); the attempt stays in the audit log |
| Backlog at `RELAY_MAX_PENDING` | `429` with `Retry-After: 1`, nothing written |
| No active subscriber for the event type | `409`, nothing written — the type is routable, but every subscriber for it is paused, or none is registered. Naming that paused endpoint explicitly is a `404` instead |

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `RELAY_DB` | `relay.db` | SQLite database path |
| `RELAY_API_TOKEN` | unset | Bearer token required on `/v1/*` |
| `RELAY_MAX_PENDING` | `10000` | Claimable backlog ceiling before `429` |
| `RELAY_LEASE_MS` | `10000` | Claim lease; must exceed your receiver's timeout |
| `RELAY_MAX_ATTEMPTS` | `5` | Total attempts before the DLQ |
| `RELAY_BATCH_SIZE` | `8` | Deliveries claimed per batch |
| `RELAY_CONCURRENCY` | `4` | HTTP threads per worker |
| `RELAY_POLL_MS` | `200` | Idle poll interval |
| `RELAY_BACKOFF_BASE_MS` | `500` | First backoff window |
| `RELAY_BACKOFF_CAP_MS` | `60000` | Backoff ceiling, also caps `Retry-After` |
| `RELAY_HTTP_TIMEOUT_S` | `10.0` | Per-attempt timeout |
| `RELAY_MAX_PAYLOAD_BYTES` | `262144` | Canonical payload limit; larger bodies get `413` |
| `RELAY_LOG_LEVEL` | `INFO` | CLI log level |

## Tests

```bash
pytest -q        # 78 of 79 tests, ~11s — the 50-worker drain is marked slow
pytest -m slow   # the 50-worker drain on its own: 5–13s on Windows, 1–2s in CI
```

CI runs both commands on Python 3.11–3.14, against whatever the open ranges in
`pyproject.toml` resolve to that day. That is the trade-off against a lock file:
the suite proves the project works on current dependencies, not on one pinned set.

What the suite actually pins down:

- **Claim protocol** — two workers never get the same row; an expired lease is
  reclaimable; a zombie's ack/nack is refused; `renew` only works for the owner;
  the fence holds even when two processes run under one `--worker-id`.
- **Crash safety** — `tests/test_crash_recovery.py` starts a child process that
  claims a delivery and blocks on a request to a receiver that never answers,
  kills it with `TerminateProcess` (no cleanup, no exception handler; the same
  `Popen.kill()` is `SIGKILL` on Linux), then shows a healthy worker reclaiming
  it after the lease lapses and delivering attempt 2.
- **Exactly-once enqueue** — eight threads racing the same idempotency key
  produce one event; the check and the insert share one write transaction, with
  the unique index as a backstop; reuse with a different body raises instead of
  silently discarding it.
- **Signing** — correct HMAC, tampered body, wrong secret, stale timestamp, and
  the same checks over a real socket. A real `302` is refused and the redirect
  target is asserted to receive nothing.
- **Retry policy** — retryable vs permanent status codes, `Retry-After`
  handling, full-jitter bounds, `max_attempts`, DLQ, replay.
- **Heartbeat** — a receiver slower than the lease does not lose the delivery.
- **Pausing** — paused rows are neither claimed nor counted against the
  backpressure ceiling, cannot crowd a claim batch, and a replayed delivery
  addressed to a paused subscriber stays queued until it resumes.
- **Query plan** — `EXPLAIN QUERY PLAN` on both claim branches asserts the
  intended index is used and no temp B-tree sort appears.
- **Contention** — 16 workers drain 1,000 events with exactly one claim each;
  the same assertion runs at 50 workers × 1,000 in the `slow`-marked test,
  which is the configuration the single writer makes worst.

## Capacity: where the limit is

This is the most useful measurement in the repo, and it is not a scalability
claim — it is where the ceiling is and what causes it.

Windows 11, 8 vCPU, Python 3.14.7. Three runs per configuration, batch 8,
medians with observed ranges; method and caveats in
[docs/benchmarks.md](docs/benchmarks.md).

Queue only (claim + ack, in-process sender), 2,000 events:

| Workers | Median | Observed range |
| --- | --- | --- |
| 1 | 681/s | 245–1,506/s |
| 2 | 1,318/s | 975–1,555/s |
| 4 | 1,338/s | 1,065–1,388/s |
| 8 | 835/s | 769–1,033/s |
| 16 | 701/s | 318–770/s |
| 50 | 156/s | 123–285/s |

**A handful of workers is fastest, and more is worse.** Two to four workers won
every run; by sixteen the median is half of that; at fifty it is an eighth.
Every claim and ack is a write transaction, SQLite serializes writers, and past
a handful of threads the workers spend their time queueing for the lock. The
recommended deployment is two to four worker processes per node — not one (it
cannot overlap work with its own transactions) and not fifty.

That is the diagnosis behind the Postgres path in
[docs/DESIGN.md](docs/DESIGN.md): `FOR UPDATE SKIP LOCKED` lets N workers claim
disjoint batches in parallel instead of serializing on one writer. Until that
exists, this is the honest ceiling.

End to end over real HTTP (threaded loopback receiver, one connection per
delivery), 1,000 events:

| Workers | Median | Observed range | p95 | Attempts |
| --- | --- | --- | --- | --- |
| 8 × 8 | 224/s | 219–280/s | 4–17 ms | 1,000 |
| 50 × 8 | 70/s | 51–99/s | 12 ms–1.6 s | 1,000 |

Every run delivered 1,000/1,000 with exactly 1,000 attempts. Enqueue runs at
~1,000–1,950 events/s.

Two caveats, both of which bit earlier versions of these numbers:

- **An idle worker must back off.** The first benchmark polled every 1 ms and
  produced roughly half these rates: an idle poll takes the same write lock as a
  real claim. The shipped `RELAY_POLL_MS` is 200; the sweeps use 5 ms.
- **A test receiver needs a real listen backlog.** `socketserver` defaults to 5,
  and with 50 workers each opening a connection, that dropped SYNs and showed up
  as failed attempts and a one-second p95. It was the harness, not the queue;
  with a 512 backlog, every run above is exactly 1,000 attempts.

## Design notes

The short version, with the reasoning in [docs/DESIGN.md](docs/DESIGN.md):

- **Claiming is one transaction, two statements.** Pending work and abandoned
  leases are separate branches, each backed by a partial index whose column
  order matches its `WHERE` prefix and `ORDER BY`, so neither sorts its
  candidate set. Both run inside `BEGIN IMMEDIATE`, so two workers cannot select
  the same row.
- **Attempts are counted at claim, not at completion.** A worker that dies
  mid-request cannot hand out an infinite retry budget.
- **Outcomes are fenced by the full claim.** `renew`/`ack`/`nack` are
  conditional on `(lease_owner, generation, attempt_count)`, so a worker that
  comes back after its lease was stolen cannot overwrite the outcome of the
  worker that replaced it — even if both processes run under one
  `--worker-id`.
- **Leases are renewed while in flight**, so a slow receiver is not punished by
  a scavenger taking the delivery.
- **Failures are classified, not uniformly retried.** A 404 is not worth five
  attempts.
- **Pause state is denormalised onto deliveries**, because filtering paused rows
  through a join would cost the claim query its index order.

## Non-goals

Deliberately out of scope for this version, so the code stays reviewable:

- Multi-tenancy and per-tenant quotas (one bearer token, one queue).
- Event retention/compaction (events are kept forever; no TTL job yet).
- Per-endpoint circuit breakers and subscription filters beyond event type.
- Cross-node coordination — that needs the Postgres path.
- Exactly-once delivery, which is not a property a sender can grant alone.

## Layout

```
relay/
  api.py        FastAPI app: endpoints, events, replay, metrics
  store.py      the queue: enqueue, claim, ack/nack, replay, counters
  db.py         schema, pragmas, retrying write transactions
  worker.py     claim -> deliver -> record, with a lease heartbeat
  delivery.py   one HTTP attempt, redirect refusal, response classification
  signing.py    HMAC-SHA256 signing and the reference verifier
  backoff.py    exponential backoff with full jitter
  metrics.py    Prometheus text exposition
  cli.py        init, endpoint, serve, worker, status, replay
tests/          79 tests, including a real kill mid-request and a 50-worker drain
scripts/        demo.py, load_test.py, bench_queue.py, receiver.py
docs/           DESIGN.md, benchmarks.md, demo.log
```

## Security

Relay signs what it sends; it does not secure its own surface. Set
`RELAY_API_TOKEN` before the API can be reached from another host — unset, it
leaves `/v1/*` open, and that is the default. The API speaks plain HTTP,
`relay.db` holds endpoint secrets in plaintext, and Relay will POST to any URL you
register, `127.0.0.1` included. [SECURITY.md](SECURITY.md) has the full list and
the private reporting channel.

## License

MIT — see [LICENSE](LICENSE).
