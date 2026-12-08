"""Claim protocol: atomicity, lease expiry, fencing, retry budget."""

from __future__ import annotations

import pytest

from relay.store import CLAIM_EXPIRED_SQL, CLAIM_PENDING_SQL
from tests.helpers import make_store


def test_claim_marks_inflight_and_counts_attempt(store):
    store.create_endpoint("http://127.0.0.1:9/a")
    store.enqueue("order.created", {"x": 1})

    claims = store.claim("w1", limit=10, lease_ms=1_000)

    assert len(claims) == 1
    claim = claims[0]
    assert claim.attempt_number == 1
    assert claim.worker_id == "w1"
    assert claim.event_type == "order.created"
    assert claim.payload == '{"x":1}'
    delivery = store.get_delivery(claim.id)
    assert delivery.status == "inflight"
    assert delivery.lease_owner == "w1"
    assert delivery.attempt_count == 1


@pytest.mark.parametrize("lease_ms", [0, 1])
def test_a_degenerate_lease_cannot_double_claim(tmp_path, lease_ms):
    """A lease expiring at `now` used to make branch 1's claim due for branch 2."""
    store, _ = make_store(tmp_path)
    store.create_endpoint("http://127.0.0.1:9/a")
    store.enqueue("order.created", {})

    claims = store.claim("w1", limit=8, lease_ms=lease_ms)

    assert len(claims) == 1
    assert len({claim.id for claim in claims}) == len(claims)
    assert store.get_delivery(claims[0].id).attempt_count == 1
    assert store.attempts_total() == 0


def test_the_pause_flag_always_matches_its_endpoint(store):
    """endpoint_active has one writer; this proves it stays consistent."""
    first = store.create_endpoint("http://127.0.0.1:9/a")
    second = store.create_endpoint("http://127.0.0.1:9/b")
    for _ in range(3):
        store.enqueue("order.created", {})

    claim = store.claim("w1", limit=1, lease_ms=1_000)[0]
    store.nack(claim, retry=False, status_code=404, max_attempts=1)

    store.set_endpoint_active(first.id, False)
    store.set_endpoint_active(second.id, True)   # already active
    store.set_endpoint_active(first.id, True)
    store.set_endpoint_active(first.id, False)
    store.replay(claim.id)
    store.replay_dead()
    store.set_endpoint_active(second.id, False)

    rows = store.conn().execute(
        "SELECT d.id, d.endpoint_active, e.active FROM deliveries d"
        "  JOIN endpoints e ON e.id = d.endpoint_id"
        " WHERE d.status IN ('pending', 'inflight')"
    ).fetchall()
    assert rows, "the test should leave some non-terminal rows behind"
    for row in rows:
        assert row["endpoint_active"] == row["active"], row["id"]


def test_two_workers_never_claim_the_same_delivery(store):
    store.create_endpoint("http://127.0.0.1:9/a")
    for _ in range(5):
        store.enqueue("order.created", {})

    first = store.claim("w1", limit=10, lease_ms=1_000)
    second = store.claim("w2", limit=10, lease_ms=1_000)

    assert len(first) == 5
    assert second == []
    assert {c.id for c in first}.isdisjoint({c.id for c in second})


def test_claim_respects_batch_limit_and_ordering(store):
    store.create_endpoint("http://127.0.0.1:9/a")
    for index in range(5):
        store.enqueue("order.created", {"i": index})

    batch = store.claim("w1", limit=3, lease_ms=1_000)
    assert len(batch) == 3
    assert [c.payload for c in batch] == ['{"i":0}', '{"i":1}', '{"i":2}']


def test_expired_lease_is_reclaimed_with_a_new_attempt_number(tmp_path):
    store, clock = make_store(tmp_path)
    store.create_endpoint("http://127.0.0.1:9/a")
    result = store.enqueue("order.created", {})

    first = store.claim("dead-worker", limit=1, lease_ms=500)
    assert len(first) == 1

    assert store.claim("w2", limit=1, lease_ms=500) == []  # lease still honoured
    clock.advance_ms(600)

    second = store.claim("w2", limit=1, lease_ms=500)
    assert len(second) == 1
    assert second[0].id == first[0].id
    assert second[0].attempt_number == 2
    assert store.get_delivery(result.delivery_ids[0]).attempt_count == 2


def test_zombie_worker_cannot_ack_after_lease_is_stolen(tmp_path):
    store, clock = make_store(tmp_path)
    store.create_endpoint("http://127.0.0.1:9/a")
    store.enqueue("order.created", {})

    zombie = store.claim("zombie", limit=1, lease_ms=500)[0]
    clock.advance_ms(600)
    survivor = store.claim("survivor", limit=1, lease_ms=5_000)[0]

    assert store.ack(zombie, status_code=200, duration_ms=5) is False
    assert store.get_delivery(zombie.id).status == "inflight"

    assert store.ack(survivor, status_code=200, duration_ms=5) is True
    assert store.get_delivery(survivor.id).status == "delivered"


def test_zombie_worker_cannot_nack_after_lease_is_stolen(tmp_path):
    store, clock = make_store(tmp_path)
    store.create_endpoint("http://127.0.0.1:9/a")
    store.enqueue("order.created", {})

    zombie = store.claim("zombie", limit=1, lease_ms=500)[0]
    clock.advance_ms(600)
    survivor = store.claim("survivor", limit=1, lease_ms=5_000)[0]

    assert store.nack(zombie, retry=True, retry_delay_ms=0) == "lost"
    # The survivor still holds the row, so the zombie did not return it to the queue.
    assert store.get_delivery(survivor.id).status == "inflight"
    assert store.get_delivery(survivor.id).attempt_count == 2


def test_a_reused_worker_id_cannot_clobber_a_newer_lease(tmp_path):
    """`relay worker --worker-id` lets two processes share one id.

    Fencing on the id alone would let the older claim nack a row the newer one
    still owns, which discards the newer worker's success and sends a duplicate.
    """
    store, clock = make_store(tmp_path)
    store.create_endpoint("http://127.0.0.1:9/a")
    store.enqueue("order.created", {})

    stale = store.claim("w1", limit=1, lease_ms=100)[0]
    clock.advance_ms(200)
    fresh = store.claim("w1", limit=1, lease_ms=10_000)[0]
    assert fresh.id == stale.id
    assert fresh.attempt_number == 2

    assert store.renew(stale, lease_ms=1_000) is False
    assert store.nack(stale, retry=True, retry_delay_ms=0) == "lost"
    delivery = store.get_delivery(fresh.id)
    assert delivery.status == "inflight"
    assert delivery.lease_owner == "w1"
    assert store.ack(fresh, status_code=200, duration_ms=1) is True


def test_a_reused_worker_id_cannot_ack_over_a_newer_lease(tmp_path):
    store, clock = make_store(tmp_path)
    store.create_endpoint("http://127.0.0.1:9/a")
    store.enqueue("order.created", {})

    stale = store.claim("w1", limit=1, lease_ms=100)[0]
    clock.advance_ms(200)
    fresh = store.claim("w1", limit=1, lease_ms=10_000)[0]

    assert store.ack(stale, status_code=200, duration_ms=1) is False
    assert store.get_delivery(fresh.id).status == "inflight"
    assert store.ack(fresh, status_code=200, duration_ms=1) is True


def test_generation_is_part_of_the_fence_across_a_replay(tmp_path):
    """Same owner, same attempt number, different replay: only generation differs.

    Without generation in the fence this stale ack would mark the row delivered
    and discard the live claim's result -- a duplicate send -- while every other
    fencing test still passed.
    """
    store, clock = make_store(tmp_path)
    store.create_endpoint("http://127.0.0.1:9/a")
    store.enqueue("order.created", {})

    # Generation 0, attempt 1 -- and no attempt recorded for it yet.
    stale = store.claim("w1", limit=1, lease_ms=100)[0]
    clock.advance_ms(200)
    second = store.claim("w1", limit=1, lease_ms=1_000)[0]
    assert store.nack(second, retry=False, status_code=410, max_attempts=1) == "dead"
    assert store.replay(second.id) is True

    fresh = store.claim("w1", limit=1, lease_ms=10_000)[0]
    assert fresh.worker_id == "w1"
    assert (fresh.generation, fresh.attempt_number) == (1, 1)

    assert store.ack(stale, status_code=200, duration_ms=1) is False
    assert store.get_delivery(fresh.id).status == "inflight"
    assert store.ack(fresh, status_code=200, duration_ms=1) is True


def test_attempt_history_is_kept_even_when_lease_is_lost(tmp_path):
    store, clock = make_store(tmp_path)
    store.create_endpoint("http://127.0.0.1:9/a")
    store.enqueue("order.created", {})

    zombie = store.claim("zombie", limit=1, lease_ms=500)[0]
    clock.advance_ms(600)
    survivor = store.claim("survivor", limit=1, lease_ms=5_000)[0]
    store.ack(zombie, status_code=200, duration_ms=1)
    store.ack(survivor, status_code=201, duration_ms=2)

    attempts = store.list_attempts(survivor.id)
    assert [a["attempt_number"] for a in attempts] == [1, 2]
    assert attempts[0]["worker_id"] == "zombie"
    assert attempts[1]["status_code"] == 201


def test_renew_only_works_for_the_owner(tmp_path):
    store, clock = make_store(tmp_path)
    store.create_endpoint("http://127.0.0.1:9/a")
    store.enqueue("order.created", {})

    claim = store.claim("w1", limit=1, lease_ms=500)[0]
    clock.advance_ms(400)
    assert store.renew(claim, lease_ms=1_000) is True
    assert store.get_delivery(claim.id).lease_expires_at_ms == store.now_ms() + 1_000

    clock.advance_ms(1_100)  # let it lapse
    stolen = store.claim("w2", limit=1, lease_ms=1_000)[0]
    assert stolen.id == claim.id
    assert store.renew(claim, lease_ms=1_000) is False


def test_retry_delay_is_honoured_before_claiming_again(store):
    store.create_endpoint("http://127.0.0.1:9/a")
    store.enqueue("order.created", {})
    claim = store.claim("w1", limit=1, lease_ms=1_000)[0]

    assert store.nack(claim, retry=True, retry_delay_ms=5_000, status_code=500) == "pending"
    assert store.claim("w1", limit=1, lease_ms=1_000) == []


def test_retry_budget_is_exhausted_into_the_dlq(store):
    """`max_attempts` is the total number of attempts, not the retries."""
    store.create_endpoint("http://127.0.0.1:9/a")
    store.enqueue("order.created", {})

    first = store.claim("w1", limit=1, lease_ms=1_000)[0]
    assert first.attempt_number == 1
    assert store.nack(first, retry=True, retry_delay_ms=0, max_attempts=2) == "pending"

    second = store.claim("w1", limit=1, lease_ms=1_000)[0]
    assert second.attempt_number == 2
    assert store.nack(second, retry=True, retry_delay_ms=0, max_attempts=2) == "dead"
    assert store.get_delivery(second.id).status == "dead"
    assert store.get_delivery(second.id).attempt_count == 2
    assert len(store.dead_letters()) == 1
    assert store.claim("w1", limit=1, lease_ms=1_000) == []


def test_replay_returns_a_dead_delivery_with_a_fresh_budget(store):
    store.create_endpoint("http://127.0.0.1:9/a")
    store.enqueue("order.created", {})
    claim = store.claim("w1", limit=1, lease_ms=1_000)[0]
    store.nack(claim, retry=False, status_code=404, error="HTTP 404", max_attempts=3)

    assert store.get_delivery(claim.id).status == "dead"
    assert store.replay(claim.id) is True
    replayed = store.get_delivery(claim.id)
    assert replayed.status == "pending"
    assert replayed.attempt_count == 0

    again = store.claim("w1", limit=1, lease_ms=1_000)[0]
    assert again.attempt_number == 1, "the budget restarts"
    assert again.generation == 1, "but the attempt is distinguishable in the audit log"
    # History is retained across the replay, and the two attempt-1 rows are
    # distinguished by generation rather than overwriting each other.
    history = store.list_attempts(claim.id)
    assert len(history) == 1
    store.nack(again, retry=False, status_code=500, max_attempts=3)
    assert [(a["generation"], a["attempt_number"]) for a in store.list_attempts(claim.id)] == [
        (0, 1),
        (1, 1),
    ]


def test_replaying_into_a_paused_subscriber_does_not_deliver(store):
    """A dead row keeps a stale pause flag; replay must re-read it."""
    endpoint = store.create_endpoint("http://127.0.0.1:9/a")
    store.enqueue("order.created", {})
    claim = store.claim("w1", limit=1, lease_ms=1_000)[0]
    store.nack(claim, retry=False, status_code=404, error="HTTP 404", max_attempts=3)

    store.set_endpoint_active(endpoint.id, False)  # dead rows are not rewritten
    assert store.replay(claim.id) is True
    assert store.claim("w1", limit=10, lease_ms=1_000) == []

    store.set_endpoint_active(endpoint.id, True)
    assert len(store.claim("w1", limit=10, lease_ms=1_000)) == 1


def test_replay_dead_also_respects_a_pause(store):
    endpoint = store.create_endpoint("http://127.0.0.1:9/a")
    store.enqueue("order.created", {})
    claim = store.claim("w1", limit=1, lease_ms=1_000)[0]
    store.nack(claim, retry=False, status_code=410, max_attempts=3)

    store.set_endpoint_active(endpoint.id, False)
    assert store.replay_dead() == 1
    assert store.summary().paused == 1
    assert store.claim("w1", limit=10, lease_ms=1_000) == []


def test_paused_endpoint_deliveries_are_not_claimed(store):
    endpoint = store.create_endpoint("http://127.0.0.1:9/a")
    store.enqueue("order.created", {})
    store.set_endpoint_active(endpoint.id, False)

    assert store.claim("w1", limit=10, lease_ms=1_000) == []
    store.set_endpoint_active(endpoint.id, True)
    assert len(store.claim("w1", limit=10, lease_ms=1_000)) == 1


def test_paused_rows_do_not_stall_the_claim_batch(tmp_path):
    """A paused subscriber's due rows must not occupy every claim slot."""
    store, _ = make_store(tmp_path)
    paused = store.create_endpoint("http://127.0.0.1:9/paused")
    healthy = store.create_endpoint("http://127.0.0.1:9/healthy")
    for _ in range(20):
        store.enqueue("order.created", {}, endpoint_ids=[paused.id])
    store.set_endpoint_active(paused.id, False)
    store.enqueue("order.created", {}, endpoint_ids=[healthy.id])

    claims = store.claim("w1", limit=8, lease_ms=1_000)
    assert len(claims) == 1
    assert claims[0].endpoint_id == healthy.id


def test_claim_queries_use_their_index_without_sorting(store):
    """The two-branch statement split exists so the planner never sorts.

    This is a guard on the design, not a micro-benchmark: if the WHERE prefix or
    the index columns drift apart, SQLite falls back to a temp B-tree over every
    candidate row and the claim path silently degrades.
    """
    store.create_endpoint("http://127.0.0.1:9/a")
    for _ in range(60):
        store.enqueue("order.created", {})
    for _ in range(120):
        store.enqueue("order.created", {})
    for claim in store.claim("w1", limit=120, lease_ms=60_000):
        store.ack(claim, status_code=200, duration_ms=1)

    params = {"worker": "w1", "lease_until": 1, "now": store.now_ms(), "limit": 8}
    for sql, index in (
        (CLAIM_PENDING_SQL, "ix_deliveries_pending"),
        (CLAIM_EXPIRED_SQL, "ix_deliveries_expired"),
    ):
        rows = store.conn().execute("EXPLAIN QUERY PLAN " + sql, params).fetchall()
        plan = " | ".join(row["detail"] for row in rows)
        assert "TEMP B-TREE" not in plan.upper(), plan
        assert index in plan, f"{index} not used: {plan}"


def test_oldest_pending_age_is_enqueue_age_not_due_time(tmp_path):
    """A delivery waiting out a backoff is not zero milliseconds old."""
    store, clock = make_store(tmp_path)
    store.create_endpoint("http://127.0.0.1:9/a")
    store.enqueue("order.created", {})
    claim = store.claim("w1", limit=1, lease_ms=1_000)[0]
    store.nack(claim, retry=True, retry_delay_ms=30_000, status_code=500)

    clock.advance_ms(5_000)
    summary = store.summary()
    assert summary.pending == 1
    assert summary.oldest_pending_age_ms == 5_000


def test_summary_and_counters(store):
    store.create_endpoint("http://127.0.0.1:9/a")
    store.enqueue("order.created", {})
    store.enqueue("order.created", {})
    first = store.claim("w1", limit=1, lease_ms=1_000)[0]
    store.ack(first, status_code=200, duration_ms=30)

    summary = store.summary()
    assert (summary.pending, summary.inflight, summary.delivered, summary.dead) == (1, 0, 1, 0)
    assert summary.backlog == 1
    assert summary.delivery_latency_count == 1
    assert summary.delivery_latency_sum_ms == 30
    assert store.attempts_total() == 1
