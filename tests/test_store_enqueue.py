from __future__ import annotations

import pytest

from relay.store import IdempotencyConflict, NoSubscribers, NotFound, QueueFull
from tests.helpers import make_store


def test_fan_out_creates_one_delivery_per_subscriber(store):
    orders = store.create_endpoint("http://127.0.0.1:9/a", event_types="order.created")
    everything = store.create_endpoint("http://127.0.0.1:9/b", event_types="*")
    ignored = store.create_endpoint("http://127.0.0.1:9/c", event_types="user.deleted")

    result = store.enqueue("order.created", {"id": 7})

    assert result.created is True
    assert result.targets == 2
    assert len(result.delivery_ids) == 2
    endpoint_ids = {d.endpoint_id for d in store.list_deliveries(result.event_id)}
    assert endpoint_ids == {orders.id, everything.id}
    assert ignored.id not in endpoint_ids


def test_explicit_targets_override_subscriptions(store):
    matching = store.create_endpoint("http://127.0.0.1:9/a", event_types="order.created")
    other = store.create_endpoint("http://127.0.0.1:9/b", event_types="user.deleted")

    result = store.enqueue("order.created", {}, endpoint_ids=[other.id])

    assert result.targets == 1
    assert store.list_deliveries(result.event_id)[0].endpoint_id == other.id
    assert matching.id != other.id


def test_unknown_endpoint_is_rejected_without_partial_writes(store):
    store.create_endpoint("http://127.0.0.1:9/a")
    before = store.summary()

    with pytest.raises(NotFound):
        store.enqueue("order.created", {}, endpoint_ids=["ep_missing"])

    after = store.summary()
    assert (before.pending, before.delivered, before.dead) == (
        after.pending,
        after.delivered,
        after.dead,
    )


def test_no_active_subscriber_is_a_state_conflict(store):
    """Paused or absent subscribers are not a missing route; the API maps this to 409."""
    store.create_endpoint("http://127.0.0.1:9/a", event_types="user.deleted")
    with pytest.raises(NoSubscribers):
        store.enqueue("order.created", {})


def test_same_idempotency_key_creates_one_event(store):
    store.create_endpoint("http://127.0.0.1:9/a")

    first = store.enqueue("order.created", {"id": 1}, idempotency_key="k-1")
    second = store.enqueue("order.created", {"id": 1}, idempotency_key="k-1")

    assert first.created is True
    assert second.created is False
    assert second.event_id == first.event_id
    assert second.delivery_ids == first.delivery_ids
    assert store.summary().pending == 1


def test_concurrent_duplicate_enqueue_produces_one_event(tmp_path):
    """Eight threads, one key: the write transaction serializes them into one event.

    The unique index is the backstop, not what wins this race -- dropping it and
    re-running the test still yields one event, because the check and the insert
    share one BEGIN IMMEDIATE.
    """
    import threading

    store, _ = make_store(tmp_path, max_pending=1_000)
    store.create_endpoint("http://127.0.0.1:9/a")
    results, errors = [], []
    barrier = threading.Barrier(8)

    def worker():
        try:
            barrier.wait(timeout=10)
            results.append(store.enqueue("order.created", {"n": 1}, idempotency_key="same"))
        except Exception as exc:  # pragma: no cover - failure detail
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    store.close()

    assert not errors
    assert {result.event_id for result in results} == {results[0].event_id}
    assert sum(1 for result in results if result.created) == 1


def test_different_keys_create_different_events(store):
    store.create_endpoint("http://127.0.0.1:9/a")
    first = store.enqueue("order.created", {}, idempotency_key="a")
    second = store.enqueue("order.created", {}, idempotency_key="b")
    assert first.event_id != second.event_id
    assert store.summary().pending == 2


def test_bounded_queue_returns_backpressure(tmp_path):
    store, _ = make_store(tmp_path, max_pending=2)
    store.create_endpoint("http://127.0.0.1:9/a")

    store.enqueue("order.created", {})
    store.enqueue("order.created", {})
    with pytest.raises(QueueFull):
        store.enqueue("order.created", {})
    assert store.summary().pending == 2


def test_bounded_queue_counts_fan_out_and_rolls_back(tmp_path):
    store, _ = make_store(tmp_path, max_pending=1)
    store.create_endpoint("http://127.0.0.1:9/a")
    store.create_endpoint("http://127.0.0.1:9/b")

    # One event, two targets, limit of one: nothing is written.
    with pytest.raises(QueueFull):
        store.enqueue("order.created", {})
    assert store.summary().pending == 0


def test_canonical_payload_is_stored_sorted(store):
    store.create_endpoint("http://127.0.0.1:9/a")
    result = store.enqueue("order.created", {"b": 2, "a": [1, {"z": 0, "y": 1}]})
    event = store.get_event(result.event_id)
    assert event.payload == '{"a":[1,{"y":1,"z":0}],"b":2}'


def test_reusing_a_key_with_a_different_payload_conflicts(store):
    """A retry with a changed body must not be silently swallowed."""
    store.create_endpoint("http://127.0.0.1:9/a")
    first = store.enqueue("order.created", {"amount": 1}, idempotency_key="k-1")

    with pytest.raises(IdempotencyConflict):
        store.enqueue("order.created", {"amount": 2}, idempotency_key="k-1")
    with pytest.raises(IdempotencyConflict):
        store.enqueue("order.refunded", {"amount": 1}, idempotency_key="k-1")

    # The original event is untouched.
    event = store.get_event(first.event_id)
    assert event.payload == '{"amount":1}'
    assert event.event_type == "order.created"
    assert store.summary().pending == 1


def test_reusing_a_key_with_the_same_body_is_still_idempotent(store):
    store.create_endpoint("http://127.0.0.1:9/a")
    first = store.enqueue("order.created", {"a": 1, "b": 2}, idempotency_key="k-2")
    # Key order differs, canonical form does not.
    second = store.enqueue("order.created", {"b": 2, "a": 1}, idempotency_key="k-2")
    assert second.created is False
    assert second.event_id == first.event_id


def test_paused_deliveries_do_not_consume_the_queue_budget(tmp_path):
    """Work parked behind a paused subscriber must not block healthy ones."""
    store, _ = make_store(tmp_path, max_pending=3)
    paused = store.create_endpoint("http://127.0.0.1:9/paused")
    healthy = store.create_endpoint("http://127.0.0.1:9/healthy")
    for _ in range(3):
        store.enqueue("order.created", {}, endpoint_ids=[paused.id])

    assert store.set_endpoint_active(paused.id, False) is True
    store.enqueue("order.created", {}, endpoint_ids=[healthy.id])

    summary = store.summary()
    assert summary.pending == 4
    assert summary.paused == 3
    assert summary.backlog == 1
