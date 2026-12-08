"""Worker behaviour: retries, DLQ, permanent failures, fencing, heartbeat."""

from __future__ import annotations

import dataclasses
import random
import time

from relay.config import Settings
from relay.delivery import SendOutcome
from relay.worker import Worker
from tests.helpers import RecordingSender, make_store


def _settings(base: Settings, **changes) -> Settings:
    defaults = dict(concurrency=1, batch_size=4, max_attempts=5, backoff_base_ms=10, backoff_cap_ms=10)
    defaults.update(changes)
    return dataclasses.replace(base, **defaults)


def test_retries_until_success_and_records_every_attempt(tmp_path, settings):
    store, clock = make_store(tmp_path)
    endpoint = store.create_endpoint("http://127.0.0.1:9/a")
    result = store.enqueue("order.created", {"n": 1}, endpoint_ids=[endpoint.id])

    sender = RecordingSender(script=[500, 503, 200])
    worker = Worker(
        store, _settings(settings), sender=sender, worker_id="w1",
        clock=clock, rng=random.Random(0),
    )
    for _ in range(3):
        worker.run_once()
        clock.advance_ms(50)

    delivery = store.get_delivery(result.delivery_ids[0])
    assert delivery.status == "delivered"
    assert delivery.attempt_count == 3
    assert len(sender.calls) == 3
    attempts = store.list_attempts(delivery.id)
    assert [a["attempt_number"] for a in attempts] == [1, 2, 3]
    assert [a["status_code"] for a in attempts] == [500, 503, 200]
    assert [call.headers["X-Relay-Attempt"] for call in sender.calls] == ["1", "2", "3"]
    worker.close()


def test_repeated_failure_ends_in_the_dlq(tmp_path, settings):
    store, clock = make_store(tmp_path)
    endpoint = store.create_endpoint("http://127.0.0.1:9/a")
    result = store.enqueue("order.created", {}, endpoint_ids=[endpoint.id])

    sender = RecordingSender(script=[500, 500, 500, 500])
    worker = Worker(
        store, _settings(settings, max_attempts=3), sender=sender, worker_id="w1",
        clock=clock, rng=random.Random(0),
    )
    for _ in range(4):
        worker.run_once()
        clock.advance_ms(50)

    delivery = store.get_delivery(result.delivery_ids[0])
    assert delivery.status == "dead"
    assert delivery.attempt_count == 3
    assert len(sender.calls) == 3  # the extra script entry is never used
    assert len(store.dead_letters()) == 1
    assert delivery.last_error.startswith("HTTP 500")

    # Replay puts it back on the queue with a fresh budget and it can succeed.
    assert store.replay(delivery.id) is True
    sender.script = [200]
    worker.run_once()
    assert store.get_delivery(delivery.id).status == "delivered"
    worker.close()


def test_permanent_failure_goes_straight_to_the_dlq(tmp_path, settings):
    store, clock = make_store(tmp_path)
    endpoint = store.create_endpoint("http://127.0.0.1:9/a")
    result = store.enqueue("order.created", {}, endpoint_ids=[endpoint.id])

    sender = RecordingSender(script=[404, 200])
    worker = Worker(
        store, _settings(settings, max_attempts=5), sender=sender, worker_id="w1",
        clock=clock, rng=random.Random(0),
    )
    worker.run_once()

    delivery = store.get_delivery(result.delivery_ids[0])
    assert delivery.status == "dead"
    assert delivery.attempt_count == 1
    assert len(sender.calls) == 1
    assert delivery.last_status_code == 404
    worker.close()


def test_retry_after_header_sets_the_next_attempt(tmp_path, settings):
    store, clock = make_store(tmp_path)
    endpoint = store.create_endpoint("http://127.0.0.1:9/a")
    result = store.enqueue("order.created", {}, endpoint_ids=[endpoint.id])

    throttle = SendOutcome("retry", 429, "HTTP 429", 5_000, 1)
    sender = RecordingSender(script=[throttle])
    worker = Worker(
        store,
        _settings(settings, backoff_base_ms=10, backoff_cap_ms=60_000),
        sender=sender,
        worker_id="w1",
        clock=clock,
        rng=random.Random(0),
    )
    before = store.now_ms()
    worker.run_once()

    delivery = store.get_delivery(result.delivery_ids[0])
    assert delivery.status == "pending"
    assert delivery.next_attempt_at_ms >= before + 5_000
    worker.close()


def test_zombie_worker_result_is_discarded(tmp_path, settings):
    store, clock = make_store(tmp_path)
    endpoint = store.create_endpoint("http://127.0.0.1:9/a")
    store.enqueue("order.created", {}, endpoint_ids=[endpoint.id])

    zombie_claim = store.claim("zombie", limit=1, lease_ms=500)[0]
    clock.advance_ms(600)
    survivor_claim = store.claim("survivor", limit=1, lease_ms=60_000)[0]

    sender = RecordingSender(script=[200])
    zombie = Worker(
        store, _settings(settings), sender=sender, worker_id="zombie",
        clock=clock, rng=random.Random(0),
    )
    result = zombie.deliver(zombie_claim)

    assert result.outcome == "lost"
    assert store.get_delivery(survivor_claim.id).status == "inflight"
    # The attempt was recorded for audit, but the outcome was not applied.
    assert len(store.list_attempts(zombie_claim.id)) == 1
    zombie.close()


def test_heartbeat_keeps_a_slow_delivery_from_being_stolen(tmp_path, settings):
    """A receiver slower than the lease must not lose the delivery."""
    store, _ = make_store(tmp_path)
    endpoint = store.create_endpoint("http://127.0.0.1:9/slow")
    result = store.enqueue("order.created", {}, endpoint_ids=[endpoint.id])

    stolen: list[int] = []

    def slow_sender(url, body, headers, timeout_s):
        time.sleep(1.0)  # longer than the 600ms lease
        stolen.append(len(store.claim("scavenger", limit=10, lease_ms=1_000)))
        return SendOutcome("ok", 200, None, None, 1_000)

    worker = Worker(
        store,
        _settings(settings, lease_ms=600),
        sender=slow_sender,
        worker_id="w1",
    )
    worker.run_once()
    worker.close()

    assert stolen == [0], "scavenger must find nothing while the owner is alive"
    assert store.get_delivery(result.delivery_ids[0]).status == "delivered"


def test_batch_of_mixed_outcomes(tmp_path, settings):
    store, clock = make_store(tmp_path)
    endpoint = store.create_endpoint("http://127.0.0.1:9/a")
    ids = [store.enqueue("order.created", {"i": i}, endpoint_ids=[endpoint.id]).delivery_ids[0] for i in range(3)]

    sender = RecordingSender(script=[200, 500, 404, 200])
    worker = Worker(
        store, _settings(settings, concurrency=3), sender=sender, worker_id="w1",
        clock=clock, rng=random.Random(3),
    )
    assert worker.run_once() == 3
    states = {delivery_id: store.get_delivery(delivery_id).status for delivery_id in ids}
    assert states[ids[0]] == "delivered"
    assert states[ids[1]] == "pending"   # 500 is retryable
    assert states[ids[2]] == "dead"      # 404 is permanent
    worker.close()
