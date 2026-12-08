"""End to end over real HTTP: real socket, real HMAC, real retry.

This is the test that would catch a signature computed over the wrong bytes:
the receiver verifies with nothing but the raw request body.
"""

from __future__ import annotations

import dataclasses
import random

from relay import signing
from relay.delivery import send
from relay.worker import Worker
from tests.helpers import Receiver, make_store


def test_delivery_is_signed_retried_and_accepted(tmp_path, settings):
    store, clock = make_store(tmp_path)
    with Receiver(script=[500, 200]) as receiver:
        endpoint = store.create_endpoint(receiver.url)
        result = store.enqueue("order.created", {"order": {"id": 99, "total": 42}})

        worker = Worker(
            store,
            dataclasses.replace(settings, backoff_base_ms=5, backoff_cap_ms=5, concurrency=1),
            sender=send,
            worker_id="w1",
            clock=clock,
            rng=random.Random(0),
        )
        worker.run_once()
        claim_delivery_id = result.delivery_ids[0]
        assert store.get_delivery(claim_delivery_id).status == "pending"

        clock.advance_ms(50)
        worker.run_once()
        worker.close()

        assert store.get_delivery(claim_delivery_id).status == "delivered"
        assert len(receiver.records) == 2

        first, second = receiver.records
        stored = store.get_event(result.event_id).payload
        for record in receiver.records:
            # The signature covers the bytes that arrived, not a re-serialization.
            assert record["body"].decode("utf-8") == stored
            assert signing.verify(
                store.endpoint_secret(endpoint.id),
                record["body"],
                record["headers"].get("x-relay-signature"),
                record["headers"].get("x-relay-timestamp"),
                now=clock(),
            ), "receiver rejected the signature"

        assert first["headers"]["x-relay-attempt"] == "1"
        assert second["headers"]["x-relay-attempt"] == "2"
        assert second["headers"]["x-relay-delivery-id"] == claim_delivery_id
        assert second["headers"]["x-relay-event-id"] == result.event_id


def test_tampered_body_fails_verification(tmp_path, settings):
    """The same verifier the README documents rejects a modified body."""
    store, clock = make_store(tmp_path)
    with Receiver() as receiver:
        endpoint = store.create_endpoint(receiver.url)
        store.enqueue("order.created", {"amount": 10})
        worker = Worker(store, settings, sender=send, worker_id="w1", clock=clock)
        worker.run_once()
        worker.close()

        record = receiver.records[0]
        assert signing.verify(
            store.endpoint_secret(endpoint.id),
            record["body"],
            record["headers"]["x-relay-signature"],
            record["headers"]["x-relay-timestamp"],
            now=clock(),
        )
        forged = record["body"].replace(b"10", b"999")
        assert not signing.verify(
            store.endpoint_secret(endpoint.id),
            forged,
            record["headers"]["x-relay-signature"],
            record["headers"]["x-relay-timestamp"],
            now=clock(),
        )


def test_redirect_is_refused_and_never_followed(tmp_path, settings):
    """Following a 302 would send a signed payload to an unregistered host."""
    store, clock = make_store(tmp_path)
    with Receiver() as target:
        with Receiver(script=[{"status": 302, "headers": {"Location": target.url}}]) as front:
            endpoint = store.create_endpoint(front.url)
            result = store.enqueue("order.created", {"n": 1}, endpoint_ids=[endpoint.id])

            worker = Worker(store, settings, sender=send, worker_id="w1", clock=clock)
            worker.run_once()
            worker.close()

            assert target.records == [], "the redirect target must never be contacted"
            delivery = store.get_delivery(result.delivery_ids[0])
            assert delivery.status == "dead"
            assert delivery.last_status_code == 302
            assert len(front.records) == 1


def test_receiver_that_is_down_stays_pending(tmp_path, settings):
    """Connection refused is a retryable failure, not a crash."""
    store, clock = make_store(tmp_path)
    endpoint = store.create_endpoint("http://127.0.0.1:1/unreachable")
    result = store.enqueue("order.created", {})
    worker = Worker(
        store,
        dataclasses.replace(settings, backoff_base_ms=5, backoff_cap_ms=5),
        sender=send,
        worker_id="w1",
        clock=clock,
    )
    worker.run_once()
    worker.close()

    delivery = store.get_delivery(result.delivery_ids[0])
    assert delivery.status == "pending"
    assert delivery.attempt_count == 1
    assert "URLError" in (delivery.last_error or "") or "Connection" in (delivery.last_error or "")
    assert delivery.endpoint_id == endpoint.id
