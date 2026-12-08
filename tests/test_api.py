from __future__ import annotations

import dataclasses

import pytest
from fastapi.testclient import TestClient

from relay.api import create_app
from relay.store import Store


def make_client(store: Store, settings, **changes):
    return TestClient(create_app(store, dataclasses.replace(settings, **changes)))


@pytest.fixture
def local_client(store, settings):
    with make_client(store, settings) as test_client:
        yield test_client


def register(test_client, url="http://127.0.0.1:9/hooks", event_types="*"):
    response = test_client.post(
        "/v1/endpoints", json={"url": url, "description": "test", "event_types": event_types}
    )
    assert response.status_code == 201, response.text
    return response.json()


def test_health(local_client):
    assert local_client.get("/healthz").json()["status"] == "ok"


def test_endpoint_secret_is_returned_once_and_never_listed(local_client):
    created = register(local_client)
    assert created["secret"]
    assert created["active"] is True

    listed = local_client.get("/v1/endpoints").json()["endpoints"]
    assert len(listed) == 1
    assert "secret" not in listed[0]


def test_endpoint_url_must_be_http(local_client):
    response = local_client.post("/v1/endpoints", json={"url": "ftp://example.com/hook"})
    assert response.status_code == 422
    response = local_client.post("/v1/endpoints", json={"url": "not-a-url"})
    assert response.status_code == 422


def test_enqueue_fans_out_and_is_idempotent(local_client):
    first = register(local_client, "http://127.0.0.1:9/a")
    second = register(local_client, "http://127.0.0.1:9/b")

    payload = {"event_type": "order.created", "payload": {"order": 42}, "idempotency_key": "key-1"}
    response = local_client.post("/v1/events", json=payload)
    assert response.status_code == 202, response.text
    body = response.json()
    assert body["created"] is True
    assert body["targets"] == 2
    assert len(body["delivery_ids"]) == 2

    repeat = local_client.post("/v1/events", json=payload).json()
    assert repeat["created"] is False
    assert repeat["event_id"] == body["event_id"]
    assert repeat["delivery_ids"] == body["delivery_ids"]

    event = local_client.get(f"/v1/events/{body['event_id']}").json()
    assert {d["endpoint_id"] for d in event["deliveries"]} == {first["id"], second["id"]}


def test_unknown_endpoint_returns_404(local_client):
    register(local_client)
    response = local_client.post(
        "/v1/events",
        json={"event_type": "order.created", "payload": {}, "endpoint_ids": ["ep_nope"]},
    )
    assert response.status_code == 404


def test_paused_subscriber_is_409_not_404(local_client):
    """The route exists; pausing is a state conflict, not a missing resource."""
    created = register(local_client, "http://127.0.0.1:9/a", event_types="order.created")
    assert local_client.patch(
        f"/v1/endpoints/{created['id']}", json={"active": False}
    ).status_code == 200

    blocked = local_client.post(
        "/v1/events", json={"event_type": "order.created", "payload": {}}
    )
    assert blocked.status_code == 409, blocked.text
    assert "no active subscriber" in blocked.json()["detail"]
    # The documented guarantee is "409, nothing written": assert the queue agrees.
    after = local_client.get("/v1/stats").json()
    assert (after["pending"], after["delivered"], after["dead"]) == (0, 0, 0)

    local_client.patch(f"/v1/endpoints/{created['id']}", json={"active": True})
    accepted = local_client.post(
        "/v1/events", json={"event_type": "order.created", "payload": {}}
    )
    assert accepted.status_code == 202, accepted.text


def test_reusing_an_idempotency_key_with_a_new_body_returns_409(local_client):
    register(local_client)
    first = local_client.post(
        "/v1/events",
        json={"event_type": "order.created", "payload": {"amount": 1}, "idempotency_key": "k"},
    )
    assert first.status_code == 202

    conflict = local_client.post(
        "/v1/events",
        json={"event_type": "order.created", "payload": {"amount": 2}, "idempotency_key": "k"},
    )
    assert conflict.status_code == 409
    assert "already used" in conflict.json()["detail"]

    same = local_client.post(
        "/v1/events",
        json={"event_type": "order.created", "payload": {"amount": 1}, "idempotency_key": "k"},
    )
    assert same.status_code == 202
    assert same.json()["created"] is False


def test_missing_event_returns_404(local_client):
    assert local_client.get("/v1/events/evt_nope").status_code == 404
    assert local_client.get("/v1/deliveries/dlv_nope").status_code == 404


def test_payload_limit_returns_413(store, settings):
    with make_client(store, settings, max_payload_bytes=16) as test_client:
        register(test_client)
        response = test_client.post(
            "/v1/events",
            json={"event_type": "order.created", "payload": {"blob": "x" * 100}},
        )
        assert response.status_code == 413


def test_backpressure_returns_429_with_retry_after(tmp_path, settings):
    store = Store(str(tmp_path / "small.db"), max_pending=1)
    store.migrate()
    try:
        with make_client(store, settings) as test_client:
            register(test_client)
            assert test_client.post(
                "/v1/events", json={"event_type": "order.created", "payload": {}}
            ).status_code == 202
            blocked = test_client.post(
                "/v1/events", json={"event_type": "order.created", "payload": {}}
            )
            assert blocked.status_code == 429
            assert blocked.headers["Retry-After"] == "1"
    finally:
        store.close()


def test_bearer_token_is_enforced(tmp_path, settings):
    store = Store(str(tmp_path / "auth.db"))
    store.migrate()
    try:
        with make_client(store, settings, api_token="s3cret") as test_client:
            assert test_client.get("/v1/endpoints").status_code == 401
            assert test_client.get(
                "/v1/endpoints", headers={"Authorization": "Bearer wrong"}
            ).status_code == 401
            assert test_client.get(
                "/v1/endpoints", headers={"Authorization": "Bearer s3cret"}
            ).status_code == 200
            # Health and metrics stay reachable for probes and scrapers.
            assert test_client.get("/healthz").status_code == 200
            assert test_client.get("/metrics").status_code == 200
    finally:
        store.close()


def test_replay_conflicts_while_pending(local_client):
    register(local_client)
    event = local_client.post(
        "/v1/events", json={"event_type": "order.created", "payload": {}}
    ).json()
    delivery_id = event["delivery_ids"][0]

    assert local_client.post(f"/v1/deliveries/{delivery_id}/replay").status_code == 409


def test_delivery_inspection_includes_attempts(local_client, store):
    endpoint = local_client.post(
        "/v1/endpoints", json={"url": "http://127.0.0.1:9/a"}
    ).json()
    event = local_client.post(
        "/v1/events",
        json={"event_type": "order.created", "payload": {"a": 1}, "endpoint_ids": [endpoint["id"]]},
    ).json()
    delivery_id = event["delivery_ids"][0]

    claim = store.claim("w1", limit=1, lease_ms=5_000)[0]
    store.ack(claim, status_code=204, duration_ms=12)

    body = local_client.get(f"/v1/deliveries/{delivery_id}").json()
    assert body["delivery"]["status"] == "delivered"
    assert body["attempts"][0]["status_code"] == 204


def test_metrics_exposition(local_client):
    register(local_client)
    local_client.post("/v1/events", json={"event_type": "order.created", "payload": {}})
    response = local_client.get("/metrics")
    assert response.status_code == 200
    assert "text/plain" in response.headers["content-type"]
    text = response.text
    assert 'relay_deliveries{status="pending"} 1' in text
    assert "relay_attempts_total" in text
    assert "relay_deliveries_paused 0" in text
    assert "# TYPE relay_backlog gauge" in text


def test_stats_endpoint(local_client):
    register(local_client)
    local_client.post("/v1/events", json={"event_type": "order.created", "payload": {}})
    stats = local_client.get("/v1/stats").json()
    assert stats["pending"] == 1
    assert stats["backlog"] == 1
    assert stats["attempts_total"] == 0
