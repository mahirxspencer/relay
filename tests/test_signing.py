from __future__ import annotations

import hmac
import time

from relay import signing


def test_signature_is_hmac_sha256_over_timestamp_and_body():
    body = b'{"a":1}'
    value = signing.sign("whsec", 1_700_000_000, body)

    expected = hmac.new(
        b"whsec", b"1700000000." + body, "sha256"
    ).hexdigest()
    assert value == f"v1={expected}"


def test_verify_accepts_a_fresh_valid_signature():
    body = b'{"a":1}'
    now = time.time()
    headers = signing.build_headers(
        secret="whsec", body=body, delivery_id="dlv_1", event_id="evt_1", attempt=1, timestamp=int(now)
    )
    assert signing.verify(
        "whsec", body, headers["X-Relay-Signature"], headers["X-Relay-Timestamp"], now=now
    )


def test_verify_rejects_a_tampered_body():
    body = b'{"amount":10}'
    now = time.time()
    headers = signing.build_headers(
        secret="whsec", body=body, delivery_id="dlv_1", event_id="evt_1", attempt=1, timestamp=int(now)
    )
    tampered = b'{"amount":999}'
    assert not signing.verify(
        "whsec", tampered, headers["X-Relay-Signature"], headers["X-Relay-Timestamp"], now=now
    )


def test_verify_rejects_the_wrong_secret():
    body = b"{}"
    now = time.time()
    headers = signing.build_headers(
        secret="whsec", body=body, delivery_id="dlv_1", event_id="evt_1", attempt=1, timestamp=int(now)
    )
    assert not signing.verify(
        "other", body, headers["X-Relay-Signature"], headers["X-Relay-Timestamp"], now=now
    )


def test_verify_rejects_a_stale_timestamp():
    """A captured request cannot be replayed later with a fresh timestamp."""
    body = b"{}"
    signed_at = int(time.time()) - 3_600
    headers = signing.build_headers(
        secret="whsec", body=body, delivery_id="dlv_1", event_id="evt_1", attempt=1, timestamp=signed_at
    )
    assert not signing.verify(
        "whsec", body, headers["X-Relay-Signature"], headers["X-Relay-Timestamp"],
        tolerance_s=300, now=time.time(),
    )
    # The same request is fine as long as the clock is inside the window.
    assert signing.verify(
        "whsec", body, headers["X-Relay-Signature"], headers["X-Relay-Timestamp"],
        tolerance_s=7_200, now=time.time(),
    )


def test_verify_rejects_missing_or_malformed_headers():
    assert not signing.verify("s", b"{}", None, "1700000000")
    assert not signing.verify("s", b"{}", "v1=abc", None)
    assert not signing.verify("s", b"{}", "v1=abc", "not-a-number")


def test_build_headers_carries_traceable_ids():
    headers = signing.build_headers(
        secret="s", body=b"{}", delivery_id="dlv_9", event_id="evt_9", attempt=3, timestamp=1
    )
    assert headers["X-Relay-Delivery-Id"] == "dlv_9"
    assert headers["X-Relay-Event-Id"] == "evt_9"
    assert headers["X-Relay-Attempt"] == "3"
    assert headers["Content-Type"] == "application/json"
