"""HMAC-SHA256 request signing, and the verifier receivers should copy.

Scheme (`v1`):

    signed_payload = f"{timestamp}.".encode() + body_bytes
    signature      = hex(hmac_sha256(secret, signed_payload))
    X-Relay-Signature: v1=<signature>

The timestamp is inside the signed material, so a captured request cannot be
replayed with a fresh timestamp. `body_bytes` are the exact bytes written to
the socket: receivers must verify before any JSON re-serialization, or the
signature will not match.
"""

from __future__ import annotations

import hashlib
import hmac
import time

SIGNATURE_HEADER = "X-Relay-Signature"
TIMESTAMP_HEADER = "X-Relay-Timestamp"
DELIVERY_HEADER = "X-Relay-Delivery-Id"
EVENT_HEADER = "X-Relay-Event-Id"
ATTEMPT_HEADER = "X-Relay-Attempt"


def sign(secret: str, timestamp: int, body: bytes) -> str:
    """Return the full header value, e.g. ``v1=9f86d0...``."""
    message = f"{timestamp}.".encode("utf-8") + body
    digest = hmac.new(secret.encode("utf-8"), message, hashlib.sha256).hexdigest()
    return f"v1={digest}"


def build_headers(
    *,
    secret: str,
    body: bytes,
    delivery_id: str,
    event_id: str,
    attempt: int,
    timestamp: int | None = None,
) -> dict[str, str]:
    ts = int(time.time()) if timestamp is None else int(timestamp)
    return {
        "Content-Type": "application/json",
        "User-Agent": "relay/0.1",
        DELIVERY_HEADER: delivery_id,
        EVENT_HEADER: event_id,
        ATTEMPT_HEADER: str(attempt),
        TIMESTAMP_HEADER: str(ts),
        SIGNATURE_HEADER: sign(secret, ts, body),
    }


def verify(
    secret: str,
    body: bytes,
    signature: str | None,
    timestamp: str | int | None,
    *,
    tolerance_s: int = 300,
    now: float | None = None,
) -> bool:
    """Constant-time verification with a clock-skew window.

    This is the reference receiver implementation: it is what the tests use to
    prove that a tampered body or a stale timestamp is rejected.
    """
    if not signature or timestamp in (None, ""):
        return False
    try:
        ts = int(timestamp)
    except (TypeError, ValueError):
        return False
    current = time.time() if now is None else now
    if abs(current - ts) > tolerance_s:
        return False
    expected = sign(secret, ts, body)
    return hmac.compare_digest(expected, signature)
