"""One HTTP delivery attempt, and the retry decision that follows it.

The decision is deliberately conservative: only codes that mean "try later"
are retried. A 404 or 410 means the subscriber's endpoint is gone, and
retrying it five times just wastes five attempts and five log lines.
"""

from __future__ import annotations

import socket
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from typing import Callable

OK = "ok"
RETRY = "retry"
DEAD = "dead"

# 408 timeout, 425 too early, 429 too many requests.
RETRYABLE_STATUS = frozenset({408, 425, 429})
MAX_ERROR_BODY = 512


@dataclass(frozen=True, slots=True)
class SendOutcome:
    kind: str
    status_code: int | None
    error: str | None
    retry_after_ms: int | None
    duration_ms: int

    @property
    def ok(self) -> bool:
        return self.kind == OK

    @property
    def should_retry(self) -> bool:
        return self.kind == RETRY


def classify_status(status_code: int) -> str:
    if 200 <= status_code < 300:
        return OK
    if status_code in RETRYABLE_STATUS or status_code >= 500:
        return RETRY
    # 3xx (we refuse to follow redirects), 4xx, and anything weird: permanent.
    return DEAD


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Refuse redirects.

    Following one would send a signed payload to a host the subscriber did not
    register -- and the signature would still be valid there.
    """

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: D102
        return None


_OPENER = urllib.request.build_opener(_NoRedirect)


def parse_retry_after(value: str | None, *, now: float | None = None) -> int | None:
    """Retry-After is either delta-seconds or an HTTP date. Returns ms."""
    if not value:
        return None
    value = value.strip()
    try:
        return max(0, int(float(value) * 1000))
    except ValueError:
        pass
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when is None:
        return None
    current = time.time() if now is None else now
    return max(0, int((when.timestamp() - current) * 1000))


def send(
    url: str,
    body: bytes,
    headers: dict[str, str],
    timeout_s: float,
) -> SendOutcome:
    """POST `body` to `url` once. Never raises for HTTP-level failures."""
    request = urllib.request.Request(url, data=body, headers=headers, method="POST")
    started = time.perf_counter()
    try:
        with _OPENER.open(request, timeout=timeout_s) as response:
            response.read(MAX_ERROR_BODY)
            status_code = response.status
        kind = classify_status(status_code)
        return SendOutcome(kind, status_code, None, None, _elapsed_ms(started))
    except urllib.error.HTTPError as exc:
        detail = _read_snippet(exc)
        retry_after = parse_retry_after(exc.headers.get("Retry-After") if exc.headers else None)
        kind = classify_status(exc.code)
        message = f"HTTP {exc.code}" + (f": {detail}" if detail else "")
        return SendOutcome(kind, exc.code, message, retry_after, _elapsed_ms(started))
    except (urllib.error.URLError, socket.timeout, TimeoutError, OSError) as exc:
        reason = getattr(exc, "reason", exc)
        return SendOutcome(RETRY, None, f"{type(exc).__name__}: {reason}", None, _elapsed_ms(started))
    except Exception as exc:  # pragma: no cover - unexpected transport failure
        return SendOutcome(RETRY, None, f"{type(exc).__name__}: {exc}", None, _elapsed_ms(started))


def _read_snippet(exc: urllib.error.HTTPError) -> str:
    try:
        raw = exc.read(MAX_ERROR_BODY) or b""
    except Exception:  # pragma: no cover - body already consumed
        return ""
    return raw.decode("utf-8", "replace").strip()[:MAX_ERROR_BODY]


def _elapsed_ms(started: float) -> int:
    return max(0, int((time.perf_counter() - started) * 1000))


Sender = Callable[[str, bytes, dict[str, str], float], SendOutcome]
