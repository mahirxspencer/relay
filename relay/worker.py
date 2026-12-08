"""The delivery worker: claim, deliver, record, repeat.

Concurrency shape: one process runs one worker id, claims a batch of due
deliveries, and hands them to a small thread pool. A heartbeat thread renews
the leases of the in-flight batch, so a slow receiver (slower than the lease)
does not lose the delivery to a scavenging worker while this one is still
talking to it.
"""

from __future__ import annotations

import logging
import random
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Callable, Sequence

from . import backoff, delivery, signing
from .config import Settings
from .models import Claim
from .store import Store

log = logging.getLogger("relay.worker")

LEASE_RENEW_FRACTION = 3.0  # renew every lease_ms / 3


@dataclass(frozen=True, slots=True)
class DeliveryResult:
    delivery_id: str
    attempt_number: int
    outcome: str  # 'delivered' | 'pending' | 'dead' | 'lost'
    status_code: int | None
    duration_ms: int
    error: str | None
    retry_delay_ms: int | None


class _LeaseKeeper:
    """Renews leases for one batch while the batch is being worked on."""

    def __init__(self, store: Store, claims: Sequence[Claim], lease_ms: int, interval_s: float) -> None:
        self._store = store
        self._claims = list(claims)
        self._lease_ms = lease_ms
        self._interval_s = max(0.01, interval_s)
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="relay-lease-keeper", daemon=True)

    def __enter__(self) -> "_LeaseKeeper":
        if self._claims:
            self._thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join(timeout=2.0)

    def _run(self) -> None:
        while not self._stop.wait(self._interval_s):
            for claim in list(self._claims):
                try:
                    if not self._store.renew(claim, lease_ms=self._lease_ms):
                        # Somebody else owns it now; stop trying, the fencing
                        # check in ack/nack will discard our result.
                        self._claims.remove(claim)
                except Exception:  # pragma: no cover - keep the heartbeat alive
                    log.exception("lease renewal failed for %s", claim.id)


class Worker:
    def __init__(
        self,
        store: Store,
        settings: Settings | None = None,
        *,
        worker_id: str | None = None,
        sender: delivery.Sender | None = None,
        rng: random.Random | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.store = store
        self.settings = settings or Settings()
        self.worker_id = worker_id or f"wrk_{uuid.uuid4().hex[:12]}"
        self._sender = sender or delivery.send
        self._rng = rng or random.Random()
        self._clock = clock or time.time
        self._pool = ThreadPoolExecutor(
            max_workers=max(1, self.settings.concurrency), thread_name_prefix="relay-deliver"
        )
        self._closed = False

    # -- batch -------------------------------------------------------------

    def run_once(self) -> int:
        """Claim and fully process one batch. Returns how many were claimed."""
        leases = max(1, self.settings.lease_ms)
        claims = self.store.claim(
            self.worker_id, limit=max(1, self.settings.batch_size), lease_ms=leases
        )
        if not claims:
            return 0
        interval = max(0.02, (leases / 1000.0) / LEASE_RENEW_FRACTION)
        with _LeaseKeeper(self.store, claims, leases, interval):
            futures = [self._pool.submit(self.deliver, claim) for claim in claims]
            for future in futures:
                try:
                    future.result()
                except Exception:  # pragma: no cover - deliver() is defensive
                    log.exception("unhandled delivery failure")
        return len(claims)

    def run_forever(self, stop: threading.Event | None = None) -> None:
        stop = stop or threading.Event()
        log.info("worker %s started (db=%s)", self.worker_id, self.store.path)
        while not stop.is_set():
            try:
                processed = self.run_once()
            except Exception:
                log.exception("claim loop failed; backing off")
                stop.wait(1.0)
                continue
            if processed == 0:
                stop.wait(max(0.01, self.settings.poll_ms / 1000.0))
        log.info("worker %s stopped", self.worker_id)

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._pool.shutdown(wait=False, cancel_futures=True)

    def __enter__(self) -> "Worker":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # -- one delivery ------------------------------------------------------

    def deliver(self, claim: Claim) -> DeliveryResult:
        body = claim.payload.encode("utf-8")
        headers = signing.build_headers(
            secret=claim.secret,
            body=body,
            delivery_id=claim.id,
            event_id=claim.event_id,
            attempt=claim.attempt_number,
            timestamp=int(self._clock()),
        )
        try:
            outcome = self._sender(claim.url, body, headers, self.settings.http_timeout_s)
        except Exception as exc:  # pragma: no cover - senders are defensive already
            outcome = delivery.SendOutcome(delivery.RETRY, None, f"{type(exc).__name__}: {exc}", None, 0)

        if outcome.ok:
            accepted = self.store.ack(
                claim, status_code=outcome.status_code, duration_ms=outcome.duration_ms
            )
            state = "delivered" if accepted else "lost"
            if not accepted:
                log.warning("lease lost before ack for %s; result discarded", claim.id)
            return DeliveryResult(
                claim.id, claim.attempt_number, state, outcome.status_code,
                outcome.duration_ms, None, None,
            )

        retry_delay = None
        if outcome.should_retry:
            retry_delay = backoff.retry_delay_ms(
                claim.attempt_number,
                base_ms=self.settings.backoff_base_ms,
                cap_ms=self.settings.backoff_cap_ms,
                rng=self._rng,
                retry_after_ms=outcome.retry_after_ms,
            )
        state = self.store.nack(
            claim,
            retry=outcome.should_retry,
            retry_delay_ms=retry_delay or 0,
            status_code=outcome.status_code,
            error=outcome.error,
            duration_ms=outcome.duration_ms,
            max_attempts=self.settings.max_attempts,
        )
        self._log_outcome(claim, state, retry_delay, outcome)
        return DeliveryResult(
            claim.id, claim.attempt_number, state, outcome.status_code,
            outcome.duration_ms, outcome.error, retry_delay,
        )

    def _log_outcome(
        self, claim: Claim, state: str, retry_delay: int | None, outcome: delivery.SendOutcome
    ) -> None:
        if state == "pending":
            log.info(
                "attempt %d failed for %s (%s); retrying in %dms",
                claim.attempt_number, claim.id, outcome.error, retry_delay or 0,
            )
        elif state == "dead":
            log.warning(
                "delivery %s parked in DLQ after attempt %d (%s)",
                claim.id, claim.attempt_number, outcome.error,
            )
        else:
            log.warning("lease lost for %s; outcome discarded", claim.id)
