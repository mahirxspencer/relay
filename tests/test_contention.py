"""Contention: many workers, one queue, every event delivered exactly once.

Duplicates are permitted by the contract only when a lease is reclaimed after a
crash. With healthy workers and a lease far longer than the run, a second send
would mean the claim protocol let two workers own the same row -- the thing
this test exists to catch.
"""

from __future__ import annotations

import dataclasses
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from relay.store import Store
from relay.worker import Worker
from tests.helpers import RecordingSender

EVENTS = 1_000
BATCH = 8
# Twice the cores on this machine; the default-run configuration.
WORKERS = 16


def _drain(tmp_path, settings, *, workers: int, name: str) -> None:
    """Enqueue EVENTS, drain them with `workers` threads, and prove exactly-once."""
    db_path = str(tmp_path / name)
    setup = Store(db_path, max_pending=EVENTS + 10)
    setup.migrate()
    endpoint = setup.create_endpoint("http://127.0.0.1:9/a")
    for index in range(EVENTS):
        setup.enqueue("order.created", {"i": index}, endpoint_ids=[endpoint.id])
    setup.close()

    worker_settings = dataclasses.replace(
        settings, lease_ms=120_000, batch_size=BATCH, concurrency=1, max_attempts=3
    )
    sender = RecordingSender()
    failures: list[BaseException] = []
    barrier = threading.Barrier(workers)
    # Count completed batches instead of polling summary() on every empty loop:
    # a run_once() only returns after its whole batch has been acked, so this is
    # exact, and the timing measures the claim path rather than diagnostics.
    progress = {"done": 0}
    progress_lock = threading.Lock()

    def run_worker(index: int) -> None:
        store = Store(db_path, max_pending=EVENTS + 10)
        worker = Worker(
            store,
            worker_settings,
            sender=sender,
            worker_id=f"w{index}",
            rng=random.Random(index),
        )
        try:
            barrier.wait(timeout=60)
            deadline = time.time() + 180
            while time.time() < deadline:
                processed = worker.run_once()
                if processed:
                    with progress_lock:
                        progress["done"] += processed
                        if progress["done"] >= EVENTS:
                            return
                    continue
                with progress_lock:
                    if progress["done"] >= EVENTS:
                        return
                # Back off like a real idle worker. Spinning here would take the
                # write lock thousands of times a second against work that other
                # threads are trying to claim, and the test would measure that.
                time.sleep(0.01)
        except BaseException as exc:  # pragma: no cover - failure detail
            failures.append(exc)
        finally:
            worker.close()
            store.close()

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(run_worker, range(workers)))
    elapsed = time.perf_counter() - started

    assert not failures, failures

    check = Store(db_path)
    try:
        summary = check.summary()
        assert summary.pending == 0
        assert summary.inflight == 0
        assert summary.dead == 0
        assert summary.delivered == EVENTS

        row = check.conn().execute(
            "SELECT COUNT(*) AS n, COALESCE(SUM(attempt_count), 0) AS attempts FROM deliveries"
        ).fetchone()
        assert row["n"] == EVENTS
        # Exactly one claim per delivery: no row was handed out twice.
        assert row["attempts"] == EVENTS
        assert check.attempts_total() == EVENTS
    finally:
        check.close()

    delivery_ids = sender.delivery_ids
    assert len(delivery_ids) == EVENTS
    assert len(set(delivery_ids)) == EVENTS
    print(f"\ncontention: {EVENTS} events, {workers} workers in {elapsed:.2f}s")


def test_many_workers_deliver_one_thousand_events_exactly_once(tmp_path, settings):
    _drain(tmp_path, settings, workers=WORKERS, name="contention.db")


@pytest.mark.slow
def test_fifty_workers_deliver_one_thousand_events_exactly_once(tmp_path, settings):
    """The configuration the premise names, and the one SQLite handles worst.

    Fifty threads contend so hard on the single writer that the run takes
    5-13s and its rate varies several-fold, which is why it is marked slow and
    kept out of the default suite (`pytest -m slow` runs it). Every run on the
    development machine delivered 1,000/1,000 with exactly 1,000 attempts.
    """
    _drain(tmp_path, settings, workers=50, name="contention-50.db")
