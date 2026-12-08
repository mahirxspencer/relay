"""Queue-only throughput sweep: how fast can claim+ack go, per worker count?

    python scripts/bench_queue.py --events 2000 --workers 1,2,4,8,16,50

No HTTP: an in-process sender succeeds immediately, so this measures the queue
(claim transaction, ack transaction, index maintenance) rather than the network.
It is the number that explains the design's ceiling.

Exits non-zero if any run loses or duplicates a delivery.
"""

from __future__ import annotations

import argparse
import os
import random
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from relay.config import Settings  # noqa: E402
from relay.delivery import SendOutcome  # noqa: E402
from relay.store import Store  # noqa: E402
from relay.worker import Worker  # noqa: E402


def _ok_sender(url: str, body: bytes, headers: dict[str, str], timeout_s: float) -> SendOutcome:
    return SendOutcome("ok", 200, None, None, 0)


def run(
    events: int, workers: int, batch: int, db_path: str, poll_ms: int
) -> tuple[float, float, int, int]:
    for suffix in ("", "-wal", "-shm"):
        try:
            os.remove(db_path + suffix)
        except FileNotFoundError:
            pass

    setup = Store(db_path, max_pending=events + 10)
    setup.migrate()
    endpoint = setup.create_endpoint("http://bench.invalid/hook")
    started = time.perf_counter()
    for index in range(events):
        setup.enqueue("bench", {"i": index}, endpoint_ids=[endpoint.id])
    enqueue_seconds = time.perf_counter() - started
    setup.close()

    settings = Settings(
        db_path=db_path,
        lease_ms=120_000,
        batch_size=batch,
        concurrency=1,
        poll_ms=1,
        max_attempts=2,
    )

    def work(index: int) -> None:
        store = Store(db_path, max_pending=events + 10)
        worker = Worker(
            store, settings, sender=_ok_sender, worker_id=f"w{index}", rng=random.Random(index)
        )
        try:
            deadline = time.time() + 600
            while time.time() < deadline:
                if worker.run_once():
                    continue
                if store.summary().delivered >= events:
                    return
                # An idle worker must back off: polling every millisecond takes
                # the write lock for nothing and manufactures the convoy this
                # benchmark is trying to measure honestly.
                time.sleep(poll_ms / 1000.0)
        finally:
            worker.close()
            store.close()

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(work, range(workers)))
    drain_seconds = time.perf_counter() - started

    check = Store(db_path)
    try:
        summary = check.summary()
        attempts = check.attempts_total()
    finally:
        check.close()

    for suffix in ("", "-wal", "-shm"):
        try:
            os.remove(db_path + suffix)
        except FileNotFoundError:
            pass
    return enqueue_seconds, drain_seconds, summary.delivered, attempts


def main() -> int:
    parser = argparse.ArgumentParser(description="Queue-only throughput sweep")
    parser.add_argument("--events", type=int, default=2_000)
    parser.add_argument("--workers", default="1,2,4,8,16,50")
    parser.add_argument("--batch", type=int, default=8)
    parser.add_argument(
        "--poll-ms", type=int, default=5, help="idle sleep per worker (shipped default is 200)"
    )
    args = parser.parse_args()

    counts = [int(part) for part in args.workers.split(",") if part.strip()]
    db_path = str(Path(tempfile.mkdtemp(prefix="relay-bench-")) / "bench.db")

    print(f"events={args.events} batch={args.batch} poll={args.poll_ms}ms")
    print(f"{'workers':>8}  {'enqueue':>12}  {'drain':>12}  {'rate':>10}  check")
    ok = True
    for workers in counts:
        enqueue_s, drain_s, delivered, attempts = run(
            args.events, workers, args.batch, db_path, args.poll_ms
        )
        good = delivered == args.events and attempts == args.events
        ok = ok and good
        print(
            f"{workers:>8}  {enqueue_s:>7.2f}s {args.events / enqueue_s:>6,.0f}/s"
            f"  {drain_s:>7.2f}s {args.events / drain_s:>6,.0f}/s"
            f"  {args.events / drain_s:>8,.0f}/s"
            f"  {'ok' if good else 'MISMATCH'} (delivered={delivered} attempts={attempts})",
            flush=True,
        )
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
