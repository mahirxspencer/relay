"""Throughput measurement: enqueue N events, deliver them, report real numbers.

    python scripts/load_test.py --events 1000 --workers 50 --batch 8

The receiver is a local threaded HTTP server and the sender is stdlib urllib
without connection pooling, so every delivery is a fresh TCP connection. Read
the numbers as "what this machine does end to end", not as an upper bound on
the queue.
"""

from __future__ import annotations

import argparse
import dataclasses
import os
import platform
import random
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from relay.config import Settings  # noqa: E402
from relay.delivery import send  # noqa: E402
from relay.store import Store  # noqa: E402
from relay.worker import Worker  # noqa: E402


class _SinkServer(ThreadingHTTPServer):
    # The stdlib default is 5. With 50 workers opening a connection per
    # delivery, a backlog of 5 drops SYNs and the load test starts blaming the
    # queue for its own receiver. Must be set on the class: listen() runs inside
    # TCPServer.__init__.
    request_queue_size = 512
    daemon_threads = True


class _Sink(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length") or 0)
        self.rfile.read(length)
        with self.server.lock:  # type: ignore[attr-defined]
            self.server.count += 1  # type: ignore[attr-defined]
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *args: object) -> None:
        return


def _percentile(values: list[int], fraction: float) -> int:
    if not values:
        return 0
    ordered = sorted(values)
    index = min(len(ordered) - 1, int(fraction * (len(ordered) - 1)))
    return ordered[index]


def main() -> int:
    parser = argparse.ArgumentParser(description="Measure Relay end to end")
    parser.add_argument("--events", type=int, default=1_000)
    parser.add_argument("--workers", type=int, default=50)
    parser.add_argument("--batch", type=int, default=8)
    parser.add_argument("--concurrency", type=int, default=1, help="HTTP threads per worker")
    parser.add_argument("--poll-ms", type=int, default=5, help="idle sleep per worker")
    parser.add_argument("--db", default=None, help="database path (default: a temp file)")
    args = parser.parse_args()

    db_path = args.db or os.path.join(os.getcwd(), "loadtest.db")
    for suffix in ("", "-wal", "-shm"):
        try:
            os.remove(db_path + suffix)
        except FileNotFoundError:
            pass

    server = _SinkServer(("127.0.0.1", 0), _Sink)
    server.count = 0  # type: ignore[attr-defined]
    server.lock = threading.Lock()  # type: ignore[attr-defined]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    target = f"http://127.0.0.1:{server.server_address[1]}/hook"

    settings = dataclasses.replace(
        Settings(),
        db_path=db_path,
        lease_ms=120_000,
        batch_size=args.batch,
        concurrency=args.concurrency,
        max_attempts=2,
        poll_ms=args.poll_ms,
    )

    setup = Store(db_path, max_pending=args.events + 100)
    setup.migrate()
    endpoint = setup.create_endpoint(target)

    started = time.perf_counter()
    for index in range(args.events):
        setup.enqueue("load.test", {"i": index}, endpoint_ids=[endpoint.id])
    enqueue_seconds = time.perf_counter() - started
    setup.close()

    def run_worker(index: int) -> None:
        store = Store(db_path, max_pending=args.events + 100)
        worker = Worker(
            store, settings, sender=send, worker_id=f"load-{index}", rng=random.Random(index)
        )
        try:
            deadline = time.time() + 300
            while time.time() < deadline:
                if worker.run_once():
                    continue
                if store.summary().delivered >= args.events:
                    break
                time.sleep(args.poll_ms / 1000.0)
        finally:
            worker.close()
            store.close()

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        list(pool.map(run_worker, range(args.workers)))
    drain_seconds = time.perf_counter() - started

    check = Store(db_path)
    try:
        summary = check.summary()
        durations = [
            row["duration_ms"]
            for row in check.conn()
            .execute("SELECT duration_ms FROM attempts WHERE status_code BETWEEN 200 AND 299")
            .fetchall()
        ]
        final_attempts = check.attempts_total()
    finally:
        check.close()
    server.shutdown()

    delivered = summary.delivered
    print()
    print(f"host            {platform.system()} {platform.release()}, {os.cpu_count()} cpus")
    print(f"python          {platform.python_version()}")
    print(f"events          {args.events}")
    print(f"workers         {args.workers} threads x {args.batch} per batch")
    print(f"enqueue         {enqueue_seconds:.2f}s  ({args.events / enqueue_seconds:,.0f}/s)")
    print(f"drain           {drain_seconds:.2f}s  ({delivered / drain_seconds:,.0f} deliveries/s)")
    print(f"delivered       {delivered} / {args.events}")
    print(f"dead            {summary.dead}")
    print(f"attempts        {final_attempts}")
    print(f"receiver got    {server.count}")
    print(f"http p50/p95    {_percentile(durations, 0.50)}ms / {_percentile(durations, 0.95)}ms")
    ok = delivered == args.events and server.count == args.events
    print(f"result          {'ok' if ok else 'MISMATCH'}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
