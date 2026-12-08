"""Crash safety: a worker killed with a request in flight must not lose the event.

The child process is really killed (no exception handler, no cleanup) while it
is blocked waiting for a response from a receiver that never answers. The parent
then proves the delivery is still inflight with a live lease, waits for the lease
to lapse, and shows a healthy worker reclaiming and delivering it.
"""

from __future__ import annotations

import os
import queue
import socket
import subprocess
import sys
import threading
import time

from relay.config import Settings
from relay.store import Store
from relay.worker import Worker
from tests.helpers import RecordingSender

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CHILD = os.path.join(ROOT, "tests", "_crash_child.py")
LEASE_MS = 500


class _SilentListener:
    """Accepts a connection, never reads a response, never closes.

    From the sender's side the request has been written and the outcome is
    unknowable -- exactly the state a crash makes permanent.
    """

    def __init__(self) -> None:
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(4)
        self._sock.settimeout(0.2)
        self.port = self._sock.getsockname()[1]
        self.connected = threading.Event()
        self._conns: list[socket.socket] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}/hooks/relay"

    def __enter__(self) -> "_SilentListener":
        self._thread.start()
        return self

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:  # listener closed
                return
            self._conns.append(conn)
            self.connected.set()

    def __exit__(self, *exc: object) -> None:
        self._stop.set()
        try:
            self._sock.close()
        except OSError:  # pragma: no cover - already closed
            pass
        for conn in self._conns:
            try:
                conn.close()
            except OSError:  # pragma: no cover
                pass


def _start_child(db_path: str, url: str) -> tuple[subprocess.Popen, str]:
    env = {**os.environ, "PYTHONPATH": ROOT}
    proc = subprocess.Popen(
        [sys.executable, CHILD, db_path, str(LEASE_MS), url],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
        cwd=ROOT,
    )
    lines: "queue.Queue[str]" = queue.Queue()

    def reader() -> None:
        assert proc.stdout is not None
        for line in proc.stdout:
            lines.put(line.strip())

    threading.Thread(target=reader, daemon=True).start()
    try:
        line = lines.get(timeout=60)
    except queue.Empty:  # pragma: no cover - startup failure detail
        proc.kill()
        stderr = proc.stderr.read() if proc.stderr else ""
        raise AssertionError(f"child produced no output. stderr={stderr}")
    assert line.startswith("CLAIMED "), line
    return proc, line.split(" ", 1)[1]


def test_killed_worker_with_a_request_in_flight_does_not_lose_the_delivery(tmp_path):
    db_path = str(tmp_path / "crash.db")

    with _SilentListener() as listener:
        store = Store(db_path)
        store.migrate()
        endpoint = store.create_endpoint(listener.url)
        delivery_id = store.enqueue(
            "order.created", {"n": 1}, endpoint_ids=[endpoint.id]
        ).delivery_ids[0]
        store.close()

        proc, claimed_id = _start_child(db_path, listener.url)
        assert claimed_id == delivery_id

        # The child is now blocked mid-request; kill it in that state.
        assert listener.connected.wait(timeout=60), "child never opened a connection"
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=30)

    after_crash = Store(db_path)
    after_crash.migrate()
    delivery = after_crash.get_delivery(delivery_id)
    assert delivery.status == "inflight"
    assert delivery.lease_owner == "crash-child"
    assert delivery.attempt_count == 1
    assert after_crash.summary().delivered == 0
    after_crash.close()

    time.sleep((LEASE_MS + 250) / 1000.0)

    recovered = Store(db_path)
    recovered.migrate()
    sender = RecordingSender()
    worker = Worker(
        recovered,
        Settings(
            db_path=db_path, lease_ms=LEASE_MS, batch_size=4, concurrency=1, max_attempts=3
        ),
        sender=sender,
        worker_id="recovery",
    )
    processed = worker.run_once()

    assert processed == 1, "the expired lease should be reclaimable"
    delivery = recovered.get_delivery(delivery_id)
    assert delivery.status == "delivered"
    assert delivery.attempt_count == 2, "the crashed attempt still consumed budget"
    assert delivery.lease_owner is None
    assert len(sender.calls) == 1
    # The reclaim is attempt 2, so the receiver can tell a duplicate from a first send.
    assert sender.calls[0].headers["X-Relay-Attempt"] == "2"

    worker.close()
    recovered.close()
