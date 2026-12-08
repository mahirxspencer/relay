"""The recorded demo: one event, two subscribers, a retry, a DLQ and a replay.

    python scripts/demo.py

Runs the real HTTP API on loopback with uvicorn, posts through it with urllib,
and drains the queue with a real worker talking real HTTP to a receiver that
verifies signatures. No mocks: the transcript this prints is docs/demo.log.
"""

from __future__ import annotations

import dataclasses
import json
import random
import sys
import tempfile
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import uvicorn  # noqa: E402

from relay import signing  # noqa: E402
from relay.api import create_app  # noqa: E402
from relay.config import Settings  # noqa: E402
from relay.delivery import send  # noqa: E402
from relay.store import Store  # noqa: E402
from relay.worker import Worker  # noqa: E402


class _Receiver:
    """Per-path behaviour: /flaky fails twice, /gone is permanently 410."""

    def __init__(self) -> None:
        self.records: list[dict] = []
        self.secrets: dict[str, str] = {}
        self.behaviour = {"/flaky": [503, 503, 200], "/gone": [410]}
        self.lock = threading.Lock()

    def url(self, path: str) -> str:
        return f"http://127.0.0.1:{self.port}{path}"

    def start(self) -> None:
        receiver = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length)
                with receiver.lock:
                    path = self.path
                    secret = receiver.secrets.get(path, "")
                    verified = signing.verify(
                        secret,
                        body,
                        self.headers.get("X-Relay-Signature"),
                        self.headers.get("X-Relay-Timestamp"),
                    )
                    script = receiver.behaviour.setdefault(path, [200])
                    status = script.pop(0) if len(script) > 1 else script[0]
                    attempt = self.headers.get("X-Relay-Attempt")
                    delivery = self.headers.get("X-Relay-Delivery-Id")
                    receiver.records.append(
                        {
                            "path": path,
                            "attempt": attempt,
                            "delivery": delivery,
                            "status": status,
                            "verified": verified,
                            "bytes": len(body),
                        }
                    )
                    print(
                        f"  receiver <- POST {path} attempt={attempt} "
                        f"sig={'valid' if verified else 'INVALID'} {len(body)}B -> {status}",
                        flush=True,
                    )
                payload = b"" if status < 300 else b"nope"
                self.send_response(status)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                if payload:
                    self.wfile.write(payload)

            def log_message(self, *args: object) -> None:
                return

        class _Server(ThreadingHTTPServer):
            request_queue_size = 512
            daemon_threads = True

        self._server = _Server(("127.0.0.1", 0), Handler)
        self.port = self._server.server_address[1]
        threading.Thread(target=self._server.serve_forever, daemon=True).start()

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()


def _post(url: str, body: dict) -> dict:
    request = urllib.request.Request(
        url,
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.loads(response.read())


def _get(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=10) as response:
        return json.loads(response.read())


def main() -> int:
    workdir = tempfile.mkdtemp(prefix="relay-demo-")
    db_path = str(Path(workdir) / "demo.db")
    settings = dataclasses.replace(
        Settings(),
        db_path=db_path,
        lease_ms=5_000,
        batch_size=8,
        concurrency=2,
        max_attempts=3,
        backoff_base_ms=20,
        backoff_cap_ms=20,
        http_timeout_s=5.0,
    )
    store = Store(db_path, max_pending=settings.max_pending)
    store.migrate()

    receiver = _Receiver()
    receiver.start()

    server = uvicorn.Server(
        uvicorn.Config(create_app(store, settings), host="127.0.0.1", port=0, log_level="warning")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    for _ in range(200):
        if server.started:
            break
        time.sleep(0.02)
    api = f"http://127.0.0.1:{server.servers[0].sockets[0].getsockname()[1]}"

    print(f"relay demo   db={Path(db_path).name} (in a temporary directory)")
    print(f"api          {api}")
    print(f"receiver     {receiver.url('/flaky')} (fails twice) and {receiver.url('/gone')} (410)\n")

    print("1. register two subscribers through the API")
    flaky = _post(f"{api}/v1/endpoints", {"url": receiver.url("/flaky"), "event_types": "order.created"})
    gone = _post(f"{api}/v1/endpoints", {"url": receiver.url("/gone"), "event_types": "order.created"})
    receiver.secrets["/flaky"] = flaky["secret"]
    receiver.secrets["/gone"] = gone["secret"]
    print(f"   {flaky['id']} -> /flaky   secret {flaky['secret'][:8]}... (returned once)")
    print(f"   {gone['id']}  -> /gone    secret {gone['secret'][:8]}...\n")

    print("2. enqueue one event twice with the same idempotency key")
    body = {
        "event_type": "order.created",
        "payload": {"order_id": "ord_1042", "total_cents": 4999},
        "idempotency_key": "order-1042-created",
    }
    first = _post(f"{api}/v1/events", body)
    second = _post(f"{api}/v1/events", body)
    print(f"   first  -> event {first['event_id']} created={first['created']} targets={first['targets']}")
    print(f"   second -> event {second['event_id']} created={second['created']} targets={second['targets']}")
    print(f"   same event id: {first['event_id'] == second['event_id']}; queue holds "
          f"{_get(f'{api}/v1/stats')['pending']} deliveries\n")

    print("3. drain the queue with a worker (real HTTP, real HMAC)")
    worker = Worker(
        store, settings, sender=send, worker_id="demo-worker",
        rng=random.Random(0),
    )
    for round_number in range(1, 5):
        print(f"   pass {round_number}")
        processed = worker.run_once()
        if processed == 0:
            print("   nothing due; waiting for the backoff window")
            time.sleep(0.05)
        stats = _get(f"{api}/v1/stats")
        print(
            f"   stats: pending={stats['pending']} inflight={stats['inflight']} "
            f"delivered={stats['delivered']} dead={stats['dead']}"
        )
        if stats["pending"] == 0 and stats["inflight"] == 0:
            break
    worker.close()

    print("\n4. inspect what happened")
    event_id = first["event_id"]
    detail = _get(f"{api}/v1/events/{event_id}")
    for delivery in detail["deliveries"]:
        line = _get(f"{api}/v1/deliveries/{delivery['id']}")
        attempts = ", ".join(
            f"#{a['attempt_number']}->{a['status_code']}"
            + (f" (replay {a['generation']})" if a["generation"] else "")
            for a in line["attempts"]
        )
        print(f"   {delivery['endpoint_id']}: {delivery['status']:9} attempts[{attempts}]")

    print("\n5. replay the dead delivery after the subscriber is fixed")
    dead = [d for d in _get(f"{api}/v1/events/{event_id}")["deliveries"] if d["status"] == "dead"]
    replayed_ids = []
    for delivery in dead:
        receiver.behaviour["/gone"] = [200]
        _post(f"{api}/v1/deliveries/{delivery['id']}/replay", {})
        replayed_ids.append(delivery["id"])
        print(f"   replayed {delivery['id']}")
    worker = Worker(store, settings, sender=send, worker_id="demo-worker-2", rng=random.Random(1))
    worker.run_once()
    worker.close()
    for delivery in _get(f"{api}/v1/events/{event_id}")["deliveries"]:
        print(f"   {delivery['endpoint_id']}: {delivery['status']}")
    for delivery_id in replayed_ids:
        attempts = _get(f"{api}/v1/deliveries/{delivery_id}")["attempts"]
        history = ", ".join(
            f"#{a['attempt_number']}->{a['status_code']}"
            + (f" (generation {a['generation']})" if a["generation"] else "")
            for a in attempts
        )
        # The budget restarts at attempt 1, and the generation keeps the audit
        # trail unambiguous.
        print(f"   history: {history}")

    print("\n6. Prometheus exposition")
    with urllib.request.urlopen(f"{api}/metrics", timeout=10) as response:
        for line in response.read().decode().splitlines():
            if line and not line.startswith("#"):
                print(f"   {line}")

    print("\n7. summary")
    accepted = sum(1 for record in receiver.records if record["status"] == 200)
    print(f"   accepted by receiver: {accepted}")
    print(f"   signatures valid:     "
          f"{sum(1 for r in receiver.records if r['verified'])}/{len(receiver.records)}")
    print(f"   http attempts:        {len(receiver.records)} for 2 deliveries "
          f"(retries after 503/410, not duplicate deliveries)")

    server.should_exit = True
    thread.join(timeout=5)
    receiver.stop()
    store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
