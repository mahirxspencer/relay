"""Test doubles: fake clock, scripted sender, and a real loopback receiver."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Sequence

from relay.delivery import SendOutcome, classify_status
from relay.store import Store


class FakeClock:
    """A clock the store and worker can be pointed at, for deterministic waits."""

    def __init__(self, start: float = 1_700_000_000.0) -> None:
        self.now = start
        self._lock = threading.Lock()

    def __call__(self) -> float:
        with self._lock:
            return self.now

    def advance_ms(self, ms: int) -> None:
        with self._lock:
            self.now += ms / 1000.0


def make_store(tmp_path, name: str = "relay.db", *, clock=None, **kwargs) -> tuple[Store, FakeClock]:
    clock = clock or FakeClock()
    store = Store(str(tmp_path / name), clock=clock, **kwargs)
    store.migrate()
    return store, clock


@dataclass
class Call:
    url: str
    body: bytes
    headers: dict[str, str]


class RecordingSender:
    """Records every attempt; replays a script of outcomes.

    Script items may be an int status code, a ``SendOutcome``, or the string
    ``"timeout"`` for a connection-level failure.
    """

    def __init__(self, script: Sequence[Any] | None = None, default_status: int = 200) -> None:
        self.script = list(script or [])
        self.default_status = default_status
        self.calls: list[Call] = []
        self._lock = threading.Lock()

    def __call__(self, url: str, body: bytes, headers: dict[str, str], timeout_s: float) -> SendOutcome:
        with self._lock:
            self.calls.append(Call(url, body, dict(headers)))
            item = self.script.pop(0) if self.script else None
        return self._outcome(item)

    def _outcome(self, item: Any) -> SendOutcome:
        if item is None:
            item = self.default_status
        if isinstance(item, SendOutcome):
            return item
        if item == "timeout":
            return SendOutcome("retry", None, "TimeoutError: timed out", None, 1)
        status = int(item)
        kind = classify_status(status)
        error = None if kind == "ok" else f"HTTP {status}"
        return SendOutcome(kind, status, error, None, 1)

    @property
    def delivery_ids(self) -> list[str]:
        return [call.headers["X-Relay-Delivery-Id"] for call in self.calls]


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self) -> None:  # noqa: N802 - stdlib naming
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length)
        server = self.server
        with server.lock:  # type: ignore[attr-defined]
            server.records.append(  # type: ignore[attr-defined]
                {
                    "path": self.path,
                    "body": body,
                    "headers": {key.lower(): value for key, value in self.headers.items()},
                }
            )
            script = server.script  # type: ignore[attr-defined]
            step = script.pop(0) if script else 200
        status, extra_headers = 200, {}
        if isinstance(step, dict):
            status = int(step.get("status", 200))
            extra_headers = {str(k): str(v) for k, v in (step.get("headers") or {}).items()}
        elif isinstance(step, int):
            status = step
        payload = b"" if status < 300 else b"scripted failure"
        self.send_response(status)
        for key, value in extra_headers.items():
            self.send_header(key, value)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        if payload:
            self.wfile.write(payload)

    def log_message(self, *args: Any) -> None:  # silence test output
        return


class _ReceiverServer(ThreadingHTTPServer):
    # stdlib default is 5; keep the listen backlog out of the way of any test
    # that drives concurrent deliveries at it.
    request_queue_size = 512
    daemon_threads = True


class Receiver:
    """A real HTTP server on loopback that records requests and plays a script."""

    def __init__(self, script: Sequence[Any] | None = None) -> None:
        self.script = list(script or [])
        self.records: list[dict[str, Any]] = []
        self.lock = threading.Lock()
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    def __enter__(self) -> "Receiver":
        self._server = _ReceiverServer(("127.0.0.1", 0), _Handler)
        self._server.records = self.records  # type: ignore[attr-defined]
        self._server.script = self.script  # type: ignore[attr-defined]
        self._server.lock = self.lock  # type: ignore[attr-defined]
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        assert self._server is not None
        self._server.shutdown()
        self._server.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5)

    @property
    def url(self) -> str:
        assert self._server is not None
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}/hooks/relay"
