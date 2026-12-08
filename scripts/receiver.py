"""A small webhook receiver for trying Relay by hand.

It verifies the HMAC signature with the endpoint secret and prints one line per
attempt, so you can watch retries and duplicate deliveries happen.

    python scripts/receiver.py --port 9901 --secret <endpoint secret>
    python scripts/receiver.py --port 9901 --secret s --fail-first 2   # first two attempts 503
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from relay import signing  # noqa: E402


class _Server(ThreadingHTTPServer):
    # The stdlib default backlog of 5 is smaller than a real worker pool's
    # connection burst; that would look like delivery failures.
    request_queue_size = 512
    daemon_threads = True


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self) -> None:  # noqa: N802 - stdlib naming
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length)
        server = self.server
        verified = signing.verify(
            server.secret,  # type: ignore[attr-defined]
            body,
            self.headers.get("X-Relay-Signature"),
            self.headers.get("X-Relay-Timestamp"),
        )
        with server.lock:  # type: ignore[attr-defined]
            server.seen += 1  # type: ignore[attr-defined]
            attempt = server.seen  # type: ignore[attr-defined]
            status = 503 if attempt <= server.fail_first else server.status  # type: ignore[attr-defined]

        digest = hashlib.sha256(body).hexdigest()[:12]
        print(
            f"{self.command} {self.path} "
            f"attempt={self.headers.get('X-Relay-Attempt')} "
            f"delivery={self.headers.get('X-Relay-Delivery-Id')} "
            f"sig={'ok' if verified else 'INVALID'} "
            f"body_sha256={digest} bytes={len(body)} -> {status}",
            flush=True,
        )
        payload = b"" if status < 300 else b"receiver said no"
        self.send_response(status)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        if payload:
            self.wfile.write(payload)

    def do_GET(self) -> None:  # noqa: N802 - stdlib naming
        body = json.dumps({"seen": self.server.seen}).encode()  # type: ignore[attr-defined]
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args: object) -> None:
        return


def main() -> int:
    parser = argparse.ArgumentParser(description="Webhook receiver that verifies Relay signatures")
    parser.add_argument("--port", type=int, default=9901)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--secret", required=True, help="the endpoint secret printed by `relay endpoint`")
    parser.add_argument("--fail-first", type=int, default=0, help="return --status for the first N attempts")
    parser.add_argument("--status", type=int, default=200)
    args = parser.parse_args()

    server = _Server((args.host, args.port), Handler)
    server.secret = args.secret  # type: ignore[attr-defined]
    server.fail_first = args.fail_first  # type: ignore[attr-defined]
    server.status = args.status  # type: ignore[attr-defined]
    server.seen = 0  # type: ignore[attr-defined]
    import threading

    server.lock = threading.Lock()  # type: ignore[attr-defined]

    print(f"listening on http://{args.host}:{args.port} (fail-first={args.fail_first})", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
