"""Helper for tests/test_crash_recovery.py.

Claims exactly one delivery, then makes a real HTTP request to a receiver that
accepts the connection and never answers. The test kills this process while it
is blocked waiting for that response, which is the worst case: the request may
or may not have been processed, and this process will never learn which.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from relay import signing  # noqa: E402
from relay.delivery import send  # noqa: E402
from relay.store import Store  # noqa: E402


def main() -> int:
    db_path = sys.argv[1]
    lease_ms = int(sys.argv[2])
    url = sys.argv[3]

    store = Store(db_path)
    store.migrate()
    claims = store.claim("crash-child", limit=1, lease_ms=lease_ms)
    if not claims:
        print("NO_CLAIM", flush=True)
        return 2

    claim = claims[0]
    print(f"CLAIMED {claim.id}", flush=True)

    body = claim.payload.encode("utf-8")
    headers = signing.build_headers(
        secret=claim.secret,
        body=body,
        delivery_id=claim.id,
        event_id=claim.event_id,
        attempt=claim.attempt_number,
    )
    # Blocks until the parent kills us: the receiver never responds.
    send(claim.url, body, headers, timeout_s=120)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
