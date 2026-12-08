"""SQLite plumbing: connections, pragmas, schema, write transactions.

Why SQLite: this is a single-node service, and SQLite in WAL mode gives us the
one property the claim protocol needs -- a serialized writer. `BEGIN IMMEDIATE`
takes the write lock at transaction start, so a claim is atomic with respect to
every other claim without needing a separate lock service. See docs/DESIGN.md
for the Postgres translation (`FOR UPDATE SKIP LOCKED`).
"""

from __future__ import annotations

import contextlib
import os
import random
import sqlite3
import time
from typing import Iterator

SCHEMA_VERSION = 1

SCHEMA = """
CREATE TABLE IF NOT EXISTS schema_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS endpoints (
    id            TEXT PRIMARY KEY,
    url           TEXT NOT NULL,
    description   TEXT NOT NULL DEFAULT '',
    secret        TEXT NOT NULL,
    event_types   TEXT NOT NULL DEFAULT '*',
    active        INTEGER NOT NULL DEFAULT 1,
    created_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    seq             INTEGER PRIMARY KEY,
    id              TEXT NOT NULL UNIQUE,
    event_type      TEXT NOT NULL,
    payload         TEXT NOT NULL,
    idempotency_key TEXT,
    created_at_ms   INTEGER NOT NULL
);

-- One idempotency key identifies one event, no matter how many endpoints it
-- fans out to.
CREATE UNIQUE INDEX IF NOT EXISTS ux_events_idempotency
    ON events (idempotency_key) WHERE idempotency_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS deliveries (
    seq                 INTEGER PRIMARY KEY,
    id                  TEXT NOT NULL UNIQUE,
    event_id            TEXT NOT NULL REFERENCES events (id),
    endpoint_id         TEXT NOT NULL REFERENCES endpoints (id),
    status              TEXT NOT NULL
                        CHECK (status IN ('pending', 'inflight', 'delivered', 'dead')),
    -- Denormalised from endpoints.active so the claim query can filter on a
    -- paused subscriber without joining (a join would lose the index order and
    -- force a sort of the whole pending set). Maintained in set_endpoint_active.
    endpoint_active     INTEGER NOT NULL DEFAULT 1,
    attempt_count       INTEGER NOT NULL DEFAULT 0,
    -- Incremented by replay. Attempt numbers restart at 1 after a replay, so
    -- (generation, attempt_number) is what identifies an attempt uniquely.
    generation          INTEGER NOT NULL DEFAULT 0,
    next_attempt_at_ms  INTEGER NOT NULL,
    lease_owner         TEXT,
    lease_expires_at_ms INTEGER,
    last_status_code    INTEGER,
    last_error          TEXT,
    created_at_ms       INTEGER NOT NULL,
    updated_at_ms       INTEGER NOT NULL,
    UNIQUE (event_id, endpoint_id)
);

-- One partial index per claim branch. Each matches its branch's WHERE prefix
-- exactly, so the ORDER BY is satisfied by the index walk and no sort is
-- needed; each is partial, so delivered rows leave the index instead of bloating
-- it (a full index here measurably slowed the claim loop).
CREATE INDEX IF NOT EXISTS ix_deliveries_pending
    ON deliveries (endpoint_active, next_attempt_at_ms, seq)
    WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS ix_deliveries_expired
    ON deliveries (endpoint_active, lease_expires_at_ms, seq)
    WHERE status = 'inflight';

CREATE INDEX IF NOT EXISTS ix_deliveries_status ON deliveries (status);

CREATE TABLE IF NOT EXISTS attempts (
    seq            INTEGER PRIMARY KEY,
    delivery_id    TEXT NOT NULL REFERENCES deliveries (id),
    generation     INTEGER NOT NULL DEFAULT 0,
    attempt_number INTEGER NOT NULL,
    worker_id      TEXT NOT NULL,
    started_at_ms  INTEGER NOT NULL,
    finished_at_ms INTEGER NOT NULL,
    duration_ms    INTEGER NOT NULL,
    status_code    INTEGER,
    error          TEXT
);

-- Unique, not just indexed: two rows for the same attempt in the same
-- generation would mean a delivery was handed to two workers at once. If that
-- ever happens, the write fails loudly instead of quietly corrupting the retry
-- audit trail.
CREATE UNIQUE INDEX IF NOT EXISTS ux_attempts_delivery_generation_number
    ON attempts (delivery_id, generation, attempt_number);
"""


def connect(path: str) -> sqlite3.Connection:
    """Open a connection with the pragmas the claim protocol relies on."""
    directory = os.path.dirname(os.path.abspath(path))
    if directory:
        os.makedirs(directory, exist_ok=True)
    conn = sqlite3.connect(
        path,
        timeout=10.0,
        isolation_level=None,  # autocommit; transactions are explicit
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=10000")
    return conn


def migrate(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)
    with write_txn(conn):
        conn.execute(
            "INSERT INTO schema_meta (key, value) VALUES ('version', ?) "
            "ON CONFLICT (key) DO UPDATE SET value = excluded.value",
            (str(SCHEMA_VERSION),),
        )


def _is_contention(exc: sqlite3.OperationalError) -> bool:
    message = str(exc).lower()
    return "locked" in message or "busy" in message


@contextlib.contextmanager
def write_txn(conn: sqlite3.Connection, *, attempts: int = 8) -> Iterator[sqlite3.Connection]:
    """Run a block as a serialized write transaction.

    `BEGIN IMMEDIATE` acquires the write lock up front, so a second writer
    queues on `busy_timeout` instead of failing halfway through a read-then-
    write. If it still times out -- many threads, long critical section -- we
    retry with jittered backoff rather than surfacing a spurious 500.
    """
    attempts = max(1, attempts)
    delay = 0.01
    for attempt in range(attempts):
        try:
            conn.execute("BEGIN IMMEDIATE")
            break
        except sqlite3.OperationalError as exc:
            if not _is_contention(exc):
                raise
            if attempt == attempts - 1:
                raise
            time.sleep(delay * (1.0 + random.random()))
            delay = min(delay * 2, 0.5)
    try:
        yield conn
    except BaseException:
        with contextlib.suppress(sqlite3.Error):
            conn.execute("ROLLBACK")
        raise
    else:
        try:
            conn.execute("COMMIT")
        except sqlite3.OperationalError:
            with contextlib.suppress(sqlite3.Error):
                conn.execute("ROLLBACK")
            raise
