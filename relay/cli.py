"""Command line entry point: init, endpoint, serve, worker, status, replay."""

from __future__ import annotations

import argparse
import dataclasses
import json
import logging
import os
import sys

from .config import Settings
from .models import is_http_url
from .store import NotFound, Store


def _store(settings: Settings, *, migrate: bool = False) -> Store:
    store = Store.from_settings(settings)
    if migrate:
        store.migrate()
    return store


def _cmd_init(args: argparse.Namespace, settings: Settings) -> int:
    store = _store(settings, migrate=True)
    store.close()
    print(f"initialised {settings.db_path}")
    return 0


def _cmd_endpoint(args: argparse.Namespace, settings: Settings) -> int:
    store = _store(settings, migrate=True)
    if args.list:
        for endpoint in store.list_endpoints():
            state = "active" if endpoint.active else "paused"
            print(f"{endpoint.id}  {state:6}  {endpoint.event_types:20}  {endpoint.url}")
        return 0
    if not args.url:
        print("either --url or --list is required", file=sys.stderr)
        return 2
    if not is_http_url(args.url):
        print(f"--url must be an absolute http(s) URL, got {args.url!r}", file=sys.stderr)
        return 2
    endpoint = store.create_endpoint(
        args.url, description=args.description, event_types=args.event_types
    )
    print(json.dumps(
        {
            "id": endpoint.id,
            "url": endpoint.url,
            "event_types": endpoint.event_types,
            "secret": store.endpoint_secret(endpoint.id),
        },
        indent=2,
    ))
    print("\nStore that secret now: it is not readable through the API again.", file=sys.stderr)
    return 0


def _cmd_serve(args: argparse.Namespace, settings: Settings) -> int:
    import uvicorn

    from .api import create_app

    store = _store(settings, migrate=True)
    app = create_app(store, settings)
    uvicorn.run(app, host=args.host, port=args.port, log_level=args.log_level)
    return 0


def _cmd_worker(args: argparse.Namespace, settings: Settings) -> int:
    import threading

    from .worker import Worker

    store = _store(settings, migrate=True)
    worker = Worker(store, settings, worker_id=args.worker_id)
    stop = threading.Event()
    try:
        worker.run_forever(stop)
    except KeyboardInterrupt:  # pragma: no cover - interactive
        stop.set()
    finally:
        worker.close()
        store.close()
    return 0


def _cmd_status(args: argparse.Namespace, settings: Settings) -> int:
    store = _store(settings)
    try:
        summary = store.summary()
    except Exception as exc:
        print(f"cannot read {settings.db_path}: {exc}", file=sys.stderr)
        return 1
    print(f"database        {settings.db_path}")
    print(f"pending         {summary.pending}")
    print(f"inflight        {summary.inflight}")
    print(f"delivered       {summary.delivered}")
    print(f"dead (DLQ)      {summary.dead}")
    print(f"paused          {summary.paused}  (not claimable until resumed)")
    print(f"backlog         {summary.backlog}")
    print(f"oldest pending  {summary.oldest_pending_age_ms} ms")
    print(f"attempts        {store.attempts_total()}")
    if args.dead:
        for delivery in store.dead_letters(limit=args.limit):
            print(f"  DLQ {delivery.id}  attempts={delivery.attempt_count}  {delivery.last_error}")
    return 0


def _cmd_replay(args: argparse.Namespace, settings: Settings) -> int:
    store = _store(settings)
    if args.delivery:
        try:
            store.get_delivery(args.delivery)
        except NotFound:
            print(f"no such delivery: {args.delivery}", file=sys.stderr)
            return 1
        ok = store.replay(args.delivery)
        print(f"{args.delivery}: {'re-queued' if ok else 'not replayable (only dead or delivered)'}")
        return 0 if ok else 1
    count = store.replay_dead(limit=args.limit)
    print(f"re-queued {count} dead delivery(ies)")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="relay", description="At-least-once webhook delivery")
    parser.add_argument("--db", dest="db_path", help="path to the SQLite database")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init", help="create the database").set_defaults(func=_cmd_init)

    endpoint = sub.add_parser("endpoint", help="register or list endpoints")
    endpoint.add_argument("--url")
    endpoint.add_argument("--description", default="")
    endpoint.add_argument("--event-types", default="*", help="CSV of event types, or *")
    endpoint.add_argument("--list", action="store_true")
    endpoint.set_defaults(func=_cmd_endpoint)

    serve = sub.add_parser("serve", help="run the HTTP API")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8080)
    serve.add_argument("--log-level", default="info")
    serve.set_defaults(func=_cmd_serve)

    worker = sub.add_parser("worker", help="run a delivery worker")
    worker.add_argument("--worker-id", default=None)
    worker.set_defaults(func=_cmd_worker)

    status = sub.add_parser("status", help="print queue counters")
    status.add_argument("--dead", action="store_true", help="also list dead letters")
    status.add_argument("--limit", type=int, default=20)
    status.set_defaults(func=_cmd_status)

    replay = sub.add_parser("replay", help="re-queue dead deliveries")
    replay.add_argument("--delivery", default=None)
    replay.add_argument("--limit", type=int, default=1000)
    replay.set_defaults(func=_cmd_replay)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=os.environ.get("RELAY_LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)-7s %(message)s",
    )
    settings = Settings.from_env()
    if args.db_path:
        settings = dataclasses.replace(settings, db_path=args.db_path)
    try:
        return args.func(args, settings)
    except KeyboardInterrupt:  # pragma: no cover - interactive
        return 130
