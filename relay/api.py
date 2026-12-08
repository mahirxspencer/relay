"""HTTP API.

Enqueue is `POST /v1/events`. It fans out to every active endpoint that
subscribes to the event type, or to the endpoints named in `endpoint_ids`, and
returns `202` with one delivery id per target. Repeating the request with the
same `idempotency_key` returns the original event and creates nothing.
"""

from __future__ import annotations

import hmac
from dataclasses import asdict
from typing import Annotated, Any

from fastapi import Depends, FastAPI, Header, HTTPException, Response
from pydantic import BaseModel, Field, field_validator

from . import __version__, metrics
from .config import Settings
from .models import is_http_url
from .store import (
    IdempotencyConflict,
    NoSubscribers,
    NotFound,
    QueueFull,
    Store,
    canonical_json,
)


class EndpointIn(BaseModel):
    url: str = Field(max_length=2048)
    description: str = Field(default="", max_length=200)
    event_types: str = Field(default="*", max_length=500)

    @field_validator("url")
    @classmethod
    def _valid_url(cls, value: str) -> str:
        if not is_http_url(value):
            raise ValueError("url must be an absolute http(s) URL")
        return value


class EndpointPatch(BaseModel):
    active: bool


class EventIn(BaseModel):
    event_type: str = Field(min_length=1, max_length=128)
    payload: Any
    endpoint_ids: list[str] | None = None
    idempotency_key: str | None = Field(default=None, max_length=255)


def _bearer_auth(settings: Settings):
    expected = settings.api_token

    def dependency(authorization: Annotated[str | None, Header()] = None) -> None:
        if expected is None:
            return
        scheme, _, token = (authorization or "").partition(" ")
        if scheme.lower() != "bearer" or not token or not hmac.compare_digest(token, expected):
            raise HTTPException(
                status_code=401,
                detail="invalid or missing bearer token",
                headers={"WWW-Authenticate": "Bearer"},
            )

    return dependency


def create_app(store: Store, settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    auth = Depends(_bearer_auth(settings))

    app = FastAPI(
        title="Relay",
        version=__version__,
        summary="At-least-once webhook delivery with idempotent enqueue.",
    )

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok", "version": __version__}

    @app.get("/metrics")
    def prometheus_metrics() -> Response:
        return Response(content=metrics.render(store), media_type=metrics.CONTENT_TYPE)

    # -- endpoints ---------------------------------------------------------

    @app.post("/v1/endpoints", status_code=201, dependencies=[auth])
    def create_endpoint(body: EndpointIn) -> dict[str, Any]:
        endpoint = store.create_endpoint(
            body.url, description=body.description, event_types=body.event_types
        )
        payload = asdict(endpoint)
        # The secret is shown exactly once, at creation. There is no read path.
        payload["secret"] = store.endpoint_secret(endpoint.id)
        return payload

    @app.get("/v1/endpoints", dependencies=[auth])
    def list_endpoints() -> dict[str, Any]:
        return {"endpoints": [asdict(endpoint) for endpoint in store.list_endpoints()]}

    @app.patch("/v1/endpoints/{endpoint_id}", dependencies=[auth])
    def patch_endpoint(endpoint_id: str, body: EndpointPatch) -> dict[str, Any]:
        try:
            found = store.set_endpoint_active(endpoint_id, body.active)
        except NotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        if not found:
            raise HTTPException(status_code=404, detail=f"endpoint {endpoint_id} not found")
        return asdict(store.get_endpoint(endpoint_id))

    # -- events ------------------------------------------------------------

    @app.post("/v1/events", status_code=202, dependencies=[auth])
    def create_event(body: EventIn) -> dict[str, Any]:
        encoded = canonical_json(body.payload).encode("utf-8")
        if len(encoded) > settings.max_payload_bytes:
            raise HTTPException(
                status_code=413,
                detail=f"payload is {len(encoded)} bytes; limit is {settings.max_payload_bytes}",
            )
        try:
            result = store.enqueue(
                body.event_type,
                body.payload,
                endpoint_ids=body.endpoint_ids,
                idempotency_key=body.idempotency_key,
            )
        except IdempotencyConflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except NoSubscribers as exc:
            # The route exists; the state does not allow it right now.
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except QueueFull as exc:
            raise HTTPException(
                status_code=429,
                detail=str(exc),
                headers={"Retry-After": "1"},
            ) from exc
        except NotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return {
            "event_id": result.event_id,
            "created": result.created,
            "targets": result.targets,
            "delivery_ids": list(result.delivery_ids),
        }

    @app.get("/v1/events/{event_id}", dependencies=[auth])
    def get_event(event_id: str) -> dict[str, Any]:
        try:
            event = store.get_event(event_id)
        except NotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return {
            "event": asdict(event),
            "deliveries": [asdict(delivery) for delivery in store.list_deliveries(event_id)],
        }

    # -- deliveries --------------------------------------------------------

    @app.get("/v1/deliveries/{delivery_id}", dependencies=[auth])
    def get_delivery(delivery_id: str) -> dict[str, Any]:
        try:
            delivery = store.get_delivery(delivery_id)
        except NotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return {
            "delivery": asdict(delivery),
            "attempts": store.list_attempts(delivery_id),
        }

    @app.post("/v1/deliveries/{delivery_id}/replay", dependencies=[auth])
    def replay_delivery(delivery_id: str) -> dict[str, Any]:
        try:
            store.get_delivery(delivery_id)
        except NotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        if not store.replay(delivery_id):
            raise HTTPException(
                status_code=409,
                detail="only a dead or already-delivered delivery can be replayed",
            )
        return {"delivery_id": delivery_id, "replayed": True}

    @app.get("/v1/stats", dependencies=[auth])
    def stats() -> dict[str, Any]:
        summary = store.summary()
        return {
            **asdict(summary),
            "backlog": summary.backlog,
            "attempts_total": store.attempts_total(),
        }

    return app
