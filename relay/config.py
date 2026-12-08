"""Runtime settings, read from the environment with safe defaults."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Mapping


def _int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name)
    if raw is None or raw == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:  # pragma: no cover - operator error
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc


def _float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = env.get(name)
    if raw is None or raw == "":
        return default
    try:
        return float(raw)
    except ValueError as exc:  # pragma: no cover - operator error
        raise ValueError(f"{name} must be a number, got {raw!r}") from exc


@dataclass(frozen=True, slots=True)
class Settings:
    """Everything tunable, in one place.

    Defaults are chosen so that `relay init && relay worker` works on a laptop
    with no configuration: short leases and a sub-second backoff base keep the
    retry path visible without waiting minutes.
    """

    db_path: str = "relay.db"
    api_token: str | None = None
    max_pending: int = 10_000
    lease_ms: int = 10_000
    batch_size: int = 8
    concurrency: int = 4
    poll_ms: int = 200
    max_attempts: int = 5
    backoff_base_ms: int = 500
    backoff_cap_ms: int = 60_000
    http_timeout_s: float = 10.0
    max_payload_bytes: int = 262_144

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "Settings":
        env = os.environ if env is None else env
        token = env.get("RELAY_API_TOKEN") or None
        return cls(
            db_path=env.get("RELAY_DB") or "relay.db",
            api_token=token,
            max_pending=_int(env, "RELAY_MAX_PENDING", 10_000),
            lease_ms=_int(env, "RELAY_LEASE_MS", 10_000),
            batch_size=_int(env, "RELAY_BATCH_SIZE", 8),
            concurrency=_int(env, "RELAY_CONCURRENCY", 4),
            poll_ms=_int(env, "RELAY_POLL_MS", 200),
            max_attempts=_int(env, "RELAY_MAX_ATTEMPTS", 5),
            backoff_base_ms=_int(env, "RELAY_BACKOFF_BASE_MS", 500),
            backoff_cap_ms=_int(env, "RELAY_BACKOFF_CAP_MS", 60_000),
            http_timeout_s=_float(env, "RELAY_HTTP_TIMEOUT_S", 10.0),
            max_payload_bytes=_int(env, "RELAY_MAX_PAYLOAD_BYTES", 262_144),
        )
