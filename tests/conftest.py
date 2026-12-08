from __future__ import annotations

import dataclasses
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from relay.config import Settings  # noqa: E402
from relay.store import Store  # noqa: E402


@pytest.fixture
def settings(tmp_path) -> Settings:
    """Fast timings: the retry path is exercised without making tests slow."""
    return Settings(
        db_path=str(tmp_path / "relay.db"),
        lease_ms=1_000,
        batch_size=8,
        concurrency=4,
        poll_ms=5,
        max_attempts=3,
        backoff_base_ms=10,
        backoff_cap_ms=50,
        http_timeout_s=2.0,
    )


@pytest.fixture
def store(settings) -> Store:
    store = Store.from_settings(settings)
    store.migrate()
    yield store
    store.close()


@pytest.fixture
def client(store, settings):
    from fastapi.testclient import TestClient

    from relay.api import create_app

    with TestClient(create_app(store, settings)) as test_client:
        yield test_client


def replace(settings: Settings, **changes) -> Settings:
    return dataclasses.replace(settings, **changes)
