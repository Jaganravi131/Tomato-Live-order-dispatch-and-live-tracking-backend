import asyncio
import importlib.util
from pathlib import Path

import pytest
from httpx import ASGITransport
from sqlalchemy import select

from app.core.config import get_settings
from app.db import get_db
from app.main import create_app
from app.models.auth import Rider
from app.services.dispatch import run_worker_forever


def _load_simulator():
    path = Path(__file__).resolve().parent.parent / "scripts" / "simulate.py"
    spec = importlib.util.spec_from_file_location("simulate", path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


@pytest.mark.asyncio
async def test_simulator_smoke(file_db, monkeypatch):
    monkeypatch.setenv("EVAL_ENABLED", "true")
    monkeypatch.setenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
    get_settings.cache_clear()

    app = create_app()
    app.state.session_factory = file_db

    async def override_db():
        async with file_db() as session:
            yield session

    app.dependency_overrides[get_db] = override_db

    async def fake_nearest(client, lng, lat, radii=(3, 6, 10), exclude=(), capacity_limit=None):
        async with file_db() as session:
            riders = (await session.scalars(select(Rider))).all()
        return [rider.id for rider in riders if rider.id not in exclude]

    monkeypatch.setattr("app.services.locations.nearest_rider", fake_nearest)
    monkeypatch.setattr("app.redis.get_client", lambda: _NoRedis())

    simulate = _load_simulator()
    stop = asyncio.Event()
    worker = asyncio.create_task(run_worker_forever(stop, session_factory=file_db))
    try:
        result = await simulate.run_simulation(
            base_url="http://test",
            orders=4,
            riders=2,
            restaurants=1,
            capacity=2,
            accept_delay_max=0.5,
            ping_interval=0.1,
            poll_interval=0.05,
            order_timeout=20.0,
            assert_p95=False,
            transport=ASGITransport(app=app),
        )
    finally:
        stop.set()
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)

    assert result.orders == 4
    assert result.delivered == 4
    assert result.double_assignments == 0
    assert result.assignments == 4
    assert result.capacity_violations == 0

    async with file_db() as session:
        riders = (await session.scalars(select(Rider))).all()
        assert all(rider.active_load == 0 for rider in riders)


def test_accept_due_at_respects_minimum_and_expiry_window():
    simulate = _load_simulator()
    # Fast discovery still waits at least one second.
    due = simulate.accept_due_at(last_poll_at=100.0, discovered_at=101.0, delay=1.0)
    assert due == 102.0
    # A 25s delay anchored at the previous poll stays inside the 30s TTL.
    due = simulate.accept_due_at(last_poll_at=100.0, discovered_at=108.0, delay=25.0)
    assert due == 125.0
    assert due - 100.0 <= 25.0


class _NoRedis:
    async def get(self, key):
        return None

    async def incr(self, key):
        return 1

    async def publish(self, *args, **kwargs):
        return 0

    async def close(self):
        return None
