import time
from datetime import UTC, datetime, timedelta

import pytest

from app.models.auth import Rider, User
from app.services.locations import ewma_speed, nearest_rider, sweeper, write_behind_flush


class FakeRedis:
    def __init__(self):
        self.values = {}
        self.geo = {}

    async def geosearch(self, *args, **kwargs):
        return list(self.geo.keys())

    async def exists(self, key):
        return 1 if self.values.get(key) else 0

    async def zscore(self, key, member):
        return self.values.get(f"{key}:{member}", time.time())

    def pipeline(self, transaction=False):
        self_fake = self

        class _SyncPipeline:
            def __init__(self):
                self._ops = []

            def exists(self, key):
                self._ops.append(("exists", key))

            def zscore(self, key, member):
                self._ops.append(("zscore", key, member))

            def hgetall(self, key):
                self._ops.append(("hgetall", key))

            async def execute(self):
                results = []
                for op in self._ops:
                    if op[0] == "exists":
                        results.append(1 if self_fake.values.get(op[1]) else 0)
                    elif op[0] == "hgetall":
                        results.append(self_fake.values.get(op[1], {}))
                    else:
                        results.append(self_fake.values.get(f"{op[1]}:{op[2]}", time.time()))
                return results

        return _SyncPipeline()

    async def zrem(self, key, *members):
        for member in members:
            self.geo.pop(member, None)

    async def delete(self, *keys):
        for key in keys:
            self.values.pop(key, None)

    async def zrange(self, key, start, end):
        return self.values.get(key, [])

    async def hgetall(self, key):
        return self.values.get(key, {})


@pytest.mark.asyncio
async def test_nearest_excludes_stale_rider():
    client = FakeRedis()
    client.geo["rider-1"] = True
    client.values["rider:rider-1:alive"] = 1
    client.values["rider:rider-1:lastseen:rider-1"] = time.time() - 61
    assert await nearest_rider(client, 77.6, 12.9) == []


@pytest.mark.asyncio
async def test_nearest_returns_fresh_rider():
    client = FakeRedis()
    client.geo["rider-1"] = True
    client.values["rider:rider-1:alive"] = 1
    client.values["rider:rider-1:lastseen:rider-1"] = time.time()
    assert await nearest_rider(client, 77.6, 12.9) == ["rider-1"]


def test_app_session_factory_resolves_to_async_sessionmaker():
    from sqlalchemy.ext.asyncio import async_sessionmaker

    from app.db import get_session_factory
    from app.services.locations import resolve_session_maker

    maker = resolve_session_maker(get_session_factory)
    assert isinstance(maker, async_sessionmaker)


def test_redis_client_uses_url_scheme(monkeypatch):
    import app.redis as redis_module

    monkeypatch.setattr(
        redis_module,
        "get_settings",
        lambda: type("S", (), {"redis_url": "rediss://default:secret@host:6379"})(),
    )
    redis_module._client = None
    client = redis_module.get_client()
    assert client.connection_pool.connection_class.__name__ == "SSLConnection"


def test_ewma_speed_update():
    assert ewma_speed(20.0, 40.0) == 24.0
    assert ewma_speed(20.0, None) == 20.0


@pytest.mark.asyncio
async def test_sweeper_direct(test_db, monkeypatch):
    async with test_db() as session:
        user = User(email="stale@example.com", password_hash="x", role="rider", name="Stale Rider")
        session.add(user)
        await session.flush()
        rider = Rider(
            user_id=user.id,
            capacity=2,
            active_load=0,
            status="online",
            last_seen_at=datetime.now(UTC) - timedelta(seconds=61),
        )
        session.add(rider)
        await session.commit()
        rider_id = rider.id

    fake = FakeRedis()
    import app.redis as redis_module

    assert callable(redis_module.get_client)
    monkeypatch.setattr(redis_module, "get_client", lambda: fake)

    count = await sweeper(session_factory=test_db)
    assert count == 1

    async with test_db() as session:
        from sqlalchemy import select

        rider = await session.scalar(select(Rider).where(Rider.id == rider_id))
        assert rider.status == "offline"


@pytest.mark.asyncio
async def test_write_behind_direct(test_db, monkeypatch):
    async with test_db() as session:
        user = User(email="dirty@example.com", password_hash="x", role="rider", name="Dirty Rider")
        session.add(user)
        await session.flush()
        rider = Rider(
            user_id=user.id, capacity=2, active_load=0, status="offline", ewma_speed_kmh=20.0
        )
        session.add(rider)
        await session.commit()
        rider_id = rider.id

    fake = FakeRedis()
    fake.values["rider:dirty"] = [rider_id]
    fake.values[f"rider:{rider_id}:pos"] = {
        "lat": 12.9,
        "lng": 77.6,
        "speed": 30,
        "ts": time.time(),
    }

    import app.redis as redis_module

    monkeypatch.setattr(redis_module, "get_client", lambda: fake)

    count = await write_behind_flush(session_factory=test_db)
    assert count == 1

    async with test_db() as session:
        from sqlalchemy import select

        rider = await session.scalar(select(Rider).where(Rider.id == rider_id))
        assert rider.status == "online"
        assert rider.last_lat == 12.9
