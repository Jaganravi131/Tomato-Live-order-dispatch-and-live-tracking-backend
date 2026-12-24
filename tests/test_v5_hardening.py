"""Prove-first tests for V5 hardening (#1 SSE session release, #4 accept SSE, #5 sweeper notify)."""

import asyncio
import json
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select

from app.core.security import encode_jwt
from app.models.auth import Restaurant, Rider, User
from app.models.orders import Job, Offer, Order
from app.services.dispatch import accept_offer, handle_dispatch
from app.services.locations import sweeper


class _RecordingPubSub:
    async def subscribe(self, channel):
        self.channel = channel

    async def get_message(self, ignore_subscribe_messages=True):
        await asyncio.sleep(0.05)
        return None

    async def unsubscribe(self, channel):
        return None

    async def aclose(self):
        return None


class _RecordingRedis:
    def __init__(self):
        self.published: list[tuple[str, dict]] = []
        self.values: dict[str, str] = {}

    def pubsub(self):
        return _RecordingPubSub()

    async def get(self, key):
        return self.values.get(key)

    async def setex(self, key, ttl, value):
        self.values[key] = str(value)

    async def incr(self, key):
        self.values[key] = str(int(self.values.get(key, 0)) + 1)
        return int(self.values[key])

    async def incrby(self, key, amount):
        self.values[key] = str(int(self.values.get(key, 0)) + int(amount))
        return int(self.values[key])

    async def publish(self, channel, message):
        self.published.append((channel, json.loads(message)))
        return 1

    async def zrem(self, *args, **kwargs):
        return 0

    async def delete(self, *args, **kwargs):
        return 0


class _SessionCloseSpy:
    def __init__(self, inner):
        self._inner = inner
        self.closed = False

    @property
    def bind(self):
        return self._inner.bind

    async def scalar(self, *args, **kwargs):
        assert not self.closed, "session used after close"
        return await self._inner.scalar(*args, **kwargs)

    async def execute(self, *args, **kwargs):
        assert not self.closed, "session used after close"
        return await self._inner.execute(*args, **kwargs)

    async def close(self):
        self.closed = True
        await self._inner.close()


@pytest.mark.asyncio
async def test_sse_releases_db_session_before_streaming(test_db, monkeypatch):
    async with test_db() as session:
        customer = User(
            email="v5-sse-c@example.com", password_hash="x", role="customer", name="Customer"
        )
        rest_user = User(
            email="v5-sse-r@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        rider_user = User(
            email="v5-sse-d@example.com", password_hash="x", role="rider", name="Rider"
        )
        session.add_all([customer, rest_user, rider_user])
        await session.flush()
        restaurant = Restaurant(user_id=rest_user.id, name="R", lat=12.9, lng=77.6, prep_minutes=10)
        rider = Rider(
            user_id=rider_user.id,
            capacity=2,
            active_load=1,
            status="online",
            last_lat=12.905,
            last_lng=77.605,
            ewma_speed_kmh=20,
        )
        session.add_all([restaurant, rider])
        await session.flush()
        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=13.0,
            delivery_lng=77.7,
            status="READY",
            total=100,
            payment_status="succeeded",
            idempotency_key="v5-sse-order",
            assigned_rider_id=rider.id,
        )
        session.add(order)
        await session.commit()
        customer_id, order_id = customer.id, order.id

    monkeypatch.setattr("app.redis.get_client", lambda: _RecordingRedis())
    token = encode_jwt(user_id=customer_id, role="customer", name="Customer")

    from app.api.track import track_order

    async with test_db() as raw_session:
        spy = _SessionCloseSpy(raw_session)
        response = await track_order(order_id, token=token, credentials=None, session=spy)
        assert spy.closed is True, "DB session must be closed before returning StreamingResponse"

        iterator = response.body_iterator
        try:
            async with asyncio.timeout(3):
                chunks = []
                while "event: snapshot" not in "".join(chunks):
                    chunk = await anext(iterator)
                    chunks.append(chunk.decode() if isinstance(chunk, bytes) else chunk)
        finally:
            await iterator.aclose()

    assert "event: snapshot" in "".join(chunks)


@pytest.mark.asyncio
async def test_accept_offer_emits_status_and_eta_events(file_db, monkeypatch):
    async with file_db() as session:
        customer = User(
            email="v5-acc-c@example.com", password_hash="x", role="customer", name="Customer"
        )
        rest_user = User(
            email="v5-acc-r@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        rider_user = User(
            email="v5-acc-d@example.com", password_hash="x", role="rider", name="Rider"
        )
        session.add_all([customer, rest_user, rider_user])
        await session.flush()
        restaurant = Restaurant(user_id=rest_user.id, name="R", lat=12.9, lng=77.6, prep_minutes=10)
        rider = Rider(
            user_id=rider_user.id,
            capacity=2,
            active_load=0,
            status="online",
            last_lat=12.905,
            last_lng=77.605,
            ewma_speed_kmh=20.0,
        )
        session.add_all([restaurant, rider])
        await session.flush()
        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=12.92,
            delivery_lng=77.62,
            status="READY",
            total=100,
            payment_status="succeeded",
            idempotency_key="v5-acc-single",
        )
        session.add(order)
        await session.flush()
        offer = Offer(
            order_id=order.id,
            rider_id=rider.id,
            status="pending",
            expires_at=datetime.now(UTC) + timedelta(seconds=30),
        )
        session.add(offer)
        await session.commit()
        rider_id, offer_id, order_id = rider.id, offer.id, order.id

    fake_redis = _RecordingRedis()
    monkeypatch.setattr("app.redis.get_client", lambda: fake_redis)

    result = await accept_offer(rider_id, offer_id, session_factory=file_db)
    assert result["ok"] is True

    channel = f"order:{order_id}:chan"
    events = [
        (payload["event"], payload["data"]) for ch, payload in fake_redis.published if ch == channel
    ]
    event_names = [name for name, _ in events]
    assert "status" in event_names
    assert "eta" in event_names
    status_data = dict(events)["status"]
    eta_data = dict(events)["eta"]
    assert status_data["status"] == "READY"
    assert status_data["actor_role"] == "rider"
    assert eta_data["phase"] == "assigned_not_picked"


@pytest.mark.asyncio
async def test_accept_batched_offer_emits_events_for_both_orders(file_db, monkeypatch):
    now = datetime.now(UTC)
    async with file_db() as session:
        customer = User(
            email="v5-bacc-c@example.com", password_hash="x", role="customer", name="Customer"
        )
        rest_user = User(
            email="v5-bacc-r@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        rider_user = User(
            email="v5-bacc-d@example.com", password_hash="x", role="rider", name="Rider"
        )
        session.add_all([customer, rest_user, rider_user])
        await session.flush()
        restaurant = Restaurant(user_id=rest_user.id, name="R", lat=12.9, lng=77.6, prep_minutes=10)
        rider = Rider(
            user_id=rider_user.id,
            capacity=2,
            active_load=0,
            status="online",
            last_seen_at=now,
            last_lat=12.905,
            last_lng=77.605,
            ewma_speed_kmh=20.0,
        )
        session.add_all([restaurant, rider])
        await session.flush()
        order_a = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=12.92,
            delivery_lng=77.62,
            status="READY",
            total=100,
            payment_status="succeeded",
            idempotency_key="v5-bacc-a",
        )
        order_b = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=12.925,
            delivery_lng=77.625,
            status="READY",
            total=200,
            payment_status="succeeded",
            idempotency_key="v5-bacc-b",
        )
        session.add_all([order_a, order_b])
        await session.flush()
        job_a = Job(
            type="dispatch",
            payload={"order_id": order_a.id, "radius_idx": 0, "exclude": [], "attempts": 0},
            run_at=now,
        )
        job_b = Job(
            type="dispatch",
            payload={"order_id": order_b.id, "radius_idx": 0, "exclude": [], "attempts": 0},
            run_at=now,
        )
        session.add_all([job_a, job_b])
        await session.commit()
        rider_id, order_a_id, order_b_id, job_a_id = rider.id, order_a.id, order_b.id, job_a.id

    fake_redis = _RecordingRedis()

    async def fake_nearest(client, lng, lat, radii=(3, 6, 10), exclude=(), capacity_limit=None):
        return [rider_id]

    monkeypatch.setattr("app.services.locations.nearest_rider", fake_nearest)
    monkeypatch.setattr("app.redis.get_client", lambda: fake_redis)

    async with file_db() as session:
        job = await session.scalar(select(Job).where(Job.id == job_a_id))
        assert await handle_dispatch(job, session) is True

    async with file_db() as session:
        offer_a = await session.scalar(select(Offer).where(Offer.order_id == order_a_id))
        offer_a_id, offer_b_id = offer_a.id, offer_a.batch_with
        assert offer_b_id is not None

    await accept_offer(rider_id, offer_a_id, session_factory=file_db)
    for oid in (order_a_id, order_b_id):
        channel = f"order:{oid}:chan"
        names = [payload["event"] for ch, payload in fake_redis.published if ch == channel]
        assert "status" in names
        assert "eta" in names

    published_count = len(fake_redis.published)
    # Idempotent sibling ack must not re-publish duplicate status/eta events.
    await accept_offer(rider_id, offer_b_id, session_factory=file_db)
    assert len(fake_redis.published) == published_count


@pytest.mark.asyncio
async def test_sweeper_emits_pg_notify_on_postgresql_and_skips_when_idle(test_db, monkeypatch):
    from sqlalchemy.ext.asyncio import async_sessionmaker

    async with test_db() as session:
        customer = User(
            email="v5-sw-c@example.com", password_hash="x", role="customer", name="Customer"
        )
        rest_user = User(
            email="v5-sw-r@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        rider_user = User(
            email="v5-sw-d@example.com", password_hash="x", role="rider", name="Rider"
        )
        idle_user = User(
            email="v5-sw-idle@example.com", password_hash="x", role="rider", name="Idle"
        )
        session.add_all([customer, rest_user, rider_user, idle_user])
        await session.flush()
        restaurant = Restaurant(user_id=rest_user.id, name="R", lat=12.9, lng=77.6)
        stale_at = datetime.now(UTC) - timedelta(seconds=61)
        rider = Rider(
            user_id=rider_user.id,
            capacity=2,
            active_load=0,
            status="online",
            last_seen_at=stale_at,
            last_lat=12.9,
            last_lng=77.6,
        )
        idle_rider = Rider(
            user_id=idle_user.id,
            capacity=2,
            active_load=0,
            status="online",
            last_seen_at=stale_at,
            last_lat=12.9,
            last_lng=77.6,
        )
        session.add_all([restaurant, rider, idle_rider])
        await session.flush()
        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=13.0,
            delivery_lng=77.7,
            status="READY",
            total=100,
            payment_status="succeeded",
            idempotency_key="v5-sw-order",
        )
        session.add(order)
        await session.flush()
        offer = Offer(
            order_id=order.id,
            rider_id=rider.id,
            status="pending",
            expires_at=datetime.now(UTC) + timedelta(seconds=30),
        )
        session.add(offer)
        await session.commit()
        order_id, offer_id, idle_rider_id = order.id, offer.id, idle_rider.id

    executed_sql: list[str] = []

    class _PgDialect:
        name = "postgresql"

    class _PgBind:
        dialect = _PgDialect()

    class _PgSessionSpy:
        def __init__(self, inner):
            self._inner = inner

        @property
        def bind(self):
            return _PgBind()

        async def scalars(self, *args, **kwargs):
            return await self._inner.scalars(*args, **kwargs)

        async def scalar(self, *args, **kwargs):
            return await self._inner.scalar(*args, **kwargs)

        async def execute(self, statement, *args, **kwargs):
            sql = str(statement)
            executed_sql.append(sql)
            if "pg_notify" in sql:
                return None
            return await self._inner.execute(statement, *args, **kwargs)

        def add(self, obj):
            self._inner.add(obj)

        async def commit(self):
            await self._inner.commit()

        async def __aenter__(self):
            await self._inner.__aenter__()
            return self

        async def __aexit__(self, *args):
            return await self._inner.__aexit__(*args)

    class _FakeMaker(async_sessionmaker):
        def __call__(self):
            return _PgSessionSpy(test_db())

    monkeypatch.setattr("app.redis.get_client", lambda: _RecordingRedis())
    assert await sweeper(session_factory=_FakeMaker()) == 2
    assert any("pg_notify('dispatch_jobs'" in sql for sql in executed_sql)

    async with test_db() as session:
        stored_offer = await session.scalar(select(Offer).where(Offer.id == offer_id))
        assert stored_offer.status == "expired"
        jobs = (await session.scalars(select(Job).where(Job.type == "dispatch"))).all()
        assert [job.payload["order_id"] for job in jobs] == [order_id]

    # Mark idle rider online+stale again with NO pending offers -> no pg_notify.
    executed_sql.clear()
    async with test_db() as session:
        r = await session.scalar(select(Rider).where(Rider.id == idle_rider_id))
        r.status = "online"
        r.last_seen_at = datetime.now(UTC) - timedelta(seconds=61)
        await session.commit()

    assert await sweeper(session_factory=_FakeMaker()) == 1
    assert not any("pg_notify" in sql for sql in executed_sql)
