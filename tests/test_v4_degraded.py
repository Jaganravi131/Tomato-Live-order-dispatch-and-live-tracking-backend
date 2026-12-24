"""Prove-first tests for V4 Redis-optional degraded mode."""

import asyncio
import logging
from datetime import UTC, datetime, timedelta

import pytest
from httpx import ASGITransport, AsyncClient
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import select

from app.core.security import encode_jwt
from app.db import get_db
from app.main import create_app
from app.models.auth import Restaurant, Rider, User
from app.models.orders import Job, Offer, Order
from app.services.dispatch import handle_dispatch
from app.services.locations import sweeper, write_behind_flush
from app.services.surge import compute_surge_multiplier


class DownRedis:
    async def zrem(self, *args, **kwargs):
        raise RedisConnectionError("max requests limit exceeded")

    async def delete(self, *args, **kwargs):
        raise RedisConnectionError("max requests limit exceeded")

    async def zrange(self, *args, **kwargs):
        raise RedisConnectionError("max requests limit exceeded")

    def pipeline(self, transaction=False):
        raise RedisConnectionError("max requests limit exceeded")

    async def get(self, *args, **kwargs):
        raise RedisConnectionError("max requests limit exceeded")

    async def publish(self, *args, **kwargs):
        raise RedisConnectionError("max requests limit exceeded")

    def pubsub(self):
        raise RedisConnectionError("max requests limit exceeded")

    def register_script(self, lua):
        raise RedisConnectionError("max requests limit exceeded")


@pytest.mark.asyncio
async def test_location_falls_back_to_postgres_when_redis_down(test_db, monkeypatch):
    app = create_app()

    async def override_db():
        async with test_db() as session:
            yield session

    app.dependency_overrides[get_db] = override_db

    async with test_db() as session:
        user = User(email="v4-rider@example.com", password_hash="x", role="rider", name="Rider")
        session.add(user)
        await session.flush()
        rider = Rider(
            user_id=user.id,
            capacity=2,
            active_load=0,
            status="offline",
            ewma_speed_kmh=20.0,
        )
        session.add(rider)
        await session.commit()
        rider_id = rider.id
        user_id = user.id

    monkeypatch.setattr("app.api.riders.get_client", lambda: DownRedis())
    monkeypatch.setattr("app.redis.get_client", lambda: DownRedis())
    monkeypatch.setattr("app.services.locations.get_session_factory", lambda: test_db)

    token = encode_jwt(user_id=user_id, role="rider", name="Rider", rid=rider_id)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            f"/api/riders/{rider_id}/location",
            headers={"Authorization": f"Bearer {token}"},
            json={"lat": 12.95, "lng": 77.65, "speed_kmh": 30},
        )

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["ok"] is True
    assert body["last_seen_at"]

    async with test_db() as session:
        stored = await session.scalar(select(Rider).where(Rider.id == rider_id))
        assert stored.status == "online"
        assert stored.last_lat == pytest.approx(12.95)
        assert stored.last_lng == pytest.approx(77.65)
        assert stored.last_seen_at is not None
        assert stored.ewma_speed_kmh == pytest.approx(22.0)


@pytest.mark.asyncio
async def test_sweeper_redis_down_marks_offline_expires_offers_and_redispatches(
    test_db, monkeypatch
):
    async with test_db() as session:
        rider_user = User(
            email="v4-offline-rider@example.com", password_hash="x", role="rider", name="Rider"
        )
        customer = User(
            email="v4-offline-customer@example.com", password_hash="x", role="customer", name="C"
        )
        rest_user = User(
            email="v4-offline-rest@example.com", password_hash="x", role="restaurant", name="R"
        )
        session.add_all([rider_user, customer, rest_user])
        await session.flush()
        restaurant = Restaurant(user_id=rest_user.id, name="R", lat=12.9, lng=77.6)
        rider = Rider(
            user_id=rider_user.id,
            capacity=2,
            active_load=0,
            status="online",
            last_seen_at=datetime.now(UTC) - timedelta(seconds=61),
            last_lat=12.9,
            last_lng=77.6,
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
            idempotency_key="v4-sweeper-order",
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
        rider_id, order_id = rider.id, order.id

    import app.redis as redis_module

    monkeypatch.setattr(redis_module, "get_client", lambda: DownRedis())

    count = await sweeper(session_factory=test_db)
    assert count == 1

    async with test_db() as session:
        rider = await session.scalar(select(Rider).where(Rider.id == rider_id))
        assert rider.status == "offline"
        offer = await session.scalar(select(Offer).where(Offer.order_id == order_id))
        assert offer.status == "expired"
        jobs = (
            await session.scalars(
                select(Job).where(Job.type == "dispatch", Job.status == "pending")
            )
        ).all()
        assert any(job.payload.get("order_id") == order_id for job in jobs)


@pytest.mark.asyncio
async def test_sse_redis_pubsub_down_polls_postgres_and_emits_status(file_db, monkeypatch):
    async with file_db() as session:
        customer = User(
            email="v4-sse-c@example.com", password_hash="x", role="customer", name="Customer"
        )
        rest_user = User(
            email="v4-sse-r@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        rider_user = User(
            email="v4-sse-d@example.com", password_hash="x", role="rider", name="Rider"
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
            idempotency_key="v4-sse-order",
            assigned_rider_id=rider.id,
        )
        session.add(order)
        await session.commit()
        customer_id, order_id = customer.id, order.id

    monkeypatch.setattr("app.redis.get_client", lambda: DownRedis())
    token = encode_jwt(user_id=customer_id, role="customer", name="Customer")
    from app.api.track import track_order

    async with file_db() as read_session:
        response = await track_order(order_id, token=token, credentials=None, session=read_session)
        iterator = response.body_iterator
        chunks: list[str] = []
        try:
            async with asyncio.timeout(3):
                while "event: snapshot" not in "".join(chunks):
                    chunk = await anext(iterator)
                    chunks.append(chunk.decode() if isinstance(chunk, bytes) else chunk)

            async with file_db() as write_session:
                row = await write_session.scalar(select(Order).where(Order.id == order_id))
                row.status = "PICKED_UP"
                await write_session.commit()

            async with asyncio.timeout(8):
                while "event: status" not in "".join(chunks):
                    chunk = await anext(iterator)
                    chunks.append(chunk.decode() if isinstance(chunk, bytes) else chunk)
        finally:
            await iterator.aclose()

    text = "".join(chunks)
    assert "event: snapshot" in text
    assert "event: status" in text
    status_line = next(line for line in text.splitlines() if line.startswith("event: status"))
    assert status_line == "event: status"
    assert "PICKED_UP" in text


class FlakyPubSub:
    async def subscribe(self, channel):
        self.channel = channel

    async def get_message(self, ignore_subscribe_messages=True):
        raise RedisConnectionError("connection lost mid-stream")

    async def unsubscribe(self, channel):
        return None

    async def aclose(self):
        return None


class FlakyPubSubRedis(DownRedis):
    def pubsub(self):
        return FlakyPubSub()


@pytest.mark.asyncio
async def test_sse_mid_stream_redis_error_switches_to_polling(file_db, monkeypatch, caplog):
    async with file_db() as session:
        customer = User(
            email="v4-flaky-c@example.com", password_hash="x", role="customer", name="Customer"
        )
        rest_user = User(
            email="v4-flaky-r@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        rider_user = User(
            email="v4-flaky-d@example.com", password_hash="x", role="rider", name="Rider"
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
            idempotency_key="v4-flaky-order",
            assigned_rider_id=rider.id,
        )
        session.add(order)
        await session.commit()
        customer_id, order_id = customer.id, order.id

    monkeypatch.setattr("app.redis.get_client", lambda: FlakyPubSubRedis())
    token = encode_jwt(user_id=customer_id, role="customer", name="Customer")
    from app.api.track import track_order

    with caplog.at_level(logging.WARNING, logger="tomato.track"):
        async with file_db() as read_session:
            response = await track_order(
                order_id, token=token, credentials=None, session=read_session
            )
            iterator = response.body_iterator
            chunks: list[str] = []
            try:
                async with asyncio.timeout(3):
                    while "event: snapshot" not in "".join(chunks):
                        chunk = await anext(iterator)
                        chunks.append(chunk.decode() if isinstance(chunk, bytes) else chunk)

                async with file_db() as write_session:
                    row = await write_session.scalar(select(Order).where(Order.id == order_id))
                    row.status = "PICKED_UP"
                    await write_session.commit()

                async with asyncio.timeout(8):
                    while "event: status" not in "".join(chunks):
                        chunk = await anext(iterator)
                        chunks.append(chunk.decode() if isinstance(chunk, bytes) else chunk)
            finally:
                await iterator.aclose()

    text = "".join(chunks)
    assert "event: status" in text
    assert "PICKED_UP" in text
    track_warnings = [
        record
        for record in caplog.records
        if record.name == "tomato.track" and record.levelno == logging.WARNING
    ]
    assert len(track_warnings) == 1
    assert track_warnings[0].exc_info is None


@pytest.mark.asyncio
async def test_write_behind_redis_down_warns_once_without_traceback(test_db, monkeypatch, caplog):
    import app.services.locations as locations_module

    monkeypatch.setattr("app.redis.get_client", lambda: DownRedis())
    locations_module._warn_times.clear()
    with caplog.at_level(logging.WARNING, logger="tomato.locations"):
        assert await write_behind_flush(session_factory=test_db) == 0
        assert await write_behind_flush(session_factory=test_db) == 0

    warnings = [
        record
        for record in caplog.records
        if record.name == "tomato.locations" and record.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    assert warnings[0].exc_info is None


@pytest.mark.asyncio
async def test_dispatch_and_surge_warnings_are_rate_limited(test_db, monkeypatch, caplog):
    import app.services.dispatch as dispatch_module
    import app.services.surge as surge_module

    async with test_db() as session:
        customer = User(
            email="v4-log-c@example.com", password_hash="x", role="customer", name="Customer"
        )
        rest_user = User(
            email="v4-log-r@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        rider_user = User(
            email="v4-log-d@example.com", password_hash="x", role="rider", name="Rider"
        )
        session.add_all([customer, rest_user, rider_user])
        await session.flush()
        restaurant = Restaurant(user_id=rest_user.id, name="R", lat=12.9, lng=77.6, prep_minutes=10)
        rider = Rider(
            user_id=rider_user.id,
            capacity=4,
            active_load=0,
            status="online",
            last_lat=12.905,
            last_lng=77.605,
            last_seen_at=datetime.now(UTC),
        )
        session.add_all([restaurant, rider])
        await session.flush()
        orders = [
            Order(
                customer_id=customer.id,
                restaurant_id=restaurant.id,
                delivery_lat=13.0,
                delivery_lng=77.7,
                status="READY",
                total=100,
                payment_status="succeeded",
                idempotency_key=f"v4-log-order-{index}",
            )
            for index in range(2)
        ]
        session.add_all(orders)
        await session.flush()
        jobs = [
            Job(
                type="dispatch",
                payload={
                    "order_id": order.id,
                    "radius_idx": 0,
                    "exclude": [],
                    "attempts": 0,
                },
                run_at=datetime.now(UTC),
            )
            for order in orders
        ]
        session.add_all(jobs)
        await session.commit()
        job_ids = [job.id for job in jobs]

    monkeypatch.setattr("app.redis.get_client", lambda: DownRedis())
    dispatch_module._warn_times.clear()
    surge_module._warn_time = None
    with caplog.at_level(logging.WARNING, logger="tomato.dispatch"):
        for job_id in job_ids:
            async with test_db() as session:
                job = await session.scalar(select(Job).where(Job.id == job_id))
                await handle_dispatch(job, session)

    dispatch_warnings = [
        record
        for record in caplog.records
        if record.name == "tomato.dispatch" and record.levelno == logging.WARNING
    ]
    assert len(dispatch_warnings) == 1
    assert dispatch_warnings[0].exc_info is None

    async with test_db() as session:
        restaurant = await session.scalar(select(Restaurant))
        caplog.clear()
        surge_module._warn_time = None
        with caplog.at_level(logging.WARNING, logger="tomato.surge"):
            await compute_surge_multiplier(session, restaurant, {"rider-x": 0}, DownRedis())
            await compute_surge_multiplier(session, restaurant, {"rider-x": 0}, DownRedis())
    surge_warnings = [
        record
        for record in caplog.records
        if record.name == "tomato.surge" and record.levelno == logging.WARNING
    ]
    assert len(surge_warnings) == 1
    assert surge_warnings[0].exc_info is None
