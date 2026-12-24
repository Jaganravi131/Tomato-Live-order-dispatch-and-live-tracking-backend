"""Prove-first regression test for V6 SSE heartbeat timing in the pub/sub branch."""

import asyncio
import time

import pytest

from app.api.track import track_order
from app.core.security import encode_jwt
from app.models.auth import Restaurant, Rider, User
from app.models.orders import Order


class _ImmediateEmptyPubSub:
    async def subscribe(self, channel):
        self.channel = channel

    async def get_message(self, ignore_subscribe_messages=True):
        return None

    async def unsubscribe(self, channel):
        return None

    async def aclose(self):
        return None


class _ImmediateEmptyRedis:
    def pubsub(self):
        return _ImmediateEmptyPubSub()


@pytest.mark.asyncio
async def test_sse_pubsub_heartbeat_does_not_spin_or_flood_pings(test_db, monkeypatch):
    async with test_db() as session:
        customer = User(
            email="v6-hb-c@example.com", password_hash="x", role="customer", name="Customer"
        )
        rest_user = User(
            email="v6-hb-r@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        rider_user = User(
            email="v6-hb-d@example.com", password_hash="x", role="rider", name="Rider"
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
            idempotency_key="v6-hb-order",
            assigned_rider_id=rider.id,
        )
        session.add(order)
        await session.commit()
        customer_id, order_id = customer.id, order.id

    monkeypatch.setattr("app.redis.get_client", lambda: _ImmediateEmptyRedis())
    token = encode_jwt(user_id=customer_id, role="customer", name="Customer")

    async with test_db() as session:
        response = await track_order(order_id, token=token, credentials=None, session=session)

    chunks: list[str] = []
    stream_iter = response.body_iterator.__aiter__()
    deadline = time.monotonic() + 2.0
    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            chunk = await asyncio.wait_for(stream_iter.__anext__(), timeout=remaining)
            if isinstance(chunk, bytes):
                chunk = chunk.decode("utf-8")
            chunks.append(chunk)
    except TimeoutError:
        pass
    finally:
        await stream_iter.aclose()

    event_lines = [
        line for chunk in chunks for line in chunk.splitlines() if line.startswith("event:")
    ]
    assert event_lines, "expected initial snapshot SSE event"
    assert event_lines[0] == "event: snapshot"

    ping_count = sum(
        1 for chunk in chunks for line in chunk.splitlines() if line.strip() == ": ping"
    )
    assert ping_count <= 2, f"expected <= 2 ': ping' heartbeats in 2s, got {ping_count}"
