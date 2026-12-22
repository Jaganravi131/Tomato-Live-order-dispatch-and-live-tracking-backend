import asyncio
import json

import pytest

from app.core.security import encode_jwt
from app.models.auth import Restaurant, Rider, User
from app.models.orders import Order
from app.services.tracking import eta_payload


@pytest.mark.asyncio
async def test_track_requires_authentication(test_db):
    async with test_db() as session:
        from fastapi import HTTPException

        from app.api.track import track_order

        with pytest.raises(HTTPException) as exc:
            await track_order("anything", token=None, credentials=None, session=session)
    assert exc.value.status_code == 401


def test_eta_payload_phases_are_deterministic():
    from datetime import UTC, datetime, timedelta

    now = datetime.now(UTC)
    created = now + timedelta(seconds=1)
    no_rider = eta_payload(
        status="READY",
        rider_position=None,
        rider_ewma_speed=None,
        restaurant=(12.9, 77.6),
        delivery=(13.0, 77.7),
        created_at=created,
        prep_minutes=10,
    )
    assert no_rider["phase"] == "no_rider"
    assert no_rider["eta_seconds"] >= 780

    assigned = eta_payload(
        status="READY",
        rider_position=(12.9, 77.6),
        rider_ewma_speed=20.0,
        restaurant=(12.91, 77.61),
        delivery=(13.0, 77.7),
        created_at=now,
        prep_minutes=10,
    )
    assert assigned["phase"] == "assigned_not_picked"
    assert assigned["eta_seconds"] > 0


class FakePubSub:
    async def subscribe(self, channel):
        self.channel = channel

    async def get_message(self, ignore_subscribe_messages=True):
        await asyncio.sleep(0.05)
        if getattr(self, "sent", False):
            return None
        self.sent = True
        return {
            "data": json.dumps(
                {
                    "event": "location",
                    "data": {
                        "rider_id": "rider-a",
                        "lat": 12.905,
                        "lng": 77.605,
                        "speed_kmh": 20,
                        "at": "2026-01-01T00:00:00+00:00",
                    },
                }
            )
        }

    async def unsubscribe(self, channel):
        return None

    async def aclose(self):
        return None


class FakeRedis:
    def pubsub(self):
        return FakePubSub()


@pytest.mark.asyncio
async def test_sse_snapshot_and_location(test_db, monkeypatch):
    async with test_db() as session:
        customer = User(
            email="sse-customer@example.com", password_hash="x", role="customer", name="Customer"
        )
        restaurant_user = User(
            email="sse-rest@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        rider_user = User(
            email="sse-rider@example.com", password_hash="x", role="rider", name="Rider"
        )
        session.add_all([customer, restaurant_user, rider_user])
        await session.flush()
        restaurant = Restaurant(
            user_id=restaurant_user.id, name="R", lat=12.9, lng=77.6, prep_minutes=10
        )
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
            idempotency_key="sse-order",
            assigned_rider_id=rider.id,
        )
        session.add(order)
        await session.commit()
        ids = customer.id, rider.id, order.id

    monkeypatch.setattr("app.redis.get_client", lambda: FakeRedis())

    token = encode_jwt(user_id=ids[0], role="customer", name="Customer")
    async with test_db() as session:
        from app.api.track import track_order

        response = await track_order(ids[2], token=token, credentials=None, session=session)
        chunks = []
        async with asyncio.timeout(10):
            async for chunk in response.body_iterator:
                chunks.append(chunk.decode() if isinstance(chunk, bytes) else chunk)
                if "event: location" in "".join(chunks):
                    break

    text = "".join(chunks)
    assert "event: snapshot" in text
    assert "event: location" in text
    assert '"phase"' in text
