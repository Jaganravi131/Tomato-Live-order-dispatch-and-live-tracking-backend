"""Prove-first tests for S8b surge-aware candidate ordering."""

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select

from app.models.auth import Restaurant, Rider, User
from app.models.orders import Job, Offer, Order
from app.services.dispatch import handle_dispatch


def _geohash_encode(lat: float, lng: float, precision: int = 5) -> str:
    from app.services.surge import geohash_encode

    return geohash_encode(lat, lng, precision)


class SurgeRedis:
    def __init__(self):
        self.values: dict[str, str] = {}
        self.ttls: dict[str, int] = {}

    async def get(self, key):
        return self.values.get(key)

    async def setex(self, key, ttl, value):
        self.values[key] = str(value)
        self.ttls[key] = int(ttl)

    async def incr(self, key):
        self.values[key] = str(int(self.values.get(key, 0)) + 1)
        return int(self.values[key])


async def _seed_dispatch_scenario(test_db, *, busy_load: int = 1):
    async with test_db() as session:
        customer = User(
            email="surge-c@example.com", password_hash="x", role="customer", name="Customer"
        )
        rest_user = User(
            email="surge-r@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        busy_user = User(
            email="surge-busy@example.com", password_hash="x", role="rider", name="Busy"
        )
        idle_user = User(
            email="surge-idle@example.com", password_hash="x", role="rider", name="Idle"
        )
        session.add_all([customer, rest_user, busy_user, idle_user])
        await session.flush()
        restaurant = Restaurant(user_id=rest_user.id, name="R", lat=12.9, lng=77.6, prep_minutes=10)
        now = datetime.now(UTC)
        # Busy rider is nearer (~0.89 km); idle rider is farther (~1.44 km).
        busy = Rider(
            user_id=busy_user.id,
            capacity=2,
            active_load=busy_load,
            status="online",
            last_seen_at=now,
            last_lat=12.908,
            last_lng=77.6,
        )
        idle = Rider(
            user_id=idle_user.id,
            capacity=2,
            active_load=0,
            status="online",
            last_seen_at=now,
            last_lat=12.913,
            last_lng=77.6,
        )
        session.add_all([restaurant, busy, idle])
        await session.flush()
        orders = []
        for index in range(4):
            order = Order(
                customer_id=customer.id,
                restaurant_id=restaurant.id,
                delivery_lat=12.9,
                delivery_lng=77.6,
                status="READY",
                total=100,
                payment_status="succeeded",
                idempotency_key=f"surge-order-{index}",
            )
            session.add(order)
            orders.append(order)
        await session.flush()
        job = Job(
            type="dispatch",
            payload={
                "order_id": orders[0].id,
                "radius_idx": 0,
                "exclude": [],
                "attempts": 0,
                "first_attempt_at": now.isoformat(),
            },
            run_at=now,
        )
        session.add(job)
        await session.commit()
        return {
            "order_id": orders[0].id,
            "job_id": job.id,
            "busy_id": busy.id,
            "idle_id": idle.id,
            "restaurant_lat": 12.9,
            "restaurant_lng": 77.6,
        }


@pytest.mark.asyncio
async def test_surge_biases_idle_rider_ahead_of_nearer_busy_rider(test_db, monkeypatch):
    ids = await _seed_dispatch_scenario(test_db)
    fake = SurgeRedis()

    async def fake_nearest(client, lng, lat, radii=(3, 6, 10), exclude=(), capacity_limit=None):
        return [ids["busy_id"], ids["idle_id"]]

    monkeypatch.setattr("app.services.locations.nearest_rider", fake_nearest)
    monkeypatch.setattr("app.redis.get_client", lambda: fake)

    async with test_db() as session:
        job = await session.scalar(select(Job).where(Job.id == ids["job_id"]))
        assert await handle_dispatch(job, session) is True

    async with test_db() as session:
        offer = await session.scalar(select(Offer).where(Offer.order_id == ids["order_id"]))
        assert offer is not None
        assert offer.rider_id == ids["idle_id"]

    cell = _geohash_encode(ids["restaurant_lat"], ids["restaurant_lng"], 5)
    key = f"surge:{cell}"
    assert key in fake.values
    assert float(fake.values[key]) == pytest.approx(2.0)
    assert 0 < fake.ttls[key] <= 120


def test_geohash_encode_matches_reference_vector():
    assert _geohash_encode(57.64911, 10.40744, precision=11) == "u4pruydqqvj"
    assert len(_geohash_encode(12.9, 77.6, 5)) == 5


def test_no_surge_multiplier_is_one_and_preserves_nearest_order():
    from app.services.surge import order_candidates_by_surge, surge_multiplier

    assert surge_multiplier(0, 3) == 1.0
    candidates = ["near-busy", "mid-idle", "far-idle"]
    distances = {"near-busy": 500.0, "mid-idle": 1200.0, "far-idle": 2500.0}
    ordered = order_candidates_by_surge(
        candidates,
        distances,
        idle_ids={"mid-idle", "far-idle"},
        multiplier=1.0,
    )
    assert ordered == candidates


def test_surge_multiplier_clips_at_two_and_handles_zero_idle():
    from app.services.surge import surge_multiplier

    assert surge_multiplier(1, 2) == pytest.approx(1.5)
    assert surge_multiplier(5, 1) == 2.0
    assert surge_multiplier(5, 0) == 2.0
    assert surge_multiplier(0, 0) == 1.0


@pytest.mark.asyncio
async def test_zero_idle_no_offer_path_does_not_crash(test_db, monkeypatch):
    async with test_db() as session:
        customer = User(
            email="surge-nocust@example.com", password_hash="x", role="customer", name="Customer"
        )
        rest_user = User(
            email="surge-norest@example.com",
            password_hash="x",
            role="restaurant",
            name="Restaurant",
        )
        session.add_all([customer, rest_user])
        await session.flush()
        restaurant = Restaurant(
            user_id=rest_user.id, name="NoRiderRest", lat=12.95, lng=77.65, prep_minutes=10
        )
        now = datetime.now(UTC)
        session.add(restaurant)
        await session.flush()
        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=12.95,
            delivery_lng=77.65,
            status="READY",
            total=100,
            payment_status="succeeded",
            idempotency_key="surge-no-riders",
        )
        session.add(order)
        await session.flush()
        job = Job(
            type="dispatch",
            payload={
                "order_id": order.id,
                "radius_idx": 0,
                "exclude": [],
                "attempts": 0,
                "first_attempt_at": (now - timedelta(seconds=1)).isoformat(),
            },
            run_at=now,
        )
        session.add(job)
        await session.commit()
        order_id = order.id
        job_id = job.id

    fake = SurgeRedis()

    async def fake_nearest(*args, **kwargs):
        return []

    monkeypatch.setattr("app.services.locations.nearest_rider", fake_nearest)
    monkeypatch.setattr("app.redis.get_client", lambda: fake)

    async with test_db() as session:
        job = await session.scalar(select(Job).where(Job.id == job_id))
        assert await handle_dispatch(job, session) is True

    async with test_db() as session:
        offers = (await session.scalars(select(Offer).where(Offer.order_id == order_id))).all()
        assert offers == []
        job = await session.scalar(select(Job).where(Job.id == job_id))
        assert job.status == "pending"
