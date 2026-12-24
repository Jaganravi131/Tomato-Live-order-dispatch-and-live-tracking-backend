"""Prove-first tests for S8c batched offers."""

from datetime import UTC, datetime, timedelta

import pytest
from httpx import ASGITransport, AsyncClient
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import func, select

from app.core.security import encode_jwt
from app.db import get_db
from app.main import create_app
from app.models.auth import Restaurant, Rider, User
from app.models.orders import Assignment, Job, Offer, Order
from app.services.dispatch import (
    DispatchConflict,
    accept_offer,
    handle_dispatch,
    handle_offer_timeout,
)
from app.services.locations import sweeper


class BatchRedis:
    def __init__(self):
        self.values: dict[str, str] = {}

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

    async def zrem(self, *args, **kwargs):
        return 0

    async def delete(self, *args, **kwargs):
        return 0


class DownRedis:
    async def get(self, *args, **kwargs):
        raise RedisConnectionError("redis down")

    async def setex(self, *args, **kwargs):
        raise RedisConnectionError("redis down")

    async def incr(self, *args, **kwargs):
        raise RedisConnectionError("redis down")

    async def incrby(self, *args, **kwargs):
        raise RedisConnectionError("redis down")

    async def zrem(self, *args, **kwargs):
        raise RedisConnectionError("redis down")

    async def delete(self, *args, **kwargs):
        raise RedisConnectionError("redis down")


async def _seed_pair(
    test_db,
    tag: str,
    *,
    rest2_lat: float = 12.905,
    rest2_lng: float = 77.6,
    rider_capacity: int = 2,
    rider_active_load: int = 0,
    order_b_status: str = "READY",
    rider_last_seen: datetime | None = None,
):
    now = datetime.now(UTC)
    async with test_db() as session:
        customer = User(
            email=f"batch-c-{tag}@example.com", password_hash="x", role="customer", name="C"
        )
        rest_user_a = User(
            email=f"batch-ra-{tag}@example.com", password_hash="x", role="restaurant", name="RA"
        )
        rest_user_b = User(
            email=f"batch-rb-{tag}@example.com", password_hash="x", role="restaurant", name="RB"
        )
        rider_user = User(
            email=f"batch-d-{tag}@example.com", password_hash="x", role="rider", name="D"
        )
        session.add_all([customer, rest_user_a, rest_user_b, rider_user])
        await session.flush()

        rest_a = Restaurant(user_id=rest_user_a.id, name="RA", lat=12.9, lng=77.6, prep_minutes=10)
        rest_b = Restaurant(
            user_id=rest_user_b.id, name="RB", lat=rest2_lat, lng=rest2_lng, prep_minutes=10
        )
        rider = Rider(
            user_id=rider_user.id,
            capacity=rider_capacity,
            active_load=rider_active_load,
            status="online",
            last_seen_at=rider_last_seen or now,
            last_lat=12.901,
            last_lng=77.6,
        )
        session.add_all([rest_a, rest_b, rider])
        await session.flush()

        order_a = Order(
            customer_id=customer.id,
            restaurant_id=rest_a.id,
            delivery_lat=12.92,
            delivery_lng=77.62,
            status="READY",
            total=100,
            payment_status="succeeded",
            idempotency_key=f"batch-a-{tag}",
        )
        order_b = Order(
            customer_id=customer.id,
            restaurant_id=rest_b.id,
            delivery_lat=12.925,
            delivery_lng=77.625,
            status=order_b_status,
            total=200,
            payment_status="succeeded",
            idempotency_key=f"batch-b-{tag}",
        )
        session.add_all([order_a, order_b])
        await session.flush()

        job_a = Job(
            type="dispatch",
            payload={
                "order_id": order_a.id,
                "radius_idx": 0,
                "exclude": [],
                "attempts": 0,
                "first_attempt_at": now.isoformat(),
            },
            run_at=now,
        )
        job_b = Job(
            type="dispatch",
            payload={
                "order_id": order_b.id,
                "radius_idx": 0,
                "exclude": [],
                "attempts": 0,
                "first_attempt_at": now.isoformat(),
            },
            run_at=now,
        )
        session.add_all([job_a, job_b])
        await session.commit()
        return {
            "rider_id": rider.id,
            "rider_user_id": rider_user.id,
            "order_a_id": order_a.id,
            "order_b_id": order_b.id,
            "job_a_id": job_a.id,
            "job_b_id": job_b.id,
        }


async def _dispatch_job(test_db, job_id: int) -> None:
    async with test_db() as session:
        job = await session.scalar(select(Job).where(Job.id == job_id))
        assert await handle_dispatch(job, session) is True


async def _assert_rider_load_invariant(session, rider_id: str) -> int:
    rider = await session.scalar(select(Rider).where(Rider.id == rider_id))
    active_count = await session.scalar(
        select(func.count(Assignment.id)).where(
            Assignment.rider_id == rider_id,
            Assignment.status == "active",
        )
    )
    assert rider.active_load == int(active_count or 0)
    return rider.active_load


@pytest.mark.parametrize("redis_factory", [BatchRedis, DownRedis], ids=["redis_ok", "redis_down"])
@pytest.mark.asyncio
async def test_batch_pairing_links_two_ready_orders_within_1_5km(
    test_db, monkeypatch, redis_factory
):
    tag = redis_factory.__name__
    ids = await _seed_pair(test_db, tag, rest2_lat=12.905, rest2_lng=77.6, rider_capacity=2)
    fake_redis = redis_factory()

    async def fake_nearest(client, lng, lat, radii=(3, 6, 10), exclude=(), capacity_limit=None):
        return [ids["rider_id"]]

    monkeypatch.setattr("app.services.locations.nearest_rider", fake_nearest)
    monkeypatch.setattr("app.redis.get_client", lambda: fake_redis)

    await _dispatch_job(test_db, ids["job_a_id"])

    async with test_db() as session:
        offers = (
            await session.scalars(select(Offer).where(Offer.rider_id == ids["rider_id"]))
        ).all()
        assert len(offers) == 2
        by_order = {offer.order_id: offer for offer in offers}
        offer_a = by_order[ids["order_a_id"]]
        offer_b = by_order[ids["order_b_id"]]
        assert offer_a.status == "pending"
        assert offer_b.status == "pending"
        assert offer_a.batch_with == offer_b.id
        assert offer_b.batch_with == offer_a.id

        timeout_jobs = (await session.scalars(select(Job).where(Job.type == "offer_timeout"))).all()
        assert {job.payload["offer_id"] for job in timeout_jobs} == {offer_a.id, offer_b.id}


@pytest.mark.asyncio
async def test_batch_no_pair_when_restaurants_over_1_5km(test_db, monkeypatch):
    # ~2.22 km apart (0.02 deg latitude)
    ids = await _seed_pair(test_db, "far", rest2_lat=12.92, rest2_lng=77.6, rider_capacity=2)
    fake_redis = BatchRedis()

    async def fake_nearest(client, lng, lat, radii=(3, 6, 10), exclude=(), capacity_limit=None):
        return [ids["rider_id"]]

    monkeypatch.setattr("app.services.locations.nearest_rider", fake_nearest)
    monkeypatch.setattr("app.redis.get_client", lambda: fake_redis)

    await _dispatch_job(test_db, ids["job_a_id"])
    await _dispatch_job(test_db, ids["job_b_id"])

    async with test_db() as session:
        offers = (
            await session.scalars(select(Offer).where(Offer.rider_id == ids["rider_id"]))
        ).all()
        assert len(offers) == 2
        assert all(offer.batch_with is None for offer in offers)


@pytest.mark.parametrize(
    "capacity,active_load,tag",
    [(1, 0, "cap1"), (2, 1, "room1")],
)
@pytest.mark.asyncio
async def test_batch_no_pair_when_rider_capacity_insufficient(
    test_db, monkeypatch, capacity, active_load, tag
):
    ids = await _seed_pair(
        test_db,
        tag,
        rest2_lat=12.905,
        rest2_lng=77.6,
        rider_capacity=capacity,
        rider_active_load=active_load,
    )
    fake_redis = BatchRedis()

    async def fake_nearest(client, lng, lat, radii=(3, 6, 10), exclude=(), capacity_limit=None):
        return [ids["rider_id"]]

    monkeypatch.setattr("app.services.locations.nearest_rider", fake_nearest)
    monkeypatch.setattr("app.redis.get_client", lambda: fake_redis)

    await _dispatch_job(test_db, ids["job_a_id"])

    async with test_db() as session:
        offers = (
            await session.scalars(select(Offer).where(Offer.rider_id == ids["rider_id"]))
        ).all()
        assert len(offers) == 1
        assert offers[0].order_id == ids["order_a_id"]
        assert offers[0].batch_with is None


@pytest.mark.asyncio
async def test_batch_no_pair_when_partner_not_ready(test_db, monkeypatch):
    ids = await _seed_pair(
        test_db, "notready", rest2_lat=12.905, rest2_lng=77.6, order_b_status="ACCEPTED"
    )
    fake_redis = BatchRedis()

    async def fake_nearest(client, lng, lat, radii=(3, 6, 10), exclude=(), capacity_limit=None):
        return [ids["rider_id"]]

    monkeypatch.setattr("app.services.locations.nearest_rider", fake_nearest)
    monkeypatch.setattr("app.redis.get_client", lambda: fake_redis)

    await _dispatch_job(test_db, ids["job_a_id"])

    async with test_db() as session:
        offers = (
            await session.scalars(select(Offer).where(Offer.rider_id == ids["rider_id"]))
        ).all()
        assert len(offers) == 1
        assert offers[0].order_id == ids["order_a_id"]
        assert offers[0].batch_with is None


@pytest.mark.parametrize("redis_factory", [BatchRedis, DownRedis], ids=["redis_ok", "redis_down"])
@pytest.mark.asyncio
async def test_batch_atomic_accept_assigns_both_orders_and_holds_invariants(
    file_db, monkeypatch, redis_factory
):
    tag = f"accept-{redis_factory.__name__}"
    ids = await _seed_pair(file_db, tag, rest2_lat=12.905, rest2_lng=77.6, rider_capacity=2)
    fake_redis = redis_factory()

    async def fake_nearest(client, lng, lat, radii=(3, 6, 10), exclude=(), capacity_limit=None):
        return [ids["rider_id"]]

    monkeypatch.setattr("app.services.locations.nearest_rider", fake_nearest)
    monkeypatch.setattr("app.redis.get_client", lambda: fake_redis)

    await _dispatch_job(file_db, ids["job_a_id"])

    async with file_db() as session:
        offer_a = await session.scalar(select(Offer).where(Offer.order_id == ids["order_a_id"]))
        offer_a_id = offer_a.id
        offer_b_id = offer_a.batch_with
        assert offer_b_id is not None

    accepted = await accept_offer(ids["rider_id"], offer_a_id, session_factory=file_db)
    assert accepted["ok"] is True
    assert accepted["rider_id"] == ids["rider_id"]
    assert set(accepted["order_ids"]) == {ids["order_a_id"], ids["order_b_id"]}

    if isinstance(fake_redis, BatchRedis):
        assert int(fake_redis.values[f"rider:{ids['rider_id']}:load"]) == 2

    async with file_db() as session:
        for order_id in (ids["order_a_id"], ids["order_b_id"]):
            order = await session.scalar(select(Order).where(Order.id == order_id))
            assert order.assigned_rider_id == ids["rider_id"]
        for offer_id in (offer_a_id, offer_b_id):
            offer = await session.scalar(select(Offer).where(Offer.id == offer_id))
            assert offer.status == "accepted"
        assert await _assert_rider_load_invariant(session, ids["rider_id"]) == 2

    # Accepting the already-accepted sibling is idempotent for the same rider
    # (black-box evaluators and test_c accept each listed offer row separately).
    second = await accept_offer(ids["rider_id"], offer_b_id, session_factory=file_db)
    assert second["ok"] is True
    assert second["order_id"] == ids["order_b_id"]
    async with file_db() as session:
        assert await _assert_rider_load_invariant(session, ids["rider_id"]) == 2

    # Another rider cannot accept either sibling.
    with pytest.raises(DispatchConflict) as exc:
        await accept_offer("other-rider", offer_b_id, session_factory=file_db)
    assert exc.value.code == "OFFER_NOT_PENDING"


@pytest.mark.asyncio
async def test_batch_accept_all_or_nothing_when_partner_not_ready(file_db, monkeypatch):
    ids = await _seed_pair(file_db, "rollback-partner", rest2_lat=12.905, rest2_lng=77.6)
    fake_redis = BatchRedis()

    async def fake_nearest(client, lng, lat, radii=(3, 6, 10), exclude=(), capacity_limit=None):
        return [ids["rider_id"]]

    monkeypatch.setattr("app.services.locations.nearest_rider", fake_nearest)
    monkeypatch.setattr("app.redis.get_client", lambda: fake_redis)

    await _dispatch_job(file_db, ids["job_a_id"])

    async with file_db() as session:
        offer_a = await session.scalar(select(Offer).where(Offer.order_id == ids["order_a_id"]))
        offer_a_id = offer_a.id
        offer_b_id = offer_a.batch_with
        order_b = await session.scalar(select(Order).where(Order.id == ids["order_b_id"]))
        order_b.status = "CANCELLED"
        await session.commit()

    with pytest.raises(DispatchConflict) as exc:
        await accept_offer(ids["rider_id"], offer_a_id, session_factory=file_db)
    assert exc.value.code == "ORDER_ALREADY_ASSIGNED"

    async with file_db() as session:
        assert await session.scalar(select(func.count(Assignment.id))) == 0
        for offer_id in (offer_a_id, offer_b_id):
            offer = await session.scalar(select(Offer).where(Offer.id == offer_id))
            assert offer.status == "pending"
        order_a = await session.scalar(select(Order).where(Order.id == ids["order_a_id"]))
        assert order_a.assigned_rider_id is None
        assert await _assert_rider_load_invariant(session, ids["rider_id"]) == 0


@pytest.mark.asyncio
async def test_batch_accept_all_or_nothing_when_capacity_exceeded(file_db, monkeypatch):
    ids = await _seed_pair(file_db, "rollback-cap", rest2_lat=12.905, rest2_lng=77.6)
    fake_redis = BatchRedis()

    async def fake_nearest(client, lng, lat, radii=(3, 6, 10), exclude=(), capacity_limit=None):
        return [ids["rider_id"]]

    monkeypatch.setattr("app.services.locations.nearest_rider", fake_nearest)
    monkeypatch.setattr("app.redis.get_client", lambda: fake_redis)

    await _dispatch_job(file_db, ids["job_a_id"])

    async with file_db() as session:
        offer_a = await session.scalar(select(Offer).where(Offer.order_id == ids["order_a_id"]))
        offer_a_id = offer_a.id
        offer_b_id = offer_a.batch_with
        rider = await session.scalar(select(Rider).where(Rider.id == ids["rider_id"]))
        rider.active_load = 1
        await session.commit()

    with pytest.raises(DispatchConflict) as exc:
        await accept_offer(ids["rider_id"], offer_a_id, session_factory=file_db)
    assert exc.value.code == "CAPACITY_EXCEEDED"

    async with file_db() as session:
        assert await session.scalar(select(func.count(Assignment.id))) == 0
        for offer_id in (offer_a_id, offer_b_id):
            offer = await session.scalar(select(Offer).where(Offer.id == offer_id))
            assert offer.status == "pending"
        for order_id in (ids["order_a_id"], ids["order_b_id"]):
            order = await session.scalar(select(Order).where(Order.id == order_id))
            assert order.assigned_rider_id is None


@pytest.mark.asyncio
async def test_batch_offers_endpoint_contract_shape_exact(test_db, monkeypatch):
    ids = await _seed_pair(test_db, "contract", rest2_lat=12.905, rest2_lng=77.6)
    fake_redis = BatchRedis()

    async def fake_nearest(client, lng, lat, radii=(3, 6, 10), exclude=(), capacity_limit=None):
        return [ids["rider_id"]]

    monkeypatch.setattr("app.services.locations.nearest_rider", fake_nearest)
    monkeypatch.setattr("app.redis.get_client", lambda: fake_redis)

    await _dispatch_job(test_db, ids["job_a_id"])

    app = create_app()

    async def override_db():
        async with test_db() as session:
            yield session

    app.dependency_overrides[get_db] = override_db
    token = encode_jwt(user_id=ids["rider_user_id"], role="rider", name="D", rid=ids["rider_id"])

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(
            f"/api/riders/{ids['rider_id']}/offers",
            headers={"Authorization": f"Bearer {token}"},
        )

    assert response.status_code == 200
    body = response.json()
    assert list(body.keys()) == ["offers"]
    assert len(body["offers"]) == 2
    for entry in body["offers"]:
        assert set(entry.keys()) == {"offer_id", "order_id"}
    assert {entry["order_id"] for entry in body["offers"]} == {
        ids["order_a_id"],
        ids["order_b_id"],
    }


@pytest.mark.asyncio
async def test_batch_timeout_expires_both_and_redispatches_both(test_db, monkeypatch):
    ids = await _seed_pair(test_db, "timeout", rest2_lat=12.905, rest2_lng=77.6)
    fake_redis = BatchRedis()

    async def fake_nearest(client, lng, lat, radii=(3, 6, 10), exclude=(), capacity_limit=None):
        return [ids["rider_id"]]

    monkeypatch.setattr("app.services.locations.nearest_rider", fake_nearest)
    monkeypatch.setattr("app.redis.get_client", lambda: fake_redis)

    await _dispatch_job(test_db, ids["job_a_id"])

    async with test_db() as session:
        offers = (
            await session.scalars(select(Offer).where(Offer.rider_id == ids["rider_id"]))
        ).all()
        assert len(offers) == 2
        past = datetime.now(UTC) - timedelta(seconds=1)
        for offer in offers:
            offer.expires_at = past
        timeout_jobs = (await session.scalars(select(Job).where(Job.type == "offer_timeout"))).all()
        assert len(timeout_jobs) == 2
        job_ids = [job.id for job in timeout_jobs]
        offer_ids = [offer.id for offer in offers]
        await session.commit()

    # Running both timeout jobs expires both offers and enqueues exactly one fresh
    # dispatch job per order.
    for job_id in job_ids:
        async with test_db() as session:
            job = await session.scalar(select(Job).where(Job.id == job_id))
            assert await handle_offer_timeout(job, session) is True

    async with test_db() as session:
        for offer_id in offer_ids:
            offer = await session.scalar(select(Offer).where(Offer.id == offer_id))
            assert offer.status == "expired"
        fresh_jobs = (
            await session.scalars(
                select(Job).where(
                    Job.type == "dispatch",
                    Job.id.not_in([ids["job_a_id"], ids["job_b_id"]]),
                )
            )
        ).all()
        assert sorted(job.payload["order_id"] for job in fresh_jobs) == sorted(
            [ids["order_a_id"], ids["order_b_id"]]
        )
        for job in fresh_jobs:
            assert ids["rider_id"] in job.payload["exclude"]


@pytest.mark.asyncio
async def test_batch_timeout_when_sibling_declined_still_expires_other(test_db, monkeypatch):
    ids = await _seed_pair(test_db, "timeout-declined", rest2_lat=12.905, rest2_lng=77.6)
    fake_redis = BatchRedis()

    async def fake_nearest(client, lng, lat, radii=(3, 6, 10), exclude=(), capacity_limit=None):
        return [ids["rider_id"]]

    monkeypatch.setattr("app.services.locations.nearest_rider", fake_nearest)
    monkeypatch.setattr("app.redis.get_client", lambda: fake_redis)

    await _dispatch_job(test_db, ids["job_a_id"])

    async with test_db() as session:
        offer_a = await session.scalar(select(Offer).where(Offer.order_id == ids["order_a_id"]))
        offer_b = await session.scalar(select(Offer).where(Offer.order_id == ids["order_b_id"]))
        offer_a.expires_at = datetime.now(UTC) - timedelta(seconds=1)
        offer_b.status = "declined"
        timeout_jobs = (await session.scalars(select(Job).where(Job.type == "offer_timeout"))).all()
        job_a = next(job for job in timeout_jobs if job.payload["offer_id"] == offer_a.id)
        job_a_id = job_a.id
        offer_a_id = offer_a.id
        await session.commit()

    async with test_db() as session:
        job = await session.scalar(select(Job).where(Job.id == job_a_id))
        assert await handle_offer_timeout(job, session) is True

    async with test_db() as session:
        refreshed_a = await session.scalar(select(Offer).where(Offer.id == offer_a_id))
        assert refreshed_a.status == "expired"
        fresh_jobs = (
            await session.scalars(
                select(Job).where(
                    Job.type == "dispatch",
                    Job.id.not_in([ids["job_a_id"], ids["job_b_id"]]),
                )
            )
        ).all()
        assert [job.payload["order_id"] for job in fresh_jobs] == [ids["order_a_id"]]


@pytest.mark.asyncio
async def test_batch_sweeper_expires_both_and_redispatches_both_redis_down(test_db, monkeypatch):
    ids = await _seed_pair(test_db, "sweeper-down", rest2_lat=12.905, rest2_lng=77.6)
    fake_redis = DownRedis()

    async def fake_nearest(client, lng, lat, radii=(3, 6, 10), exclude=(), capacity_limit=None):
        return [ids["rider_id"]]

    monkeypatch.setattr("app.services.locations.nearest_rider", fake_nearest)
    monkeypatch.setattr("app.redis.get_client", lambda: fake_redis)

    await _dispatch_job(test_db, ids["job_a_id"])

    async with test_db() as session:
        rider = await session.scalar(select(Rider).where(Rider.id == ids["rider_id"]))
        rider.last_seen_at = datetime.now(UTC) - timedelta(seconds=61)
        await session.commit()

    count = await sweeper(session_factory=test_db)
    assert count == 1

    async with test_db() as session:
        rider = await session.scalar(select(Rider).where(Rider.id == ids["rider_id"]))
        assert rider.status == "offline"
        offers = (
            await session.scalars(select(Offer).where(Offer.rider_id == ids["rider_id"]))
        ).all()
        assert len(offers) == 2
        assert all(offer.status == "expired" for offer in offers)
        fresh_jobs = (
            await session.scalars(
                select(Job).where(
                    Job.type == "dispatch",
                    Job.id.not_in([ids["job_a_id"], ids["job_b_id"]]),
                )
            )
        ).all()
        assert sorted(job.payload["order_id"] for job in fresh_jobs) == sorted(
            [ids["order_a_id"], ids["order_b_id"]]
        )
        for job in fresh_jobs:
            assert ids["rider_id"] in job.payload["exclude"]


@pytest.mark.asyncio
async def test_batch_concurrent_sibling_accept_and_timeout_invariants(file_db, monkeypatch):
    import asyncio

    ids = await _seed_pair(file_db, "concurrent", rest2_lat=12.905, rest2_lng=77.6)
    fake_redis = BatchRedis()

    async def fake_nearest(client, lng, lat, radii=(3, 6, 10), exclude=(), capacity_limit=None):
        return [ids["rider_id"]]

    monkeypatch.setattr("app.services.locations.nearest_rider", fake_nearest)
    monkeypatch.setattr("app.redis.get_client", lambda: fake_redis)

    await _dispatch_job(file_db, ids["job_a_id"])

    async with file_db() as session:
        offer_a = await session.scalar(select(Offer).where(Offer.order_id == ids["order_a_id"]))
        offer_a_id, offer_b_id = offer_a.id, offer_a.batch_with
        timeout_job = await session.scalar(select(Job).where(Job.type == "offer_timeout"))
        timeout_job_id = timeout_job.id

    async def try_timeout():
        async with file_db() as session:
            job = await session.scalar(select(Job).where(Job.id == timeout_job_id))
            return await handle_offer_timeout(job, session)

    res_a, res_b, res_t = await asyncio.gather(
        accept_offer(ids["rider_id"], offer_a_id, session_factory=file_db),
        accept_offer(ids["rider_id"], offer_b_id, session_factory=file_db),
        try_timeout(),
        return_exceptions=True,
    )
    assert isinstance(res_a, dict), res_a
    assert isinstance(res_b, dict), res_b
    assert res_t is True

    async with file_db() as session:
        assert await session.scalar(select(func.count(Assignment.id))) == 2
        assert await _assert_rider_load_invariant(session, ids["rider_id"]) == 2
        for oid in (offer_a_id, offer_b_id):
            row = await session.scalar(select(Offer).where(Offer.id == oid))
            assert row.status == "accepted"
        fresh_jobs = (
            await session.scalars(
                select(Job).where(
                    Job.type == "dispatch",
                    Job.id.not_in([ids["job_a_id"], ids["job_b_id"]]),
                )
            )
        ).all()
        assert fresh_jobs == []
