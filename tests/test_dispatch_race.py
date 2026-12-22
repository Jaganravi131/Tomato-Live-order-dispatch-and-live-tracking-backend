import asyncio
import itertools
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import func, select

from app.models.auth import Restaurant, Rider, User
from app.models.orders import Assignment, Job, Offer, Order
from app.services.dispatch import (
    DispatchConflict,
    _claim_job,
    accept_offer,
    handle_dispatch,
    handle_offer_timeout,
)


class _NoRedis:
    async def get(self, key):
        return None

    async def incr(self, key):
        return 1


async def _invariants(session) -> None:
    duplicate_active = await session.scalar(
        select(func.count()).select_from(
            select(Assignment.order_id)
            .where(Assignment.status == "active")
            .group_by(Assignment.order_id)
            .having(func.count(Assignment.id) > 1)
            .subquery()
        )
    )
    assert duplicate_active == 0, "double assignment detected"

    riders = (await session.scalars(select(Rider))).all()
    for rider in riders:
        active = await session.scalar(
            select(func.count(Assignment.id)).where(
                Assignment.rider_id == rider.id,
                Assignment.status == "active",
            )
        )
        assert rider.active_load == int(active or 0), "active_load drifted from COUNT(*)"
        assert rider.active_load <= rider.capacity, "capacity exceeded"
        assert rider.active_load >= 0, "active_load went negative"


async def _seed_basic(session, suffix: str, *, riders: int = 1, capacity: int = 2):
    customer = User(
        email=f"race-c-{suffix}@example.com", password_hash="x", role="customer", name="C"
    )
    restaurant_user = User(
        email=f"race-r-{suffix}@example.com", password_hash="x", role="restaurant", name="R"
    )
    session.add_all([customer, restaurant_user])
    await session.flush()
    restaurant = Restaurant(user_id=restaurant_user.id, name="R", lat=12.9, lng=77.6)
    session.add(restaurant)
    await session.flush()

    rider_objs: list[Rider] = []
    for index in range(riders):
        rider_user = User(
            email=f"race-d-{suffix}-{index}@example.com",
            password_hash="x",
            role="rider",
            name=f"D{index}",
        )
        session.add(rider_user)
        await session.flush()
        rider = Rider(
            user_id=rider_user.id,
            capacity=capacity,
            active_load=0,
            status="online",
            last_seen_at=datetime.now(UTC),
            last_lat=12.9,
            last_lng=77.6,
        )
        session.add(rider)
        await session.flush()
        rider_objs.append(rider)

    order = Order(
        customer_id=customer.id,
        restaurant_id=restaurant.id,
        delivery_lat=12.9,
        delivery_lng=77.6,
        status="READY",
        total=100,
        payment_status="succeeded",
        idempotency_key=f"race-{suffix}",
    )
    session.add(order)
    await session.flush()
    return restaurant, rider_objs, order


@pytest.mark.asyncio
async def test_one_pending_offer_accept_winner(file_db):
    async with file_db() as session:
        _, riders, order = await _seed_basic(session, "single")
        offer = Offer(
            order_id=order.id,
            rider_id=riders[0].id,
            status="pending",
            expires_at=datetime.now(UTC) + timedelta(minutes=1),
        )
        session.add(offer)
        await session.commit()
        ids = (riders[0].id, offer.id, order.id)

    success = await accept_offer(ids[0], ids[1], session_factory=file_db)
    assert success == {"ok": True, "order_id": ids[2], "rider_id": ids[0]}

    with pytest.raises(DispatchConflict) as exc:
        await accept_offer(ids[0], ids[1], session_factory=file_db)
    assert exc.value.code == "OFFER_NOT_PENDING"

    async with file_db() as session:
        assignments = (
            await session.scalars(select(Assignment).where(Assignment.order_id == ids[2]))
        ).all()
        assert len(assignments) == 1
        rider = await session.scalar(select(Rider).where(Rider.id == ids[0]))
        assert rider.active_load == 1
        await _invariants(session)


@pytest.mark.asyncio
async def test_a_ten_concurrent_accepts_same_offer_one_winner(file_db):
    async with file_db() as session:
        _, riders, order = await _seed_basic(session, "a")
        offer = Offer(
            order_id=order.id,
            rider_id=riders[0].id,
            status="pending",
            expires_at=datetime.now(UTC) + timedelta(minutes=1),
        )
        session.add(offer)
        await session.commit()
        rider_id, offer_id, order_id = riders[0].id, offer.id, order.id

    results = await asyncio.gather(
        *[accept_offer(rider_id, offer_id, session_factory=file_db) for _ in range(10)],
        return_exceptions=True,
    )

    successes = [item for item in results if isinstance(item, dict)]
    conflicts = [item for item in results if isinstance(item, DispatchConflict)]
    other = [item for item in results if not isinstance(item, (dict, DispatchConflict))]
    assert other == [], f"unexpected errors: {other!r}"
    assert len(successes) == 1
    assert len(conflicts) == 9
    assert {conflict.code for conflict in conflicts}.issubset(
        {"OFFER_NOT_PENDING", "OFFER_EXPIRED"}
    )

    async with file_db() as session:
        assignments = (
            await session.scalars(select(Assignment).where(Assignment.order_id == order_id))
        ).all()
        assert len(assignments) == 1
        assert assignments[0].status == "active"
        assert assignments[0].rider_id == rider_id
        offer_row = await session.scalar(select(Offer).where(Offer.id == offer_id))
        assert offer_row.status == "accepted"
        order_row = await session.scalar(select(Order).where(Order.id == order_id))
        assert order_row.assigned_rider_id == rider_id
        await _invariants(session)


@pytest.mark.asyncio
async def test_a2_stale_accept_races_replacement_offer(file_db):
    async with file_db() as session:
        _, riders, order = await _seed_basic(session, "a2", riders=2)
        stale = Offer(
            order_id=order.id,
            rider_id=riders[0].id,
            status="pending",
            expires_at=datetime.now(UTC) - timedelta(seconds=1),
        )
        session.add(stale)
        await session.flush()
        timeout_job = Job(
            type="offer_timeout",
            payload={"offer_id": stale.id, "order_id": order.id, "rider_id": riders[0].id},
            run_at=datetime.now(UTC),
        )
        session.add(timeout_job)
        await session.commit()
        stale_id, order_id = stale.id, order.id
        rider_a, rider_b = riders[0].id, riders[1].id

    async with file_db() as session:
        job = await session.scalar(select(Job).where(Job.type == "offer_timeout").order_by(Job.id))
        assert await handle_offer_timeout(job, session) is True

    async with file_db() as session:
        replacement = Offer(
            order_id=order_id,
            rider_id=rider_b,
            status="pending",
            expires_at=datetime.now(UTC) + timedelta(minutes=1),
        )
        session.add(replacement)
        await session.commit()
        replacement_id = replacement.id

    results = await asyncio.gather(
        accept_offer(rider_a, stale_id, session_factory=file_db),
        accept_offer(rider_b, replacement_id, session_factory=file_db),
        return_exceptions=True,
    )

    successes = [item for item in results if isinstance(item, dict)]
    conflicts = [item for item in results if isinstance(item, DispatchConflict)]
    assert len(successes) == 1
    assert len(conflicts) == 1
    assert successes[0]["rider_id"] == rider_b
    assert conflicts[0].code in {"OFFER_EXPIRED", "OFFER_NOT_PENDING"}

    async with file_db() as session:
        assignments = (
            await session.scalars(select(Assignment).where(Assignment.order_id == order_id))
        ).all()
        assert len(assignments) == 1
        assert assignments[0].rider_id == rider_b
        await _invariants(session)


@pytest.mark.asyncio
async def test_b_capacity_exceeded_on_third_accept(file_db):
    async with file_db() as session:
        _, riders, _ = await _seed_basic(session, "b", riders=1, capacity=2)
        rider = riders[0]
        rider.active_load = 2
        customer = await session.scalar(select(User).where(User.role == "customer"))
        restaurant = await session.scalar(select(Restaurant))
        existing_orders = []
        for index in range(2):
            order = Order(
                customer_id=customer.id,
                restaurant_id=restaurant.id,
                delivery_lat=12.9,
                delivery_lng=77.6,
                status="PICKED_UP",
                total=100,
                payment_status="succeeded",
                assigned_rider_id=rider.id,
                idempotency_key=f"race-b-existing-{index}",
            )
            session.add(order)
            await session.flush()
            session.add(Assignment(order_id=order.id, rider_id=rider.id, status="active"))
            existing_orders.append(order)
        third = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=12.9,
            delivery_lng=77.6,
            status="READY",
            total=100,
            payment_status="succeeded",
            idempotency_key="race-b-third",
        )
        session.add(third)
        await session.flush()
        offer = Offer(
            order_id=third.id,
            rider_id=rider.id,
            status="pending",
            expires_at=datetime.now(UTC) + timedelta(minutes=1),
        )
        session.add(offer)
        await session.commit()
        rider_id, offer_id, third_id = rider.id, offer.id, third.id

    with pytest.raises(DispatchConflict) as exc:
        await accept_offer(rider_id, offer_id, session_factory=file_db)
    assert exc.value.code == "CAPACITY_EXCEEDED"

    async with file_db() as session:
        third_row = await session.scalar(select(Order).where(Order.id == third_id))
        assert third_row.status == "READY"
        assert third_row.assigned_rider_id is None
        offer_row = await session.scalar(select(Offer).where(Offer.id == offer_id))
        assert offer_row.status == "pending"
        count = await session.scalar(
            select(func.count(Assignment.id)).where(Assignment.order_id == third_id)
        )
        assert count == 0
        rider_row = await session.scalar(select(Rider).where(Rider.id == rider_id))
        assert rider_row.active_load == 2
        await _invariants(session)


@pytest.mark.asyncio
async def test_c_fifty_parallel_dispatches_and_accepts_hold_invariants(file_db, monkeypatch):
    rider_ids: list[str] = []
    job_ids: list[int] = []
    async with file_db() as session:
        _, riders, _ = await _seed_basic(session, "c", riders=10, capacity=5)
        rider_ids = sorted(rider.id for rider in riders)
        customer = await session.scalar(select(User).where(User.role == "customer"))
        restaurant = await session.scalar(select(Restaurant))
        for index in range(50):
            order = Order(
                customer_id=customer.id,
                restaurant_id=restaurant.id,
                delivery_lat=12.9,
                delivery_lng=77.6,
                status="READY",
                total=100,
                payment_status="succeeded",
                idempotency_key=f"race-c-{index}",
            )
            session.add(order)
            await session.flush()
            job = Job(
                type="dispatch",
                payload={"order_id": order.id, "radius_idx": 0, "exclude": []},
                run_at=datetime.now(UTC),
            )
            session.add(job)
            await session.flush()
            job_ids.append(job.id)
        await session.commit()

    cycle = itertools.count()
    cursor = {"index": 0}

    async def fake_nearest(client, lng, lat, radii=(3, 6, 10), exclude=(), capacity_limit=None):
        next(cycle)
        start = cursor["index"] % len(rider_ids)
        cursor["index"] += 1
        rotated = rider_ids[start:] + rider_ids[:start]
        return [rider for rider in rotated if rider not in exclude]

    monkeypatch.setattr("app.services.locations.nearest_rider", fake_nearest)
    monkeypatch.setattr("app.redis.get_client", lambda: _NoRedis())

    async def dispatch(job_id: int) -> None:
        async with file_db() as session:
            job = await session.scalar(select(Job).where(Job.id == job_id))
            assert await handle_dispatch(job, session) is True

    await asyncio.gather(*[dispatch(job_id) for job_id in job_ids])

    async with file_db() as session:
        offers = (await session.scalars(select(Offer))).all()
        assert len(offers) == 50
        offer_pairs = [(offer.rider_id, offer.id) for offer in offers]
        offer_orders = {offer.order_id for offer in offers}
        assert len(offer_orders) == 50

    results = await asyncio.gather(
        *[
            accept_offer(rider_id, offer_id, session_factory=file_db)
            for rider_id, offer_id in offer_pairs
        ],
        return_exceptions=True,
    )
    unexpected = [item for item in results if isinstance(item, Exception)]
    assert unexpected == [], f"unexpected errors: {unexpected!r}"
    assert len([item for item in results if isinstance(item, dict)]) == 50

    async with file_db() as session:
        assignment_count = await session.scalar(select(func.count(Assignment.id)))
        assert assignment_count == 50
        riders = (await session.scalars(select(Rider))).all()
        assert len(riders) == 10
        for rider in riders:
            assert rider.active_load == 5
        await _invariants(session)


@pytest.mark.asyncio
async def test_d_accept_vs_timeout_has_exactly_one_side_effect(file_db):
    async with file_db() as session:
        _, riders, order = await _seed_basic(session, "d-future")
        offer = Offer(
            order_id=order.id,
            rider_id=riders[0].id,
            status="pending",
            expires_at=datetime.now(UTC) + timedelta(minutes=1),
        )
        session.add(offer)
        await session.flush()
        timeout_job = Job(
            type="offer_timeout",
            payload={"offer_id": offer.id, "order_id": order.id, "rider_id": riders[0].id},
            run_at=datetime.now(UTC) + timedelta(minutes=1),
        )
        session.add(timeout_job)
        await session.commit()
        rider_id, offer_id, order_id = riders[0].id, offer.id, order.id
        jobs = (await session.scalars(select(Job).where(Job.type == "offer_timeout"))).all()
        first_timeout_job_id = jobs[-1].id

    async def accept() -> dict | DispatchConflict:
        try:
            return await accept_offer(rider_id, offer_id, session_factory=file_db)
        except DispatchConflict as exc:
            return exc

    async def timeout(job_id: int) -> bool:
        async with file_db() as session:
            job = await session.scalar(select(Job).where(Job.id == job_id))
            return await handle_offer_timeout(job, session)

    accept_result, timeout_result = await asyncio.gather(accept(), timeout(first_timeout_job_id))
    assert isinstance(accept_result, dict)
    assert timeout_result is True

    async with file_db() as session:
        offer_row = await session.scalar(select(Offer).where(Offer.id == offer_id))
        assert offer_row.status == "accepted"
        assignments = await session.scalar(
            select(func.count(Assignment.id)).where(Assignment.order_id == order_id)
        )
        assert assignments == 1
        dispatch_jobs = await session.scalar(
            select(func.count(Job.id)).where(Job.type == "dispatch")
        )
        assert dispatch_jobs == 0
        await _invariants(session)

    # Expired boundary: accept loses, timeout owns expiry + re-dispatch.
    async with file_db() as session:
        _, riders2, order2 = await _seed_basic(session, "d-expired")
        expired = Offer(
            order_id=order2.id,
            rider_id=riders2[0].id,
            status="pending",
            expires_at=datetime.now(UTC) - timedelta(seconds=1),
        )
        session.add(expired)
        await session.flush()
        timeout_job = Job(
            type="offer_timeout",
            payload={"offer_id": expired.id, "order_id": order2.id, "rider_id": riders2[0].id},
            run_at=datetime.now(UTC),
        )
        session.add(timeout_job)
        await session.commit()
        rider2_id, expired_id, order2_id = riders2[0].id, expired.id, order2.id
        jobs2 = (await session.scalars(select(Job).where(Job.type == "offer_timeout"))).all()
        second_timeout_job_id = jobs2[-1].id

    async def accept_expired() -> dict | DispatchConflict:
        try:
            return await accept_offer(rider2_id, expired_id, session_factory=file_db)
        except DispatchConflict as exc:
            return exc

    expired_accept, expired_timeout = await asyncio.gather(
        accept_expired(), timeout(second_timeout_job_id)
    )
    assert isinstance(expired_accept, DispatchConflict)
    assert expired_accept.code in {"OFFER_EXPIRED", "OFFER_NOT_PENDING"}
    assert expired_timeout is True

    async with file_db() as session:
        offer_row = await session.scalar(select(Offer).where(Offer.id == expired_id))
        assert offer_row.status == "expired"
        assignments = await session.scalar(
            select(func.count(Assignment.id)).where(Assignment.order_id == order2_id)
        )
        assert assignments == 0
        dispatch_jobs = await session.scalar(
            select(func.count(Job.id)).where(
                Job.type == "dispatch",
            )
        )
        # Only the expired scenario enqueues one replacement dispatch job.
        assert dispatch_jobs == 1
        await _invariants(session)


@pytest.mark.asyncio
async def test_claim_job_filters_by_type(file_db):
    now = datetime.now(UTC)
    async with file_db() as session:
        session.add_all(
            [
                Job(type="dispatch", payload={}, run_at=now),
                Job(type="classify", payload={}, run_at=now),
            ]
        )
        await session.commit()

    async with file_db() as session:
        classify_job = await _claim_job(session, "worker-classify", ("classify",))
        assert classify_job is not None
        assert classify_job.type == "classify"
        classify_job.status = "done"
        await session.commit()

    async with file_db() as session:
        dispatch_job = await _claim_job(session, "worker-dispatch", ("dispatch", "offer_timeout"))
        assert dispatch_job is not None
        assert dispatch_job.type == "dispatch"
