from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select

from app.models.auth import Rider, User
from app.models.orders import Assignment, Offer, Order
from app.services.dispatch import DispatchConflict, accept_offer


@pytest.mark.asyncio
async def test_one_pending_offer_accept_winner(test_db):
    async with test_db() as session:
        customer = User(
            email="d-customer@example.com", password_hash="x", role="customer", name="Customer"
        )
        restaurant_user = User(
            email="d-rest@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        rider_user = User(
            email="d-rider@example.com", password_hash="x", role="rider", name="Rider"
        )
        session.add_all([customer, restaurant_user, rider_user])
        await session.flush()
        from app.models.auth import Restaurant

        restaurant = Restaurant(user_id=restaurant_user.id, name="R", lat=12.9, lng=77.6)
        rider = Rider(user_id=rider_user.id, capacity=2, active_load=0, status="offline")
        session.add_all([restaurant, rider])
        await session.flush()
        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=12.9,
            delivery_lng=77.6,
            status="READY",
            total=100,
            payment_status="succeeded",
            idempotency_key="dispatch-race",
        )
        session.add(order)
        await session.flush()
        offer = Offer(
            order_id=order.id,
            rider_id=rider.id,
            status="pending",
            expires_at=datetime.now(UTC) + timedelta(minutes=1),
        )
        session.add(offer)
        await session.commit()
        ids = (rider.id, offer.id, order.id)

    success = await accept_offer(ids[0], ids[1], session_factory=test_db)
    assert success == {"ok": True, "order_id": ids[2], "rider_id": ids[0]}

    try:
        await accept_offer(ids[0], ids[1], session_factory=test_db)
    except DispatchConflict as exc:
        assert exc.code == "OFFER_NOT_PENDING"
    else:
        raise AssertionError("second accept should fail")

    async with test_db() as session:
        assignments = (
            await session.scalars(select(Assignment).where(Assignment.order_id == ids[2]))
        ).all()
        assert len(assignments) == 1
        rider = await session.scalar(select(Rider).where(Rider.id == ids[0]))
        assert rider.active_load == 1
