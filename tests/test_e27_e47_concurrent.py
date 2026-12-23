"""Tests proving bugs E27, E47, and concurrent transition issues (SPEC §4/§6)."""

import asyncio

import pytest
from fastapi import HTTPException

from app.core.deps import CurrentUser
from app.models.auth import Restaurant, User
from app.models.orders import Order, OrderEvent
from app.services.state_machine import transition


@pytest.mark.asyncio
async def test_e27_restaurant_pickup_without_rider(test_db):
    """E27: restaurant marks READY order with assigned_rider_id NULL as PICKED_UP → 409 ORDER_NOT_READY."""
    async with test_db() as session:
        customer = User(
            email="c@example.com", password_hash="x", role="customer", name="Customer"
        )
        restaurant_user = User(
            email="r@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        session.add_all([customer, restaurant_user])
        await session.flush()
        restaurant = Restaurant(user_id=restaurant_user.id, name="Rest", lat=12.9, lng=77.6)
        session.add(restaurant)
        await session.flush()

        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=12.9,
            delivery_lng=77.6,
            total=100,
            idempotency_key="e27-1",
            status="READY",
            payment_status="succeeded",
        )
        session.add(order)
        await session.commit()

        restaurant_actor = CurrentUser(
            restaurant_user.id, "restaurant", "Restaurant", {"rest_id": restaurant.id}
        )

        # Restaurant tries to PICKUP an order with no assigned rider → 409
        with pytest.raises(HTTPException) as exc:
            await transition(order, "PICKED_UP", restaurant_actor, session)
        assert exc.value.status_code == 409
        assert exc.value.detail["code"] == "ORDER_NOT_READY"


@pytest.mark.asyncio
async def test_e47_customer_deliver_own_order(test_db):
    """E47: customer marks own order DELIVERED → 403 (PICKED_UP/DELIVERED = assigned rider or admin only)."""
    async with test_db() as session:
        customer = User(
            email="c2@example.com", password_hash="x", role="customer", name="Customer"
        )
        session.add(customer)
        await session.flush()
        restaurant_user = User(
            email="r2@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        session.add(restaurant_user)
        await session.flush()
        restaurant = Restaurant(user_id=restaurant_user.id, name="Rest2", lat=12.9, lng=77.6)
        session.add(restaurant)
        await session.flush()

        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=12.9,
            delivery_lng=77.6,
            total=100,
            idempotency_key="e47-1",
            status="PICKED_UP",
            payment_status="succeeded",
        )
        session.add(order)
        await session.commit()

        customer_actor = CurrentUser(customer.id, "customer", "Customer", {})

        # Customer tries to DELIVER their own order → 403
        with pytest.raises(HTTPException) as exc:
            await transition(order, "DELIVERED", customer_actor, session)
        assert exc.value.status_code == 403
        assert exc.value.detail["code"] == "FORBIDDEN"


@pytest.mark.asyncio
async def test_concurrent_cancel_vs_pickled(test_db):
    """CONCURRENT: CANCELLED vs PICKED_UP on same READY order → exactly one wins, loser 409, exactly one order_events row."""
    async with test_db() as session:
        customer = User(
            email="c3@example.com", password_hash="x", role="customer", name="Customer"
        )
        restaurant_user = User(
            email="r3@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        session.add_all([customer, restaurant_user])
        await session.flush()
        restaurant = Restaurant(user_id=restaurant_user.id, name="Rest3", lat=12.9, lng=77.6)
        session.add(restaurant)
        await session.flush()

        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=12.9,
            delivery_lng=77.6,
            total=100,
            idempotency_key="conc-1",
            status="READY",
            payment_status="succeeded",
        )
        session.add(order)
        await session.commit()

        # Assign a rider so PICKED_UP is valid
        rider = User(id="rider-x", email="rider@example.com", password_hash="x", role="rider", name="Rider")
        session.add(rider)
        await session.flush()
        order.assigned_rider_id = rider.id
        await session.flush()

        restaurant_actor = CurrentUser(
            restaurant_user.id, "restaurant", "Restaurant", {"rest_id": restaurant.id}
        )

        # Fire CANCEL and PICKED_UP concurrently; the atomic UPDATE
        # (WHERE status=:from) ensures exactly one wins (rowcount=1),
        # the other gets rowcount=0 → 409 ILLEGAL_TRANSITION.
        results = await asyncio.gather(
            transition(order, "CANCELLED", restaurant_actor, session),
            transition(order, "PICKED_UP", restaurant_actor, session),
            return_exceptions=True,
        )

        success_count = 0
        failure_count = 0
        for r in results:
            if isinstance(r, HTTPException):
                failure_count += 1
            elif hasattr(r, "status") and r.status in {"CANCELLED", "PICKED_UP"}:
                success_count += 1

        # Exactly one transition should win
        assert success_count == 1, f"Expected exactly 1 winning transition, got {success_count}"
        # The loser gets 409
        assert failure_count == 1, f"Expected exactly 1 409, got {failure_count}"

        # Exactly one order_events row (the winner's)
        from sqlalchemy import func, select
        event_count = await session.scalar(
            select(func.count(OrderEvent.id)).where(OrderEvent.order_id == order.id)
        )
        assert event_count == 1, f"Expected exactly 1 order_events row, got {event_count}"

        await session.rollback()