import pytest

from app.core.deps import CurrentUser
from app.models.auth import Restaurant, User
from app.models.orders import Order
from app.services.state_machine import transition


@pytest.mark.asyncio
async def test_state_machine_table(test_db):
    async with test_db() as session:
        customer = User(
            email="customer@example.com", password_hash="x", role="customer", name="Customer"
        )
        restaurant_user = User(
            email="restaurant@example.com", password_hash="x", role="restaurant", name="Restaurant"
        )
        rider_user = User(email="rider@example.com", password_hash="x", role="rider", name="Rider")
        session.add_all([customer, restaurant_user, rider_user])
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
            idempotency_key="state-1",
            status="PLACED",
            payment_status="pending",
        )
        session.add(order)
        await session.commit()

        restaurant_actor = CurrentUser(
            restaurant_user.id, "restaurant", "Restaurant", {"rest_id": restaurant.id}
        )

        from fastapi import HTTPException

        try:
            await transition(order, "ACCEPTED", restaurant_actor, session)
        except HTTPException as exc:
            assert exc.status_code == 409
            assert exc.detail["code"] == "PAYMENT_REQUIRED"

        order.payment_status = "succeeded"
        await transition(order, "ACCEPTED", restaurant_actor, session)
        await transition(order, "READY", restaurant_actor, session)

        rider_actor = CurrentUser(rider_user.id, "rider", "Rider", {"rid": "rider-id"})
        order.assigned_rider_id = "rider-id"
        await transition(order, "PICKED_UP", rider_actor, session)
        await transition(order, "DELIVERED", rider_actor, session)

        try:
            await transition(
                order, "PLACED", CurrentUser(customer.id, "customer", "Customer", {}), session
            )
        except HTTPException as exc:
            assert exc.status_code == 409
            assert exc.detail["code"] == "ILLEGAL_TRANSITION"

        await session.rollback()
