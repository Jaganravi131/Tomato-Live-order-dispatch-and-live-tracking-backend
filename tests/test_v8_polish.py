"""Prove-first regression tests for V8 polish (replay 201 parity + terminal ETA)."""

from datetime import UTC, datetime

import pytest
from httpx import ASGITransport, AsyncClient

from app.core.security import encode_jwt
from app.db import get_db
from app.main import create_app
from app.models.auth import Restaurant, User
from app.services.tracking import eta_payload


@pytest.mark.asyncio
async def test_order_idempotent_replay_returns_201_with_header_and_matching_body(test_db):
    app = create_app()

    async def override_db():
        async with test_db() as session:
            yield session

    app.dependency_overrides[get_db] = override_db

    async with test_db() as setup:
        customer = User(
            email="v8-replay-c@example.com",
            password_hash="unused",
            role="customer",
            name="Customer",
        )
        rest_user = User(
            email="v8-replay-r@example.com",
            password_hash="unused",
            role="restaurant",
            name="Restaurant",
        )
        setup.add_all([customer, rest_user])
        await setup.flush()
        restaurant = Restaurant(user_id=rest_user.id, name="Rest", lat=12.9, lng=77.6)
        setup.add(restaurant)
        await setup.commit()
        customer_id = customer.id
        restaurant_id = restaurant.id

    token = encode_jwt(user_id=customer_id, role="customer", name="Customer")
    headers = {"Authorization": f"Bearer {token}", "Idempotency-Key": "v8-replay-key"}
    payload = {
        "restaurant_id": restaurant_id,
        "delivery_lat": 12.9,
        "delivery_lng": 77.6,
        "total": 500,
    }

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        first = await client.post("/api/orders", headers=headers, json=payload)
        replay = await client.post("/api/orders", headers=headers, json=payload)

    assert first.status_code == 201, first.text
    assert replay.status_code == 201, replay.text
    assert replay.headers.get("Idempotent-Replayed") == "true"
    assert replay.json()["id"] == first.json()["id"]
    assert replay.json() == first.json()


def test_terminal_order_eta_is_zero():
    now = datetime.now(UTC)
    for status in ("DELIVERED", "CANCELLED"):
        eta = eta_payload(
            status=status,
            rider_position=(12.905, 77.605),
            rider_ewma_speed=20.0,
            restaurant=(12.9, 77.6),
            delivery=(12.92, 77.62),
            created_at=now,
            prep_minutes=10,
        )
        assert eta["phase"] == status.lower()
        assert eta["eta_seconds"] == 0
        assert eta["distance_remaining_m"] == 0.0
        assert eta["basis"] == "terminal state"


@pytest.mark.asyncio
async def test_root_route_returns_200_with_landing_links():
    app = create_app()
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/")

    assert response.status_code == 200
    body = response.text
    assert "Tomato Live" in body
    assert "/docs" in body
    assert "/health" in body
    assert (
        "https://github.com/Jaganravi131/Tomato-Live-order-dispatch-and-live-tracking-backend"
        in body
    )
