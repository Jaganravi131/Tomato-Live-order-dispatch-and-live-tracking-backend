import hashlib
import hmac
import json
import time

import pytest
from httpx import ASGITransport, AsyncClient

from app.core.config import get_settings
from app.db import get_db
from app.main import create_app
from app.models.auth import Restaurant, User
from app.models.orders import Order, Payment


def signed_body(secret: str, timestamp: int, body: object) -> tuple[bytes, str]:
    raw = json.dumps(body, separators=(",", ":")).encode("utf-8")
    signature = hmac.new(
        secret.encode("utf-8"), str(timestamp).encode("ascii") + b"." + raw, hashlib.sha256
    ).hexdigest()
    return raw, f"t={timestamp},v1={signature}"


@pytest.mark.asyncio
async def test_webhook_valid_forged_stale_duplicate(test_db, monkeypatch):
    monkeypatch.setenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
    get_settings.cache_clear()

    app = create_app()

    async def override_db():
        async with test_db() as session:
            yield session

    app.dependency_overrides[get_db] = override_db

    async with test_db() as setup:
        customer = User(
            email="pay-customer@example.com",
            password_hash="unused",
            role="customer",
            name="Customer",
        )
        restaurant_user = User(
            email="pay-rest@example.com",
            password_hash="unused",
            role="restaurant",
            name="Restaurant",
        )
        setup.add_all([customer, restaurant_user])
        await setup.flush()
        restaurant = Restaurant(user_id=restaurant_user.id, name="Rest", lat=12.9, lng=77.6)
        setup.add(restaurant)
        await setup.flush()
        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            delivery_lat=12.9,
            delivery_lng=77.6,
            total=500,
            idempotency_key="pay-1",
            status="PLACED",
            payment_status="pending",
        )
        setup.add(order)
        await setup.commit()
        order_id = order.id

    body = {
        "id": "evt-1",
        "type": "payment.succeeded",
        "data": {"order_id": order_id, "amount": 500},
    }
    raw, signature = signed_body("whsec_aiopen_r2_test", int(time.time()), body)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        forged = await client.post(
            "/api/payments/webhook",
            content=raw,
            headers={"X-Signature": signature.replace("v1=", "v1=bad")},
        )
        assert forged.status_code == 400
        assert forged.json()["error"]["code"] == "PAYMENT_SIGNATURE_INVALID"

        stale_raw, stale_signature = signed_body(
            "whsec_aiopen_r2_test", int(time.time()) - 301, body
        )
        stale = await client.post(
            "/api/payments/webhook", content=stale_raw, headers={"X-Signature": stale_signature}
        )
        assert stale.status_code == 400
        assert stale.json()["error"]["code"] == "PAYMENT_STALE_TIMESTAMP"

        valid = await client.post(
            "/api/payments/webhook", content=raw, headers={"X-Signature": signature}
        )
        assert valid.status_code == 200
        duplicate = await client.post(
            "/api/payments/webhook", content=raw, headers={"X-Signature": signature}
        )
        assert duplicate.status_code == 200
        assert duplicate.json()["duplicate"] is True

    async with test_db() as session:
        from sqlalchemy import func, select

        payment_count = await session.scalar(
            select(func.count()).select_from(Payment).where(Payment.provider_event_id == "evt-1")
        )
        stored_order = await session.scalar(select(Order).where(Order.id == order_id))
        assert payment_count == 1
        assert stored_order.payment_status == "succeeded"


@pytest.mark.asyncio
async def test_webhook_rejects_non_object_json(test_db, monkeypatch):
    monkeypatch.setenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
    get_settings.cache_clear()

    app = create_app()

    async def override_db():
        async with test_db() as session:
            yield session

    app.dependency_overrides[get_db] = override_db
    raw, signature = signed_body("whsec_aiopen_r2_test", int(time.time()), [])

    async with AsyncClient(
        transport=ASGITransport(app=app, raise_app_exceptions=False), base_url="http://test"
    ) as client:
        response = await client.post(
            "/api/payments/webhook", content=raw, headers={"X-Signature": signature}
        )

    assert response.status_code == 400, response.text
    assert response.json()["error"]["code"] == "VALIDATION_ERROR"
