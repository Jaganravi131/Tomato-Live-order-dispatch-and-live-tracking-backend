import hashlib
import hmac
import json
import time
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.db import get_db
from app.models.orders import Order, OrderEvent, Payment

router = APIRouter(tags=["payments"])


def _error(status_code: int, code: str, message: str, details=None) -> HTTPException:
    return HTTPException(
        status_code=status_code, detail={"code": code, "message": message, "details": details or []}
    )


def _signature(header: str | None, raw_body: bytes, secret: str) -> None:
    if not header:
        raise _error(400, "PAYMENT_SIGNATURE_INVALID", "Malformed payment signature")
    parts = {}
    for item in header.split(","):
        if "=" not in item:
            raise _error(400, "PAYMENT_SIGNATURE_INVALID", "Malformed payment signature")
        key, value = item.split("=", 1)
        parts[key.strip()] = value.strip()
    if "t" not in parts or "v1" not in parts:
        raise _error(400, "PAYMENT_SIGNATURE_INVALID", "Malformed payment signature")
    try:
        timestamp = int(parts["t"])
    except ValueError:
        raise _error(400, "PAYMENT_SIGNATURE_INVALID", "Malformed payment signature")
    if abs(time.time() - timestamp) > 300:
        raise _error(400, "PAYMENT_STALE_TIMESTAMP", "Payment webhook timestamp is stale")
    signed_payload = parts["t"].encode("ascii") + b"." + raw_body
    expected = hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, parts["v1"]):
        raise _error(400, "PAYMENT_SIGNATURE_INVALID", "Invalid payment signature")


@router.post(
    "/payments/webhook",
    summary="Payment provider webhook",
    description=(
        "HMAC-SHA256 signed over `{t}.{raw_body}` with `X-Signature: t=...,v1=...`, "
        "±300s window, idempotent per provider event id. Amount must be an integer matching "
        "the order total. Errors: 400 PAYMENT_SIGNATURE_INVALID, 400 PAYMENT_STALE_TIMESTAMP, "
        "400 PAYMENT_AMOUNT_MISMATCH, 400 VALIDATION_ERROR, 404 NOT_FOUND, "
        "503 DEPENDENCY_UNAVAILABLE."
    ),
)
async def payment_webhook(request: Request, session: AsyncSession = Depends(get_db)):
    raw_body = await request.body()
    settings = get_settings()
    if not settings.webhook_secret:
        raise _error(503, "DEPENDENCY_UNAVAILABLE", "Webhook secret is not configured")
    _signature(request.headers.get("X-Signature"), raw_body, settings.webhook_secret)

    try:
        body = json.loads(raw_body)
    except json.JSONDecodeError:
        raise _error(400, "VALIDATION_ERROR", "Malformed webhook JSON")

    if not isinstance(body, dict):
        raise _error(400, "VALIDATION_ERROR", "Webhook body must be a JSON object")

    event_id = body.get("id")
    event_type = body.get("type")
    data = body.get("data")
    if not isinstance(event_id, str) or not isinstance(data, dict):
        raise _error(400, "VALIDATION_ERROR", "Malformed webhook body")

    existing_payment = await session.scalar(
        select(Payment).where(Payment.provider_event_id == event_id)
    )
    if existing_payment:
        return {"received": True, "duplicate": True}

    if event_type != "payment.succeeded":
        raw_amount = data.get("amount", 0)
        ignored_amount = (
            raw_amount if isinstance(raw_amount, int) and not isinstance(raw_amount, bool) else 0
        )
        payment = Payment(
            order_id=None,
            provider_event_id=event_id,
            amount=ignored_amount,
            status="ignored",
            raw=body,
            received_at=datetime.now(UTC),
        )
        session.add(payment)
        await session.commit()
        return {"received": True}

    order_id = data.get("order_id")
    order = await session.scalar(select(Order).where(Order.id == str(order_id)))
    if order is None:
        raise _error(404, "NOT_FOUND", "Order not found")

    raw_amount = data.get("amount")
    if not isinstance(raw_amount, int) or isinstance(raw_amount, bool):
        raise _error(
            400,
            "VALIDATION_ERROR",
            "Payment amount must be an integer",
            [{"field": "amount", "issue": "integer_required"}],
        )
    amount = raw_amount

    if amount != order.total:
        payment = Payment(
            order_id=order.id,
            provider_event_id=event_id,
            amount=amount,
            status="rejected",
            raw=body,
            received_at=datetime.now(UTC),
        )
        session.add(payment)
        try:
            await session.commit()
        except IntegrityError:
            await session.rollback()
            return {"received": True, "duplicate": True}
        raise _error(
            400,
            "PAYMENT_AMOUNT_MISMATCH",
            "Payment amount does not match order total",
            [{"field": "amount", "expected": order.total, "received": amount}],
        )

    payment = Payment(
        order_id=order.id,
        provider_event_id=event_id,
        amount=amount,
        status="succeeded",
        raw=body,
        received_at=datetime.now(UTC),
    )

    try:
        session.add(payment)
        await session.flush()
        order.payment_status = "succeeded"
        session.add(
            OrderEvent(
                order_id=order.id,
                from_status=order.status,
                to_status=order.status,
                actor_role="admin",
                actor_id="payment-provider",
                at=datetime.now(UTC),
                meta={},
            )
        )
        await session.commit()
    except IntegrityError:
        await session.rollback()
        return {"received": True, "duplicate": True}

    await session.refresh(order)
    await session.refresh(payment)
    return {"received": True}
