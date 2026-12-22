from fastapi import APIRouter, Depends, Header, HTTPException, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.deps import CurrentUser, require_role
from app.db import get_db
from app.models.auth import Restaurant, Rider, User
from app.models.orders import Order
from app.schemas.orders import CreateOrderRequest, OrderResponse, StatusRequest
from app.services.state_machine import transition

router = APIRouter(tags=["orders"])


def _error(status_code: int, code: str, message: str, details=None) -> HTTPException:
    return HTTPException(
        status_code=status_code, detail={"code": code, "message": message, "details": details or []}
    )


@router.post("/orders", response_model=OrderResponse, status_code=status.HTTP_201_CREATED)
async def create_order(
    payload: CreateOrderRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    user: CurrentUser = Depends(require_role("customer", "admin")),
    session: AsyncSession = Depends(get_db),
):
    if idempotency_key is None or not idempotency_key.strip():
        raise _error(400, "MISSING_IDEMPOTENCY_KEY", "Idempotency-Key header is required")

    restaurant = await session.scalar(
        select(Restaurant).where(Restaurant.id == payload.restaurant_id)
    )
    if restaurant is None:
        raise _error(404, "NOT_FOUND", "Restaurant not found")

    if user.role == "admin":
        customer_id = payload.model_extra.get("customer_id") if payload.model_extra else None
        if not customer_id:
            raise _error(
                400,
                "VALIDATION_ERROR",
                "Admin order creation requires customer_id",
                [{"field": "customer_id", "issue": "required"}],
            )
    else:
        customer_id = user.user_id

    candidate_payload = payload.model_dump()
    existing = await session.scalar(
        select(Order).where(
            Order.customer_id == customer_id, Order.idempotency_key == idempotency_key
        )
    )
    if existing:
        existing_payload = {
            "restaurant_id": existing.restaurant_id,
            "delivery_lat": existing.delivery_lat,
            "delivery_lng": existing.delivery_lng,
            "total": existing.total,
        }
        if candidate_payload != existing_payload:
            raise _error(
                409, "IDEMPOTENCY_CONFLICT", "Idempotency key was used with a different payload"
            )
        replay = OrderResponse.model_validate(existing)
        return replay

    order = Order(
        customer_id=customer_id,
        restaurant_id=payload.restaurant_id,
        delivery_lat=payload.delivery_lat,
        delivery_lng=payload.delivery_lng,
        total=payload.total,
        status="PLACED",
        payment_status="pending",
        idempotency_key=idempotency_key,
    )
    session.add(order)
    try:
        await session.commit()
    except IntegrityError:
        await session.rollback()
        existing = await session.scalar(
            select(Order).where(
                Order.customer_id == customer_id, Order.idempotency_key == idempotency_key
            )
        )
        if existing is None:
            raise
        existing_payload = {
            "restaurant_id": existing.restaurant_id,
            "delivery_lat": existing.delivery_lat,
            "delivery_lng": existing.delivery_lng,
            "total": existing.total,
        }
        if candidate_payload != existing_payload:
            raise _error(
                409, "IDEMPOTENCY_CONFLICT", "Idempotency key was used with a different payload"
            )
        return OrderResponse.model_validate(existing)

    await session.refresh(order)
    return OrderResponse.model_validate(order)


@router.get("/orders/{order_id}", response_model=OrderResponse)
async def get_order(
    order_id: str,
    user: CurrentUser = Depends(require_role("customer", "restaurant", "rider", "admin")),
    session: AsyncSession = Depends(get_db),
):
    order = await session.scalar(select(Order).where(Order.id == order_id))
    if order is None:
        raise _error(404, "NOT_FOUND", "Order not found")

    allowed = user.role == "admin"
    if user.role == "customer":
        allowed = str(order.customer_id) == str(user.user_id)
    elif user.role == "restaurant":
        restaurant = await session.scalar(
            select(Restaurant).where(Restaurant.id == order.restaurant_id)
        )
        allowed = restaurant is not None and str(restaurant.user_id) == str(user.user_id)
    elif user.role == "rider":
        allowed = str(order.assigned_rider_id or "") == str(user.claims.get("rid") or "")

    if not allowed:
        raise _error(404, "NOT_FOUND", "Order not found")

    rider_summary = None
    eta_seconds = None
    if order.assigned_rider_id:
        rider = await session.scalar(select(Rider).where(Rider.id == order.assigned_rider_id))
        if rider:
            user_record = await session.scalar(select(User).where(User.id == rider.user_id))
            rider_summary = {"id": rider.id, "name": user_record.name if user_record else None}
            if order.status in {"READY", "PICKED_UP"}:
                eta_seconds = 900 if order.status == "READY" else 300

    data = {
        "id": order.id,
        "status": order.status,
        "total": order.total,
        "restaurant_id": order.restaurant_id,
        "payment_status": order.payment_status,
        "created_at": order.created_at,
        "assigned_rider_id": order.assigned_rider_id,
        "rider": rider_summary,
        "eta_seconds": eta_seconds,
        "delay_reason": order.delay_reason,
    }
    return OrderResponse.model_validate(data)


@router.post("/orders/{order_id}/status", response_model=OrderResponse)
async def change_order_status(
    order_id: str,
    payload: StatusRequest,
    user: CurrentUser = Depends(require_role("customer", "restaurant", "rider", "admin")),
    session: AsyncSession = Depends(get_db),
):
    order = await session.scalar(select(Order).where(Order.id == order_id))
    if order is None:
        raise _error(404, "NOT_FOUND", "Order not found")

    if user.role == "customer" and str(order.customer_id) != user.user_id:
        raise _error(404, "NOT_FOUND", "Order not found")

    if user.role == "restaurant":
        restaurant = await session.scalar(
            select(Restaurant).where(Restaurant.id == order.restaurant_id)
        )
        if restaurant is None or restaurant.user_id != user.user_id:
            raise _error(403, "FORBIDDEN", "Restaurant cannot change this order")

    if user.role == "rider" and payload.status not in {"PICKED_UP", "DELIVERED"}:
        raise _error(403, "FORBIDDEN", "Rider can only pick up or deliver")

    if user.role == "rider" and order.assigned_rider_id != user.claims.get("rid"):
        if str(order.assigned_rider_id or "") != str(user.claims.get("rid") or ""):
            raise _error(403, "FORBIDDEN", "Rider is not assigned to this order")

    await transition(order, payload.status, user, session, payload.reason)
    await session.commit()
    await session.refresh(order)
    from app.services.tracking import publish_status_and_eta

    await publish_status_and_eta(session, order, user.role)
    return OrderResponse.model_validate(order)
