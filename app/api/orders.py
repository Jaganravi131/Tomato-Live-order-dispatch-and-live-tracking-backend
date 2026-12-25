import uuid
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, Header, HTTPException, status
from fastapi.responses import JSONResponse
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.deps import CurrentUser, require_role
from app.db import get_db
from app.models.auth import Restaurant, Rider, User
from app.models.orders import Order, OrderEvent
from app.schemas.orders import CreateOrderRequest, OrderResponse, StatusRequest
from app.services.state_machine import transition

router = APIRouter(tags=["orders"])


def _error(status_code: int, code: str, message: str, details=None) -> HTTPException:
    return HTTPException(
        status_code=status_code, detail={"code": code, "message": message, "details": details or []}
    )


@router.post(
    "/orders",
    response_model=OrderResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Place an order",
    description=(
        "Creates an order for the authenticated customer. `Idempotency-Key` is required: "
        "the same key with the same payload replays the original order "
        "(`Idempotent-Replayed: true`), a different payload returns 409. "
        "Errors: 400 MISSING_IDEMPOTENCY_KEY, 409 IDEMPOTENCY_CONFLICT, "
        "403 FORBIDDEN, 422 VALIDATION_ERROR."
    ),
)
async def create_order(
    payload: CreateOrderRequest,
    idempotency_key: str | None = Header(
        default=None,
        alias="Idempotency-Key",
        description="Client-generated unique key per order attempt.",
    ),
    user: CurrentUser = Depends(require_role("customer")),
    session: AsyncSession = Depends(get_db),
):
    if idempotency_key is None or not idempotency_key.strip():
        raise _error(400, "MISSING_IDEMPOTENCY_KEY", "Idempotency-Key header is required")

    restaurant = await session.scalar(
        select(Restaurant).where(Restaurant.id == payload.restaurant_id)
    )
    if restaurant is None:
        raise _error(404, "NOT_FOUND", "Restaurant not found")

    customer_id = user.user_id

    candidate_payload = payload.model_dump()
    existing = await session.scalar(
        select(Order).where(
            Order.customer_id == customer_id, Order.idempotency_key == idempotency_key
        )
    )
    if existing:
        if candidate_payload != {
            "restaurant_id": existing.restaurant_id,
            "delivery_lat": existing.delivery_lat,
            "delivery_lng": existing.delivery_lng,
            "total": existing.total,
        }:
            raise _error(
                409, "IDEMPOTENCY_CONFLICT", "Idempotency key was used with a different payload"
            )
        return JSONResponse(
            status_code=201,
            content=OrderResponse.model_validate(existing).model_dump(mode="json"),
            headers={"Idempotent-Replayed": "true"},
        )

    order_id = str(uuid.uuid4())
    placed_at = datetime.now(UTC)
    order = Order(
        id=order_id,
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
        return JSONResponse(
            status_code=201,
            content=OrderResponse.model_validate(existing).model_dump(mode="json"),
            headers={"Idempotent-Replayed": "true"},
        )

    session.add(
        OrderEvent(
            order_id=order.id,
            from_status=None,
            to_status="PLACED",
            actor_role=user.role,
            actor_id=user.user_id,
            at=placed_at,
            meta={},
        )
    )
    await session.commit()
    await session.refresh(order)
    return OrderResponse.model_validate(order)


@router.get(
    "/orders/{order_id}",
    response_model=OrderResponse,
    summary="Get one order",
    description=(
        "Returns the order with rider summary, ETA and delay reason when available. "
        "Visible to the owning customer, the order's restaurant, the assigned rider and admins. "
        "Errors: 401 UNAUTHORIZED, 404 NOT_FOUND (including orders the caller does not own)."
    ),
)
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
                from app.services.tracking import eta_payload

                restaurant = await session.scalar(
                    select(Restaurant).where(Restaurant.id == order.restaurant_id)
                )
                rider_position = (
                    (float(rider.last_lat), float(rider.last_lng))
                    if rider.last_lat is not None and rider.last_lng is not None
                    else None
                )
                eta_seconds = eta_payload(
                    status=order.status,
                    rider_position=rider_position,
                    rider_ewma_speed=rider.ewma_speed_kmh,
                    restaurant=(
                        (float(restaurant.lat), float(restaurant.lng)) if restaurant else None
                    ),
                    delivery=(float(order.delivery_lat), float(order.delivery_lng)),
                    created_at=order.created_at,
                    prep_minutes=int(getattr(restaurant, "prep_minutes", 10) or 10)
                    if restaurant
                    else 10,
                )["eta_seconds"]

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


@router.post(
    "/orders/{order_id}/status",
    response_model=OrderResponse,
    summary="Change order status",
    description=(
        "Applies one legal state-machine transition and writes an order event. "
        "Errors: 400 VALIDATION_ERROR, 401 UNAUTHORIZED, 403 FORBIDDEN, "
        "404 NOT_FOUND, 409 ILLEGAL_TRANSITION, 409 PAYMENT_REQUIRED."
    ),
)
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
