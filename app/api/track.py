import asyncio
import json

import jwt
from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import StreamingResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import decode_jwt
from app.db import get_db
from app.models.auth import Restaurant, User
from app.models.orders import Order
from app.services.tracking import build_tracking_snapshot

router = APIRouter(tags=["tracking"])
bearer = HTTPBearer(auto_error=False)


def _unauthorized(code="UNAUTHORIZED", message="Authentication required"):
    return HTTPException(status_code=401, detail={"code": code, "message": message, "details": []})


@router.get(
    "/orders/{order_id}/track",
    summary="Track an order over SSE",
    description=(
        "Server-sent events: `snapshot`, `location`, `status`, `eta` plus a `: ping` "
        "heartbeat every 15s. Auth via `Authorization: Bearer` or `?token=` "
        "(EventSource cannot set headers). Errors: 401 UNAUTHORIZED/TOKEN_EXPIRED, 404 NOT_FOUND."
    ),
    responses={200: {"content": {"text/event-stream": {}}}},
)
async def track_order(
    order_id: str,
    token: str | None = Query(default=None),
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer),
    session: AsyncSession = Depends(get_db),
):
    raw_token = token
    if raw_token is None and credentials is not None:
        raw_token = credentials.credentials
    if raw_token is None:
        raise _unauthorized()

    try:
        claims = decode_jwt(raw_token)
    except jwt.ExpiredSignatureError:
        raise _unauthorized("TOKEN_EXPIRED", "Token expired")
    except jwt.InvalidTokenError:
        raise _unauthorized()

    user_id = claims.get("sub")
    role = claims.get("role")
    if not isinstance(user_id, str) or role not in {"customer", "restaurant", "rider", "admin"}:
        raise _unauthorized()

    user = await session.scalar(select(User).where(User.id == user_id))
    if user is None or user.role != role:
        raise _unauthorized()

    order = await session.scalar(select(Order).where(Order.id == order_id))
    if order is None:
        raise HTTPException(
            status_code=404,
            detail={"code": "NOT_FOUND", "message": "Order not found", "details": []},
        )

    allowed = role == "admin"
    if role == "customer":
        allowed = str(order.customer_id) == str(user_id)
    elif role == "restaurant":
        restaurant = await session.scalar(
            select(Restaurant).where(Restaurant.id == order.restaurant_id)
        )
        allowed = restaurant is not None and str(restaurant.user_id) == str(user_id)
    elif role == "rider":
        allowed = str(order.assigned_rider_id or "") == str(claims.get("rid") or "")

    if not allowed:
        raise HTTPException(
            status_code=404,
            detail={"code": "NOT_FOUND", "message": "Order not found", "details": []},
        )

    async def stream():
        pubsub = None
        try:
            from app.redis import get_client

            try:
                pubsub = get_client().pubsub()
                await pubsub.subscribe(f"order:{order_id}:chan")
            except Exception:
                pubsub = None

            yield "retry: 3000\n\n"
            snapshot = await build_tracking_snapshot(session, order)
            yield f"event: snapshot\ndata: {json.dumps(snapshot, separators=(',', ':'))}\n\n"

            heartbeat_interval = 15.0
            while True:
                if pubsub is not None:
                    try:
                        message = await asyncio.wait_for(
                            pubsub.get_message(ignore_subscribe_messages=True), timeout=1.0
                        )
                    except TimeoutError:
                        message = None
                else:
                    await asyncio.sleep(1.0)
                    message = None

                if message and message.get("data"):
                    raw = message["data"]
                    if isinstance(raw, bytes):
                        raw = raw.decode("utf-8")
                    try:
                        payload = json.loads(raw)
                        yield f"event: {payload['event']}\ndata: {json.dumps(payload['data'], separators=(',', ':'))}\n\n"
                    except (json.JSONDecodeError, KeyError, TypeError):
                        continue

                heartbeat_interval -= 1.0
                if heartbeat_interval <= 0:
                    yield ": ping\n\n"
                    heartbeat_interval = 15.0
        finally:
            if pubsub is not None:
                try:
                    await pubsub.unsubscribe(f"order:{order_id}:chan")
                    await pubsub.aclose()
                except Exception:
                    pass

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
