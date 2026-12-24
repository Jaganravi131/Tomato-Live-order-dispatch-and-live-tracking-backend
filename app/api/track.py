import asyncio
import json
import logging
import time
from datetime import UTC, datetime

import jwt
from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import StreamingResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.security import decode_jwt
from app.db import get_db, get_session_factory
from app.models.auth import Restaurant, Rider, User
from app.models.orders import Order, OrderEvent
from app.services.tracking import build_tracking_snapshot

logger = logging.getLogger("tomato.track")
router = APIRouter(tags=["tracking"])
bearer = HTTPBearer(auto_error=False)
POLL_INTERVAL_SECONDS = 3.0
HEARTBEAT_INTERVAL_SECONDS = 15.0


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

    bind = session.bind
    poll_factory = (
        async_sessionmaker(bind, expire_on_commit=False)
        if bind is not None
        else get_session_factory()
    )
    snapshot = await build_tracking_snapshot(session, order)
    # Release the DB connection before opening the long-lived SSE stream so
    # concurrent viewers never pin connections from the shared pool.
    await session.close()

    async def stream():
        pubsub = None
        polling = False
        redis_warned = False
        try:
            from app.redis import get_client

            try:
                pubsub = get_client().pubsub()
                await pubsub.subscribe(f"order:{order_id}:chan")
            except Exception as exc:
                pubsub = None
                polling = True
                logger.warning(
                    "SSE pubsub unavailable for order=%s; using Postgres polling: %s",
                    order_id,
                    exc,
                )
                redis_warned = True

            yield "retry: 3000\n\n"
            yield f"event: snapshot\ndata: {json.dumps(snapshot, separators=(',', ':'))}\n\n"

            last_status = snapshot["order"]["status"]
            snapshot_rider = snapshot.get("rider") or {}
            last_rider_key = (
                (
                    snapshot_rider.get("id"),
                    snapshot_rider.get("lat"),
                    snapshot_rider.get("lng"),
                )
                if snapshot_rider.get("id")
                and snapshot_rider.get("lat") is not None
                and snapshot_rider.get("lng") is not None
                else None
            )
            last_poll = time.monotonic()
            last_heartbeat = time.monotonic()
            while True:
                if not polling:
                    try:
                        message = await asyncio.wait_for(
                            pubsub.get_message(ignore_subscribe_messages=True), timeout=1.0
                        )
                    except TimeoutError:
                        message = None
                    except Exception as exc:
                        polling = True
                        if not redis_warned:
                            logger.warning(
                                "SSE pubsub failed for order=%s; switching to Postgres polling: %s",
                                order_id,
                                exc,
                            )
                            redis_warned = True
                        if pubsub is not None:
                            try:
                                await pubsub.unsubscribe(f"order:{order_id}:chan")
                                await pubsub.aclose()
                            except Exception:
                                pass
                            pubsub = None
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
                    if not polling:
                        await asyncio.sleep(0.05)
                else:
                    now_mono = time.monotonic()
                    if now_mono - last_poll >= POLL_INTERVAL_SECONDS:
                        last_poll = now_mono
                        events: list[tuple[str, dict]] = []
                        async with poll_factory() as poll_session:
                            polled_order = await poll_session.scalar(
                                select(Order).where(Order.id == order_id)
                            )
                            if polled_order is not None:
                                polled_snapshot = await build_tracking_snapshot(
                                    poll_session, polled_order
                                )
                                latest_event = await poll_session.scalar(
                                    select(OrderEvent)
                                    .where(OrderEvent.order_id == order_id)
                                    .order_by(OrderEvent.at.desc(), OrderEvent.id.desc())
                                    .limit(1)
                                )
                                polled_rider = None
                                if polled_order.assigned_rider_id:
                                    polled_rider = await poll_session.scalar(
                                        select(Rider).where(
                                            Rider.id == polled_order.assigned_rider_id
                                        )
                                    )
                                now_iso = datetime.now(UTC).isoformat()
                                new_status = polled_snapshot["order"]["status"]
                                changed = False
                                if new_status != last_status:
                                    actor_role = (
                                        latest_event.actor_role
                                        if latest_event is not None
                                        else "system"
                                    )
                                    events.append(
                                        (
                                            "status",
                                            {
                                                "status": new_status,
                                                "at": now_iso,
                                                "actor_role": actor_role,
                                            },
                                        )
                                    )
                                    last_status = new_status
                                    changed = True
                                rider_obj = polled_snapshot.get("rider") or {}
                                rider_id_value = rider_obj.get("id")
                                rider_lat = rider_obj.get("lat")
                                rider_lng = rider_obj.get("lng")
                                new_rider_key = (
                                    (rider_id_value, rider_lat, rider_lng)
                                    if rider_id_value
                                    and rider_lat is not None
                                    and rider_lng is not None
                                    else None
                                )
                                if new_rider_key is not None and new_rider_key != last_rider_key:
                                    speed_kmh = (
                                        float(polled_rider.ewma_speed_kmh or 0.0)
                                        if polled_rider is not None
                                        else 0.0
                                    )
                                    events.append(
                                        (
                                            "location",
                                            {
                                                "rider_id": rider_id_value,
                                                "lat": rider_lat,
                                                "lng": rider_lng,
                                                "speed_kmh": speed_kmh,
                                                "at": now_iso,
                                            },
                                        )
                                    )
                                    last_rider_key = new_rider_key
                                    changed = True
                                if new_rider_key is None:
                                    last_rider_key = None
                                if changed:
                                    events.append(("eta", polled_snapshot["eta"]))
                        for event_name, data in events:
                            yield f"event: {event_name}\ndata: {json.dumps(data, separators=(',', ':'))}\n\n"
                    await asyncio.sleep(1.0)

                now_hb = time.monotonic()
                if now_hb - last_heartbeat >= HEARTBEAT_INTERVAL_SECONDS:
                    last_heartbeat = now_hb
                    yield ": ping\n\n"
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
