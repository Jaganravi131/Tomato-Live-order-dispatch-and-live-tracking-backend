import logging
import random
import uuid
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.security import encode_jwt, hash_password
from app.db import get_db
from app.models.auth import Restaurant, Rider, User
from app.schemas.eval import (
    EvalActorsRequest,
    EvalActorsResponse,
    EvalCustomer,
    EvalRestaurant,
    EvalRider,
)

router = APIRouter(tags=["eval"])
logger = logging.getLogger("tomato.eval")

EVAL_TOKEN_TTL_HOURS = 48
# Riders are clustered within ~1 km of the requested point.
RIDER_SPREAD_DEGREES = 0.009
VENUE_SPREAD_DEGREES = 0.01


def _disabled() -> HTTPException:
    return HTTPException(
        status_code=404,
        detail={"code": "EVAL_DISABLED", "message": "Eval hooks are disabled", "details": []},
    )


def _offset(near: float, spread: float) -> float:
    return near + random.uniform(-spread, spread)


@router.post(
    "/eval/actors",
    response_model=EvalActorsResponse,
    summary="Create eval actors (riders, restaurants, customers)",
    description=(
        "Test-harness hook, only available when EVAL_ENABLED=true. "
        "Creates actors clustered near the supplied point and returns ready-to-use JWTs (48h). "
        "Errors: 404 EVAL_DISABLED when the flag is off, 422 VALIDATION_ERROR for bad input."
    ),
)
async def create_eval_actors(
    payload: EvalActorsRequest, session: AsyncSession = Depends(get_db)
) -> EvalActorsResponse:
    if not get_settings().eval_enabled:
        raise _disabled()

    password_hash = hash_password(uuid.uuid4().hex)
    now = datetime.now(UTC)
    run_id = uuid.uuid4().hex[:8]

    rider_records: list[dict] = []
    restaurant_records: list[dict] = []
    customer_records: list[dict] = []

    for index in range(payload.riders):
        user = User(
            id=str(uuid.uuid4()),
            email=f"eval-rider-{run_id}-{index}@example.com",
            password_hash=password_hash,
            role="rider",
            name=f"Eval Rider {index}",
        )
        lat = _offset(payload.near.lat, RIDER_SPREAD_DEGREES)
        lng = _offset(payload.near.lng, RIDER_SPREAD_DEGREES)
        rider = Rider(
            id=str(uuid.uuid4()),
            user_id=user.id,
            capacity=payload.rider_capacity,
            active_load=0,
            status="online",
            last_seen_at=now,
            last_lat=lat,
            last_lng=lng,
            ewma_speed_kmh=20.0,
        )
        session.add_all([user, rider])
        rider_records.append(
            {"id": rider.id, "user_id": user.id, "name": user.name, "lat": lat, "lng": lng}
        )

    for index in range(payload.restaurants):
        user = User(
            id=str(uuid.uuid4()),
            email=f"eval-restaurant-{run_id}-{index}@example.com",
            password_hash=password_hash,
            role="restaurant",
            name=f"Eval Restaurant {index}",
        )
        restaurant = Restaurant(
            id=str(uuid.uuid4()),
            user_id=user.id,
            name=f"Eval Restaurant {index}",
            lat=_offset(payload.near.lat, VENUE_SPREAD_DEGREES),
            lng=_offset(payload.near.lng, VENUE_SPREAD_DEGREES),
            prep_minutes=1,
        )
        session.add_all([user, restaurant])
        restaurant_records.append({"id": restaurant.id, "user_id": user.id, "name": user.name})

    for index in range(payload.customers):
        user = User(
            id=str(uuid.uuid4()),
            email=f"eval-customer-{run_id}-{index}@example.com",
            password_hash=password_hash,
            role="customer",
            name=f"Eval Customer {index}",
        )
        session.add(user)
        customer_records.append({"id": user.id, "name": user.name})

    await session.commit()

    if rider_records:
        try:
            from app import redis as redis_module
            from app.services import locations

            client = redis_module.get_client()
            for record in rider_records:
                await locations.ingest_location(
                    client,
                    record["id"],
                    record["lat"],
                    record["lng"],
                    speed=20.0,
                    heading=0.0,
                )
        except Exception:
            logger.warning("eval actor Redis GEO seeding failed", exc_info=True)

    riders = [
        EvalRider(
            id=record["id"],
            capacity=payload.rider_capacity,
            token=encode_jwt(
                user_id=record["user_id"],
                role="rider",
                name=record["name"],
                ttl_hours=EVAL_TOKEN_TTL_HOURS,
                rid=record["id"],
                actor="rider",
            ),
        )
        for record in rider_records
    ]
    restaurants = [
        EvalRestaurant(
            id=record["id"],
            token=encode_jwt(
                user_id=record["user_id"],
                role="restaurant",
                name=record["name"],
                ttl_hours=EVAL_TOKEN_TTL_HOURS,
                rest_id=record["id"],
                actor="restaurant",
            ),
        )
        for record in restaurant_records
    ]
    customers = [
        EvalCustomer(
            id=record["id"],
            token=encode_jwt(
                user_id=record["id"],
                role="customer",
                name=record["name"],
                ttl_hours=EVAL_TOKEN_TTL_HOURS,
                cust_id=record["id"],
                actor="customer",
            ),
        )
        for record in customer_records
    ]
    return EvalActorsResponse(riders=riders, restaurants=restaurants, customers=customers)
