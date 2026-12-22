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

    riders: list[EvalRider] = []
    restaurants: list[EvalRestaurant] = []
    customers: list[EvalCustomer] = []

    for index in range(payload.riders):
        user = User(
            email=f"eval-rider-{run_id}-{index}@example.com",
            password_hash=password_hash,
            role="rider",
            name=f"Eval Rider {index}",
        )
        session.add(user)
        await session.flush()
        rider = Rider(
            user_id=user.id,
            capacity=payload.rider_capacity,
            active_load=0,
            status="online",
            last_seen_at=now,
            last_lat=_offset(payload.near.lat, RIDER_SPREAD_DEGREES),
            last_lng=_offset(payload.near.lng, RIDER_SPREAD_DEGREES),
            ewma_speed_kmh=20.0,
        )
        session.add(rider)
        await session.flush()
        riders.append(
            EvalRider(
                id=rider.id,
                capacity=payload.rider_capacity,
                token=encode_jwt(
                    user_id=user.id,
                    role="rider",
                    name=user.name,
                    ttl_hours=EVAL_TOKEN_TTL_HOURS,
                    rid=rider.id,
                    actor="rider",
                ),
            )
        )

    for index in range(payload.restaurants):
        user = User(
            email=f"eval-restaurant-{run_id}-{index}@example.com",
            password_hash=password_hash,
            role="restaurant",
            name=f"Eval Restaurant {index}",
        )
        session.add(user)
        await session.flush()
        restaurant = Restaurant(
            user_id=user.id,
            name=f"Eval Restaurant {index}",
            lat=_offset(payload.near.lat, VENUE_SPREAD_DEGREES),
            lng=_offset(payload.near.lng, VENUE_SPREAD_DEGREES),
            prep_minutes=1,
        )
        session.add(restaurant)
        await session.flush()
        restaurants.append(
            EvalRestaurant(
                id=restaurant.id,
                token=encode_jwt(
                    user_id=user.id,
                    role="restaurant",
                    name=user.name,
                    ttl_hours=EVAL_TOKEN_TTL_HOURS,
                    rest_id=restaurant.id,
                    actor="restaurant",
                ),
            )
        )

    for index in range(payload.customers):
        user = User(
            email=f"eval-customer-{run_id}-{index}@example.com",
            password_hash=password_hash,
            role="customer",
            name=f"Eval Customer {index}",
        )
        session.add(user)
        await session.flush()
        customers.append(
            EvalCustomer(
                id=user.id,
                token=encode_jwt(
                    user_id=user.id,
                    role="customer",
                    name=user.name,
                    ttl_hours=EVAL_TOKEN_TTL_HOURS,
                    cust_id=user.id,
                    actor="customer",
                ),
            )
        )

    await session.commit()
    return EvalActorsResponse(riders=riders, restaurants=restaurants, customers=customers)
