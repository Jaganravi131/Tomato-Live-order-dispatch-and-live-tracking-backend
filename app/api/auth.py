from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import encode_jwt, hash_password, verify_password
from app.db import get_db
from app.models.auth import Restaurant, Rider, User
from app.schemas.auth import AuthResponse, LoginRequest, RegisterRequest

router = APIRouter(tags=["auth"])


def _http_error(status_code: int, code: str, message: str, details=None) -> HTTPException:
    return HTTPException(
        status_code=status_code, detail={"code": code, "message": message, "details": details or []}
    )


@router.post(
    "/auth/register",
    response_model=AuthResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Register an account",
    description=(
        "Creates a user with one of the four roles and returns a JWT. "
        "Errors: 409 VALIDATION_ERROR (email already registered), 422 VALIDATION_ERROR."
    ),
)
async def register(
    payload: RegisterRequest, session: AsyncSession = Depends(get_db)
) -> AuthResponse:
    email = str(payload.email).lower()
    existing = await session.scalar(select(User).where(User.email == email))
    if existing:
        raise _http_error(
            409,
            "VALIDATION_ERROR",
            "Email is already registered",
            [{"field": "email", "issue": "already exists"}],
        )

    user = User(
        email=email,
        password_hash=hash_password(payload.password),
        role=payload.role,
        name=payload.name,
    )
    session.add(user)
    await session.flush()

    if payload.role == "restaurant":
        session.add(
            Restaurant(user_id=user.id, name=payload.name, lat=payload.lat, lng=payload.lng)
        )
    elif payload.role == "rider":
        session.add(Rider(user_id=user.id, capacity=payload.capacity or 1, active_load=0))

    try:
        await session.commit()
    except IntegrityError:
        await session.rollback()
        raise _http_error(
            409,
            "VALIDATION_ERROR",
            "Email is already registered",
            [{"field": "email", "issue": "already exists"}],
        )

    await session.refresh(user)
    rid = None
    rest_id = None
    if user.role == "rider":
        rider = await session.scalar(select(Rider).where(Rider.user_id == user.id))
        rid = rider.id if rider else None
    elif user.role == "restaurant":
        restaurant = await session.scalar(select(Restaurant).where(Restaurant.user_id == user.id))
        rest_id = restaurant.id if restaurant else None
    return AuthResponse(
        access_token=encode_jwt(
            user_id=user.id, role=user.role, name=user.name, rid=rid, rest_id=rest_id
        ),
        role=user.role,
        id=user.id,
    )


@router.post(
    "/auth/login",
    response_model=AuthResponse,
    summary="Log in",
    description="Exchanges email and password for a 24h JWT. Errors: 401 UNAUTHORIZED.",
)
async def login(payload: LoginRequest, session: AsyncSession = Depends(get_db)) -> AuthResponse:
    email = str(payload.email).lower()
    user = await session.scalar(select(User).where(User.email == email))
    if user is None or not verify_password(payload.password, user.password_hash):
        raise _http_error(401, "UNAUTHORIZED", "Invalid email or password")

    rid = None
    rest_id = None
    if user.role == "rider":
        rider = await session.scalar(select(Rider).where(Rider.user_id == user.id))
        rid = rider.id if rider else None
    elif user.role == "restaurant":
        restaurant = await session.scalar(select(Restaurant).where(Restaurant.user_id == user.id))
        rest_id = restaurant.id if restaurant else None
    return AuthResponse(
        access_token=encode_jwt(
            user_id=user.id, role=user.role, name=user.name, rid=rid, rest_id=rest_id
        ),
        role=user.role,
        id=user.id,
    )


async def ensure_admin(session: AsyncSession) -> None:
    from app.core.config import get_settings

    settings = get_settings()
    if not settings.admin_email or not settings.admin_password:
        return
    email = settings.admin_email.lower()
    existing = await session.scalar(select(User).where(User.email == email))
    if existing:
        return
    session.add(
        User(
            email=email,
            password_hash=hash_password(settings.admin_password),
            role="admin",
            name="Admin",
        )
    )
    await session.commit()
