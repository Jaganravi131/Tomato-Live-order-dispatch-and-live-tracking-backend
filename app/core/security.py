from datetime import UTC, datetime, timedelta
from uuid import UUID

import bcrypt
import jwt

from app.core.config import get_settings


def hash_password(password: str) -> str:
    return bcrypt.hashpw(password.encode("utf-8"), bcrypt.gensalt()).decode("utf-8")


def verify_password(password: str, password_hash: str) -> bool:
    return bcrypt.checkpw(password.encode("utf-8"), password_hash.encode("utf-8"))


def encode_jwt(
    *,
    user_id: str,
    role: str,
    name: str,
    ttl_hours: int | None = None,
    rid: str | None = None,
    rest_id: str | None = None,
    cust_id: str | None = None,
    actor: str | None = None,
) -> str:
    settings = get_settings()
    if not settings.jwt_secret:
        raise RuntimeError("JWT_SECRET is not configured")
    ttl = ttl_hours if ttl_hours is not None else settings.jwt_ttl_hours
    now = datetime.now(UTC)
    payload = {
        "sub": str(user_id),
        "role": role,
        "name": name,
        "iat": now,
        "exp": now + timedelta(hours=ttl),
    }
    if rid is not None:
        payload["rid"] = rid
    if rest_id is not None:
        payload["rest_id"] = rest_id
    if cust_id is not None:
        payload["cust_id"] = cust_id
    if actor is not None:
        payload["actor"] = actor
    return jwt.encode(payload, settings.jwt_secret, algorithm="HS256")


def decode_jwt(token: str) -> dict:
    settings = get_settings()
    if not settings.jwt_secret:
        raise RuntimeError("JWT_SECRET is not configured")
    return jwt.decode(token, settings.jwt_secret, algorithms=["HS256"])


def is_uuid(value: str) -> bool:
    try:
        UUID(value)
        return True
    except (TypeError, ValueError):
        return False
