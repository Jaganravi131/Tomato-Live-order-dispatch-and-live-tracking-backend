from dataclasses import dataclass

import jwt
from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.core.security import decode_jwt
from app.services.rate_limit import allow_request

bearer = HTTPBearer(auto_error=False)


@dataclass(frozen=True)
class CurrentUser:
    user_id: str
    role: str
    name: str
    claims: dict


def _unauthorized(
    code: str = "UNAUTHORIZED", message: str = "Authentication required"
) -> HTTPException:
    return HTTPException(status_code=401, detail={"code": code, "message": message, "details": []})


async def get_current_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer),
) -> CurrentUser:
    if credentials is None or credentials.scheme.lower() != "bearer":
        raise _unauthorized()
    try:
        claims = decode_jwt(credentials.credentials)
    except jwt.ExpiredSignatureError:
        raise _unauthorized("TOKEN_EXPIRED", "Token expired")
    except jwt.InvalidTokenError:
        raise _unauthorized()

    user_id = claims.get("sub")
    role = claims.get("role")
    name = claims.get("name")
    if not isinstance(user_id, str) or role not in {"customer", "restaurant", "rider", "admin"}:
        raise _unauthorized()
    if not isinstance(name, str):
        name = ""

    await allow_request("global", user_id)

    # Stateless JWT auth: signature/expiry/role are verified above. Skipping a
    # per-request DB user lookup keeps the free-tier worker responsive under load.
    return CurrentUser(user_id=user_id, role=role, name=name, claims=claims)


def require_role(*allowed_roles: str):
    async def dependency(user: CurrentUser = Depends(get_current_user)) -> CurrentUser:
        if user.role not in allowed_roles:
            raise HTTPException(
                status_code=403,
                detail={
                    "code": "FORBIDDEN",
                    "message": "Role is not allowed to perform this action",
                    "details": [
                        {"field": "role", "issue": f"requires {' or '.join(allowed_roles)}"}
                    ],
                },
            )
        return user

    return dependency
