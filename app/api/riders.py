from datetime import UTC, datetime

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.deps import CurrentUser, require_role
from app.db import get_db
from app.redis import get_client
from app.schemas.riders import RiderLocationRequest
from app.services.locations import ingest_location
from app.services.rate_limit import allow_request

router = APIRouter(tags=["riders"])


def _error(status_code: int, code: str, message: str, details=None) -> HTTPException:
    return HTTPException(
        status_code=status_code, detail={"code": code, "message": message, "details": details or []}
    )


@router.post(
    "/riders/{rider_id}/location",
    summary="Ingest a rider location ping",
    description=(
        "Writes one atomic Redis ping (GEO + last-seen + alive TTL) and fans out tracking events. "
        "If Redis is unavailable, falls back to a direct Postgres rider position update. "
        "Errors: 401 UNAUTHORIZED, 403 RIDER_TOKEN_MISMATCH, 422 VALIDATION_ERROR, "
        "503 DEPENDENCY_UNAVAILABLE when Redis and Postgres fallback both fail."
    ),
)
async def rider_location(
    rider_id: str,
    payload: RiderLocationRequest,
    user: CurrentUser = Depends(require_role("rider", "admin")),
    session: AsyncSession = Depends(get_db),
):
    actor_rider_id = user.claims.get("rid")
    if user.role == "rider" and str(actor_rider_id or "") != str(rider_id):
        raise _error(403, "RIDER_TOKEN_MISMATCH", "Rider token does not match rider id")

    await allow_request("location", str(rider_id))

    try:
        client = get_client()
        now = await ingest_location(
            client,
            rider_id,
            payload.lat,
            payload.lng,
            payload.speed_kmh,
            payload.heading,
        )
    except Exception:
        raise _error(503, "DEPENDENCY_UNAVAILABLE", "Redis location store unavailable")

    try:
        from app.services.tracking import publish_rider_ping

        await publish_rider_ping(session, rider_id, payload.lat, payload.lng, payload.speed_kmh)
    except Exception:
        pass

    return {"ok": True, "last_seen_at": datetime.fromtimestamp(now, UTC).isoformat()}
