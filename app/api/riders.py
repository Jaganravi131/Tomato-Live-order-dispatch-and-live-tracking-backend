from datetime import UTC, datetime

from fastapi import APIRouter, Depends, HTTPException

from app.core.deps import CurrentUser, require_role
from app.redis import get_client
from app.schemas.riders import RiderLocationRequest
from app.services.locations import ingest_location

router = APIRouter(tags=["riders"])


def _error(status_code: int, code: str, message: str, details=None) -> HTTPException:
    return HTTPException(
        status_code=status_code, detail={"code": code, "message": message, "details": details or []}
    )


@router.post("/riders/{rider_id}/location")
async def rider_location(
    rider_id: str,
    payload: RiderLocationRequest,
    user: CurrentUser = Depends(require_role("rider", "admin")),
):
    actor_rider_id = user.claims.get("rid")
    if user.role == "rider" and str(actor_rider_id or "") != str(rider_id):
        raise _error(403, "RIDER_TOKEN_MISMATCH", "Rider token does not match rider id")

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

    return {"ok": True, "last_seen_at": datetime.fromtimestamp(now, UTC).isoformat()}
