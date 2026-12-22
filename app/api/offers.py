from datetime import UTC, datetime

from fastapi import APIRouter, Depends
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.deps import CurrentUser, require_role
from app.db import get_db
from app.models.orders import Offer
from app.services.dispatch import DispatchConflict, accept_offer

router = APIRouter(tags=["dispatch"])


def _http_error(code: str, message: str):
    from fastapi import HTTPException

    return HTTPException(
        status_code=409,
        detail={"code": code, "message": message, "details": []},
    )


@router.post("/riders/{rider_id}/offers/{offer_id}/accept")
async def accept_rider_offer(
    rider_id: str,
    offer_id: str,
    user: CurrentUser = Depends(require_role("rider")),
):
    actor_rider_id = user.claims.get("rid")
    if user.role == "rider" and str(actor_rider_id or "") != str(rider_id):
        from fastapi import HTTPException

        raise HTTPException(
            status_code=403,
            detail={
                "code": "RIDER_TOKEN_MISMATCH",
                "message": "Rider token does not match rider id",
                "details": [],
            },
        )
    try:
        return await accept_offer(rider_id=rider_id, offer_id=offer_id)
    except DispatchConflict as exc:
        raise _http_error(exc.code, exc.message)


@router.get("/riders/{rider_id}/offers")
async def list_rider_offers(
    rider_id: str,
    user: CurrentUser = Depends(require_role("rider")),
    session: AsyncSession = Depends(get_db),
):
    actor_rider_id = user.claims.get("rid")
    if user.role == "rider" and str(actor_rider_id or "") != str(rider_id):
        from fastapi import HTTPException

        raise HTTPException(
            status_code=403,
            detail={
                "code": "RIDER_TOKEN_MISMATCH",
                "message": "Rider token does not match rider id",
                "details": [],
            },
        )

    offers = (
        await session.scalars(
            select(Offer).where(
                Offer.rider_id == rider_id,
                Offer.status == "pending",
                Offer.expires_at > datetime.now(UTC),
            )
        )
    ).all()
    return {"offers": [{"offer_id": offer.id, "order_id": offer.order_id} for offer in offers]}
