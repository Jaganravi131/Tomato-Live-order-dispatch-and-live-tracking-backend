from datetime import UTC, datetime

from fastapi import APIRouter, Depends, Request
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


@router.post(
    "/riders/{rider_id}/offers/{offer_id}/accept",
    summary="Accept a dispatch offer",
    description=(
        "Atomically claims the offer, the order and one unit of rider capacity in a single "
        "transaction (order locked before rider). Errors: 401 UNAUTHORIZED, "
        "403 RIDER_TOKEN_MISMATCH, 409 OFFER_EXPIRED, 409 OFFER_NOT_PENDING, "
        "409 ORDER_ALREADY_ASSIGNED, 409 CAPACITY_EXCEEDED."
    ),
)
async def accept_rider_offer(
    rider_id: str,
    offer_id: str,
    request: Request,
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
        factory = getattr(request.app.state, "session_factory", None)
        return await accept_offer(rider_id=rider_id, offer_id=offer_id, session_factory=factory)
    except DispatchConflict as exc:
        raise _http_error(exc.code, exc.message)


@router.get(
    "/riders/{rider_id}/offers",
    summary="List pending offers for a rider",
    description=(
        "Returns only pending, unexpired offers as `{offer_id, order_id}` items. "
        "Errors: 401 UNAUTHORIZED, 403 RIDER_TOKEN_MISMATCH."
    ),
)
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
        await session.execute(
            select(Offer.id, Offer.order_id).where(
                Offer.rider_id == rider_id,
                Offer.status == "pending",
                Offer.expires_at > datetime.now(UTC),
            )
        )
    ).all()
    return {
        "offers": [{"offer_id": offer_id, "order_id": order_id} for offer_id, order_id in offers]
    }
