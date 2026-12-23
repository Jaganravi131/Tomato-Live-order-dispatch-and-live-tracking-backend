from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.deps import CurrentUser, require_role
from app.db import get_db
from app.schemas.support import SupportAnswer, SupportQuestion
from app.services.ai_tools import Caller
from app.services.rate_limit import allow_request
from app.services.support import answer_question

router = APIRouter(tags=["support"])


@router.post(
    "/support/ask",
    response_model=SupportAnswer,
    summary="Ask the support agent",
    description=(
        "Tool-calling support agent scoped to the caller's own orders, with a deterministic "
        "fallback when the LLM is unavailable. Errors: 401 UNAUTHORIZED, 422 VALIDATION_ERROR."
    ),
)
async def ask_support(
    payload: SupportQuestion,
    user: CurrentUser = Depends(require_role("customer", "restaurant", "rider", "admin")),
    session: AsyncSession = Depends(get_db),
) -> SupportAnswer:
    await allow_request("support", str(user.user_id))
    caller = Caller(
        user_id=str(user.user_id),
        role=user.role,
        rider_id=str(user.claims.get("rid") or "") or None,
        restaurant_id=str(user.claims.get("rest_id") or "") or None,
    )
    result = await answer_question(
        session,
        caller,
        question=payload.question,
        order_id=payload.order_id,
    )
    return SupportAnswer.model_validate(result)
