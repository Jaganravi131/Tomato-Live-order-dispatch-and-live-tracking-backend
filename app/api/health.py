from fastapi import APIRouter

router = APIRouter(tags=["health"])


@router.get("/health", summary="Health check", description="Liveness endpoint for hosting checks.")
async def health_check() -> dict[str, str]:
    return {"status": "ok"}
