from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app import db, redis
from app.api import auth, eval, health, offers, orders, payments, riders, support, track
from app.api.auth import ensure_admin
from app.core.errors import register_error_handlers
from app.models.base import Base


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    engine = db.get_engine()
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    async with db.get_session_factory()() as session:
        await ensure_admin(session)
    try:
        yield
    finally:
        await db.dispose_engine()
        await redis.close_client()


def create_app() -> FastAPI:
    app = FastAPI(
        title="Tomato Live API",
        version="0.1.0",
        docs_url="/docs",
        openapi_url="/api/openapi.json",
        redoc_url=None,
        lifespan=lifespan,
    )
    register_error_handlers(app)

    for router in (
        auth.router,
        orders.router,
        riders.router,
        offers.router,
        payments.router,
        support.router,
        eval.router,
        track.router,
        health.router,
    ):
        app.include_router(router, prefix="/api" if router is not health.router else "")

    return app


app = create_app()
