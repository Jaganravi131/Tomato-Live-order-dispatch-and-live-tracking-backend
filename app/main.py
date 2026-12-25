import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import HTMLResponse

from app import db, redis
from app.api import auth, eval, health, offers, orders, payments, riders, support, track
from app.api.auth import ensure_admin
from app.core.errors import register_error_handlers
from app.models import auth as _auth_models  # noqa: F401
from app.models import orders as _order_models  # noqa: F401
from app.services.dispatch import run_worker_forever
from app.services.locations import location_loops

logger = logging.getLogger("tomato.startup")


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    logger.info("startup: database check starting")
    try:
        await db.check_database(timeout_seconds=5.0)
        logger.info("startup: db ok")
    except Exception as exc:
        logger.exception("startup: db failed: %s", exc)
        raise

    try:
        logger.info("startup: create tables starting (fresh DB fallback)")
        await db.create_tables(timeout_seconds=5.0)
        logger.info(
            "startup: tables ok: users restaurants riders orders order_events payments jobs"
        )
        rider_columns = await db.log_riders_columns(timeout_seconds=5.0)
        logger.info("startup: riders columns=%s", rider_columns)
    except Exception as exc:
        logger.exception("startup: table creation failed: %s", exc)
        raise

    try:
        logger.info("startup: admin seed starting")
        async with db.get_session_factory()() as session:
            await ensure_admin(session)
        logger.info("startup: admin ok")
    except Exception as exc:
        logger.exception("startup: admin seed failed: %s", exc)
        raise

    try:
        logger.info("startup: redis check starting")
        await redis.check_redis(timeout_seconds=5.0)
        logger.info("startup: redis ok")
    except Exception as exc:
        logger.exception("startup: redis unavailable; continuing degraded: %s", exc)

    stop_locations = asyncio.Event()
    stop_dispatch = asyncio.Event()
    location_task = None
    worker_task = None
    try:
        logger.info("startup: redis location loops starting")
        location_task = asyncio.create_task(location_loops(stop_locations))
        worker_task = asyncio.create_task(run_worker_forever(stop_dispatch))
        logger.info("startup: location loops and dispatch worker started")
        yield
    finally:
        stop_locations.set()
        stop_dispatch.set()
        if location_task is not None:
            await location_task
        if worker_task is not None:
            await worker_task
        await db.dispose_engine()
        await redis.close_client()


def _require_idempotency_header(schema: dict) -> None:
    """Contract: Idempotency-Key is required on POST /api/orders.

    Runtime keeps returning 400 MISSING_IDEMPOTENCY_KEY (contract error code),
    so the header stays optional at the framework layer and is marked required
    only in the published OpenAPI document.
    """
    operation = schema.get("paths", {}).get("/api/orders", {}).get("post")
    if not operation:
        return
    for parameter in operation.get("parameters", []):
        if parameter.get("in") == "header" and parameter.get("name") == "Idempotency-Key":
            parameter["required"] = True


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

    @app.get("/", include_in_schema=False, response_class=HTMLResponse)
    async def root() -> str:
        return (
            "<!doctype html>"
            '<html lang="en"><head><meta charset="utf-8">'
            "<title>Tomato Live</title>"
            "<style>"
            "body{font-family:system-ui,sans-serif;max-width:42rem;margin:4rem auto;padding:0 1rem;color:#111}"
            "a{color:#c0392b;text-decoration:none}a:hover{text-decoration:underline}"
            "ul{line-height:1.8}"
            "</style></head><body>"
            "<h1>Tomato Live</h1>"
            "<p>Order dispatch and live tracking backend.</p>"
            "<ul>"
            '<li><a href="/docs">API Documentation (/docs)</a></li>'
            '<li><a href="/health">Health Check (/health)</a></li>'
            '<li><a href="https://github.com/Jaganravi131/Tomato-Live-order-dispatch-and-live-tracking-backend">'
            "GitHub Repository</a></li>"
            "</ul></body></html>"
        )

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

    default_openapi = app.openapi

    def custom_openapi() -> dict:
        if app.openapi_schema is None:
            app.openapi_schema = default_openapi()
            _require_idempotency_header(app.openapi_schema)
        return app.openapi_schema

    app.openapi = custom_openapi
    return app


app = create_app()
