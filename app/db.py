import asyncio
import ssl
from collections.abc import AsyncIterator
from functools import lru_cache

from sqlalchemy.engine import URL, make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import get_settings
from app.models.base import Base


def _async_database_url(database_url: str) -> URL:
    url = make_url(database_url)
    if url.drivername in {"postgres", "postgresql"}:
        url = url.set(drivername="postgresql+asyncpg")
    if url.drivername == "postgresql+asyncpg":
        query = dict(url.query)
        query.pop("channel_binding", None)
        query.pop("sslmode", None)
        url = url.set(query=query)
    return url


@lru_cache
def get_engine():
    database_url = get_settings().database_url
    if not database_url:
        raise RuntimeError("DATABASE_URL is not configured")
    async_url = _async_database_url(database_url)
    engine_kwargs = {}
    if async_url.drivername == "postgresql+asyncpg":
        engine_kwargs["connect_args"] = {"ssl": _postgres_ssl(database_url)}
        # Concurrent dispatch workers and HTTP requests share this pool.
        engine_kwargs["pool_size"] = 10
        engine_kwargs["max_overflow"] = 20
        engine_kwargs["pool_recycle"] = 300
        engine_kwargs["pool_pre_ping"] = False
    return create_async_engine(async_url, **engine_kwargs)


def _postgres_ssl(database_url: str):
    """Resolve asyncpg ssl arg from the URL's sslmode.

    Hosted Postgres (Neon) requires TLS; local/CI Postgres usually has no TLS
    and rejects an SSL upgrade, so an unset sslmode lets asyncpg negotiate
    ("prefer") instead of forcing a TLS context.
    """
    sslmode = str(make_url(database_url).query.get("sslmode") or "").lower()
    if sslmode in {"disable", "allow"}:
        return False
    if sslmode in {"require", "verify-ca", "verify-full"}:
        return ssl.create_default_context()
    return "prefer"


@lru_cache
def get_session_factory() -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(get_engine(), expire_on_commit=False)


async def get_db() -> AsyncIterator[AsyncSession]:
    async with get_session_factory()() as session:
        yield session


async def check_database(timeout_seconds: float = 5.0) -> None:
    async def check() -> None:
        engine = get_engine()
        async with engine.connect() as connection:
            await connection.exec_driver_sql("SELECT 1")

    await asyncio.wait_for(check(), timeout=timeout_seconds)


async def log_riders_columns(timeout_seconds: float = 5.0) -> list[str]:
    async def inspect_columns() -> list[str]:
        from sqlalchemy import inspect

        engine = get_engine()
        async with engine.connect() as connection:

            def columns(sync_connection):
                inspector = inspect(sync_connection)
                if "riders" not in inspector.get_table_names():
                    return []
                return sorted(column["name"] for column in inspector.get_columns("riders"))

            return await connection.run_sync(columns)

    columns = await asyncio.wait_for(inspect_columns(), timeout=timeout_seconds)
    return columns


async def create_tables(timeout_seconds: float = 5.0) -> None:
    async def create() -> None:
        engine = get_engine()
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)

    await asyncio.wait_for(create(), timeout=timeout_seconds)


async def dispose_engine() -> None:
    if get_engine.cache_info().currsize:
        await get_engine().dispose()
        get_engine.cache_clear()
        get_session_factory.cache_clear()
