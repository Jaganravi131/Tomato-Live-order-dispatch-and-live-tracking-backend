from app.db import _async_database_url


def test_neon_postgres_url_uses_asyncpg_driver() -> None:
    url = _async_database_url(
        "postgresql://user:password@db.example/neondb?sslmode=require&channel_binding=require"
    )

    assert url.drivername == "postgresql+asyncpg"
    assert url.query == {}


def test_sqlite_url_does_not_use_asyncpg_ssl() -> None:
    url = _async_database_url("sqlite+aiosqlite:///:memory:")

    assert url.drivername == "sqlite+aiosqlite"
    assert url.query == {}


def test_explicit_asyncpg_driver_is_preserved() -> None:
    url = _async_database_url("postgresql+asyncpg://user:password@db.example/neondb")

    assert url.drivername == "postgresql+asyncpg"
