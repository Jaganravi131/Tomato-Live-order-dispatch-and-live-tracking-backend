import os
import sqlite3
import subprocess
import sys
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.models.auth import Rider


def _run_alembic(database_url: str, target: str = "head") -> subprocess.CompletedProcess:
    env = os.environ.copy()
    env["DATABASE_URL"] = database_url
    return subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", target],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def test_baseline_revision_fresh_sqlite(tmp_path):
    db_file = tmp_path / "fresh.db"
    result = _run_alembic(f"sqlite+aiosqlite:///{db_file}")
    assert result.returncode == 0, result.stderr

    connection = sqlite3.connect(db_file)
    tables = {
        row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")
    }
    assert {
        "users",
        "restaurants",
        "riders",
        "orders",
        "order_events",
        "payments",
        "jobs",
    }.issubset(tables)


def test_existing_riders_table_is_upgraded(tmp_path):
    db_file = tmp_path / "stale.db"
    connection = sqlite3.connect(db_file)
    connection.execute("CREATE TABLE users (id VARCHAR PRIMARY KEY, email VARCHAR)")
    connection.execute(
        "CREATE TABLE riders (id VARCHAR PRIMARY KEY, user_id VARCHAR, capacity INTEGER)"
    )
    connection.execute(
        "CREATE TABLE restaurants (id VARCHAR PRIMARY KEY, user_id VARCHAR, name VARCHAR, lat FLOAT, lng FLOAT)"
    )
    connection.commit()
    connection.close()

    result = _run_alembic(f"sqlite+aiosqlite:///{db_file}")
    assert result.returncode == 0, result.stderr

    connection = sqlite3.connect(db_file)
    columns = {row[1] for row in connection.execute("PRAGMA table_info(riders)")}
    assert {
        "active_load",
        "status",
        "last_seen_at",
        "last_lat",
        "last_lng",
        "ewma_speed_kmh",
    }.issubset(columns)
    connection.close()


@pytest.mark.asyncio
async def test_prod_like_riders_status_upgrades_and_sweeper_query_runs(tmp_path):
    db_file = tmp_path / "prodlike.db"
    url = f"sqlite+aiosqlite:///{db_file}"
    # Produce a 0001 schema, where SQLite stores the enum as VARCHAR.
    result = _run_alembic(url, "0001_baseline")
    assert result.returncode == 0, result.stderr
    connection = sqlite3.connect(db_file)
    assert connection.execute("SELECT version_num FROM alembic_version").fetchone() == (
        "0001_baseline",
    )
    old_seen = (datetime.now(UTC) - timedelta(minutes=5)).strftime("%Y-%m-%d %H:%M:%S.%f")
    connection.execute(
        "INSERT INTO riders "
        "(id, user_id, capacity, active_load, status, last_seen_at, last_lat, last_lng, ewma_speed_kmh) "
        "VALUES (?, ?, 1, 1, ?, ?, 12.9, 77.6, 20.0)",
        ("rider-old", "user-1", "online", old_seen),
    )
    connection.commit()
    connection.close()

    result = _run_alembic(url)
    assert result.returncode == 0, result.stderr

    engine = create_async_engine(url)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with session_factory() as session:
            cutoff = datetime.now(UTC) - timedelta(seconds=60)
            riders = (
                await session.scalars(
                    select(Rider).where(Rider.status == "online", Rider.last_seen_at < cutoff)
                )
            ).all()
            assert [rider.id for rider in riders] == ["rider-old"]
    finally:
        await engine.dispose()


def test_alembic_env_reuses_app_engine_factory():
    source = open("alembic/env.py", encoding="utf-8").read()
    assert "from app.db import dispose_engine, get_engine" in source
    assert "connectable = get_engine()" in source
    assert "async_engine_from_config" not in source
    assert "create_engine(" not in source


def test_missing_columns_helper_compiles_model_types_for_postgres():
    source = open("alembic/versions/0001_baseline.py", encoding="utf-8").read()
    assert "postgresql.dialect()" in source
    assert "column.type.compile(dialect=dialect)" in source
    assert "ADD COLUMN" in source
    assert "information_schema" not in source


V3_INDEXES = {
    "ix_jobs_status_run_at",
    "ix_offers_rider_id_status",
    "ix_orders_status",
    "ix_orders_assigned_rider_id",
    "ix_order_events_order_id_at",
}


def test_v3_indexes_exist_after_fresh_upgrade(tmp_path):
    db_file = tmp_path / "v3_indexes.db"
    result = _run_alembic(f"sqlite+aiosqlite:///{db_file}")
    assert result.returncode == 0, result.stderr

    connection = sqlite3.connect(db_file)
    indexes = {
        row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='index'")
    }
    connection.close()
    assert V3_INDEXES.issubset(indexes)


def test_v3_indexes_revision_uses_create_index_if_not_exists():
    source = open("alembic/versions/0005_worker_indexes.py", encoding="utf-8").read()
    for name in V3_INDEXES:
        assert f"CREATE INDEX IF NOT EXISTS {name}" in source


@pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"),
    reason="TEST_DATABASE_URL is required for real PostgreSQL migration proof",
)
@pytest.mark.asyncio
async def test_all_migrations_upgrade_on_real_postgresql():
    from sqlalchemy import text

    url = os.environ["TEST_DATABASE_URL"]
    engine_url = url.replace("postgresql://", "postgresql+asyncpg://", 1)
    result = _run_alembic(url, "0004_tracking_prep_minutes")
    assert result.returncode == 0, result.stderr

    engine = create_async_engine(engine_url)
    try:
        async with engine.begin() as connection:
            for name in V3_INDEXES:
                await connection.execute(text(f"DROP INDEX IF EXISTS {name}"))
    finally:
        await engine.dispose()

    result = _run_alembic(url)
    assert result.returncode == 0, result.stderr

    engine = create_async_engine(engine_url)
    try:
        async with engine.connect() as connection:
            enums = set(
                (
                    await connection.execute(
                        text(
                            "SELECT typname FROM pg_type WHERE typname IN "
                            "('assignment_status', 'offer_status', 'rider_status')"
                        )
                    )
                ).scalars()
            )
            assert {"assignment_status", "offer_status", "rider_status"}.issubset(enums)

            indexes = set(
                (
                    await connection.execute(
                        text(
                            "SELECT indexname FROM pg_indexes "
                            "WHERE tablename IN ('assignments', 'offers')"
                        )
                    )
                ).scalars()
            )
            assert "uq_assignment_active_order" in indexes
            assert "uq_offer_pending_order" in indexes

            worker_indexes = set(
                (
                    await connection.execute(
                        text(
                            "SELECT indexname FROM pg_indexes "
                            "WHERE tablename IN ('jobs', 'orders', 'offers', 'order_events')"
                        )
                    )
                ).scalars()
            )
            assert V3_INDEXES.issubset(worker_indexes)

            offer_columns = set(
                (
                    await connection.execute(
                        text(
                            "SELECT column_name FROM information_schema.columns "
                            "WHERE table_name = 'offers'"
                        )
                    )
                ).scalars()
            )
            assert "batch_with" in offer_columns
    finally:
        await engine.dispose()


def test_tracking_revision_adds_prep_minutes():
    source = open("alembic/versions/0004_tracking_prep_minutes.py", encoding="utf-8").read()
    assert '"prep_minutes" not in columns' in source
    assert 'server_default="10"' in source


def test_dispatch_revision_adds_assignments_and_offers():
    source = open("alembic/versions/0003_dispatch_assignments_offers.py", encoding="utf-8").read()
    assert "CREATE UNIQUE INDEX uq_assignment_active_order" in source
    assert "CREATE UNIQUE INDEX uq_offer_pending_order" in source
    assert '"assignments"' in source
    assert '"offers"' in source
    assert "CREATE TYPE IF NOT EXISTS" not in source
    assert "FROM pg_type WHERE typname" in source


def test_enum_repair_revision_uses_model_types_and_rider_status_cast():
    source = open("alembic/versions/0002_fix_enum_and_column_types.py", encoding="utf-8").read()
    assert "column.type.create(bind, checkfirst=True)" in source
    assert "USING status::rider_status" in source
    assert "column.type.compile(dialect=dialect)" in source
    assert "RIDER_HELPER_COLUMNS" in source


def _run_alembic_downgrade(database_url: str, target: str) -> subprocess.CompletedProcess:
    env = os.environ.copy()
    env["DATABASE_URL"] = database_url
    return subprocess.run(
        [sys.executable, "-m", "alembic", "downgrade", target],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def test_offer_batch_with_migration_upgrade_downgrade_sqlite(tmp_path):
    db_file = tmp_path / "batch_with.db"
    url = f"sqlite+aiosqlite:///{db_file}"

    assert _run_alembic(url, "head").returncode == 0
    connection = sqlite3.connect(db_file)
    columns = {row[1] for row in connection.execute("PRAGMA table_info(offers)")}
    indexes = {
        row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='index'")
    }
    connection.close()
    assert "batch_with" in columns
    assert "uq_offer_pending_order" in indexes
    assert "ix_offers_rider_id_status" in indexes

    down = _run_alembic_downgrade(url, "0005_worker_indexes")
    assert down.returncode == 0, down.stderr
    connection = sqlite3.connect(db_file)
    columns_after_down = {row[1] for row in connection.execute("PRAGMA table_info(offers)")}
    indexes_after_down = {
        row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='index'")
    }
    connection.close()
    assert "batch_with" not in columns_after_down
    assert "uq_offer_pending_order" in indexes_after_down
    assert "ix_offers_rider_id_status" in indexes_after_down

    reup = _run_alembic(url, "head")
    assert reup.returncode == 0, reup.stderr
    connection = sqlite3.connect(db_file)
    columns_reup = {row[1] for row in connection.execute("PRAGMA table_info(offers)")}
    connection.close()
    assert "batch_with" in columns_reup
