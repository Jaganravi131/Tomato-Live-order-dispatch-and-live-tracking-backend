import os
import sqlite3
import subprocess
import sys


def test_baseline_revision_fresh_sqlite(tmp_path, monkeypatch):
    db_file = tmp_path / "fresh.db"
    monkeypatch.setenv("DATABASE_URL", f"sqlite+aiosqlite:///{db_file}")

    env = os.environ.copy()
    env["DATABASE_URL"] = f"sqlite:///{db_file}"
    result = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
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


def test_existing_riders_table_is_upgraded(tmp_path, monkeypatch):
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

    env = os.environ.copy()
    env["DATABASE_URL"] = f"sqlite:///{db_file}"
    result = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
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


def test_stale_riders_schema_strategy_is_check_first():
    source = open("alembic/versions/0001_baseline.py", encoding="utf-8").read()
    assert "table_names = sa.inspect(bind).get_table_names()" in source
    assert 'if "riders" not in table_names:' in source
    assert (
        'current = {column["name"] for column in sa.inspect(bind).get_columns("riders")}' in source
    )
    assert 'if "active_load" not in current' in source
    assert 'if "status" not in current' in source
    assert 'if "last_seen_at" not in current' in source
