"""Repair native enum columns and helper-added rider columns on PostgreSQL.

Revision ID: 0002_enum_column_types
Revises: 0001_baseline
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op
from app.models import auth as _auth_models  # noqa: F401
from app.models import orders as _order_models  # noqa: F401
from app.models.base import Base

revision = "0002_enum_column_types"
down_revision = "0001_baseline"
branch_labels = None
depends_on = None

RIDER_HELPER_COLUMNS = (
    "active_load",
    "status",
    "last_seen_at",
    "last_lat",
    "last_lng",
    "ewma_speed_kmh",
)


def upgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        return

    dialect = postgresql.dialect()
    preparer = bind.dialect.identifier_preparer
    existing_tables = set(sa.inspect(bind).get_table_names())

    # Ensure every native enum type declared by the models exists.
    for table in Base.metadata.sorted_tables:
        if table.name not in existing_tables:
            continue
        for column in table.columns:
            if isinstance(column.type, sa.Enum):
                column.type.create(bind, checkfirst=True)

    # Audit all model enum columns and convert any VARCHAR/implicit columns to
    # the native PostgreSQL enum type declared by the model.
    for table in Base.metadata.sorted_tables:
        if table.name not in existing_tables:
            continue
        existing_columns = {column["name"] for column in sa.inspect(bind).get_columns(table.name)}
        table_sql = preparer.quote(table.name)
        for column in table.columns:
            if not isinstance(column.type, sa.Enum) or column.name not in existing_columns:
                continue
            column_sql = preparer.quote(column.name)
            enum_sql = column.type.compile(dialect=dialect)
            bind.exec_driver_sql(f"ALTER TABLE {table_sql} ALTER COLUMN {column_sql} DROP DEFAULT")
            if table.name == "riders" and column.name == "status":
                bind.exec_driver_sql(
                    f"ALTER TABLE {table_sql} ALTER COLUMN {column_sql} "
                    f"TYPE {enum_sql} USING status::rider_status"
                )
            else:
                bind.exec_driver_sql(
                    f"ALTER TABLE {table_sql} ALTER COLUMN {column_sql} "
                    f"TYPE {enum_sql} USING CAST({column_sql} AS {enum_sql})"
                )

    # Audit all columns added by the S3 missing-columns helper against the
    # model's compiled PostgreSQL types (numbers, floats, timestamps, enums).
    riders = Base.metadata.tables["riders"]
    rider_columns = {column["name"] for column in sa.inspect(bind).get_columns("riders")}
    for name in RIDER_HELPER_COLUMNS:
        if name not in rider_columns or name == "status":
            continue
        column = riders.columns[name]
        type_sql = column.type.compile(dialect=dialect)
        column_sql = preparer.quote(name)
        bind.exec_driver_sql(
            f"ALTER TABLE riders ALTER COLUMN {column_sql} "
            f"TYPE {type_sql} USING CAST({column_sql} AS {type_sql})"
        )


def downgrade() -> None:
    pass
