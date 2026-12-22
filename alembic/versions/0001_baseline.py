"""Baseline for existing production and fresh databases.

Revision ID: 0001_baseline
Revises:
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op
from app.models import auth as _auth_models  # noqa: F401
from app.models import orders as _order_models  # noqa: F401
from app.models.base import Base

revision = "0001_baseline"
down_revision = None
branch_labels = None
depends_on = None


def _model_dialect(bind):
    if bind.dialect.name == "postgresql":
        return postgresql.dialect()
    return bind.dialect


def _default_sql(column: sa.Column, type_sql: str, dialect) -> str | None:
    default = column.server_default if column.server_default is not None else column.default
    if default is None:
        return None
    arg = getattr(default, "arg", None)
    if isinstance(arg, sa.sql.elements.TextClause):
        return str(arg)
    if isinstance(arg, bool):
        literal = "true" if arg else "false"
    elif isinstance(arg, (int, float)):
        literal = str(arg)
    elif isinstance(arg, str):
        literal = "'" + arg.replace("'", "''") + "'"
    else:
        return None
    if isinstance(column.type, sa.Enum) and dialect.name == "postgresql":
        return f"{literal}::{type_sql}"
    return literal


def _add_missing_columns(bind, table: sa.Table) -> list[str]:
    existing = {column["name"] for column in sa.inspect(bind).get_columns(table.name)}
    dialect = _model_dialect(bind)
    preparer = bind.dialect.identifier_preparer
    added: list[str] = []
    for column in table.columns:
        if column.name in existing:
            continue
        if bind.dialect.name == "postgresql" and isinstance(column.type, sa.Enum):
            column.type.create(bind, checkfirst=True)
        # Always compile column DDL from the model's real SQLAlchemy type.
        type_sql = column.type.compile(dialect=dialect)
        ddl = (
            f"ALTER TABLE {preparer.quote(table.name)} "
            f"ADD COLUMN {preparer.quote(column.name)} {type_sql}"
        )
        default_sql = _default_sql(column, type_sql, bind.dialect)
        if not column.nullable:
            ddl += f" NOT NULL DEFAULT {default_sql}" if default_sql else " NOT NULL"
        elif default_sql:
            ddl += f" DEFAULT {default_sql}"
        bind.exec_driver_sql(ddl)
        added.append(column.name)
    return added


def upgrade() -> None:
    bind = op.get_bind()

    # Create missing tables directly from model metadata so fresh databases get
    # the exact model columns, native enums, constraints, and indexes.
    for table in Base.metadata.sorted_tables:
        table.create(bind=bind, checkfirst=True)

    existing_tables = set(sa.inspect(bind).get_table_names())
    for table in Base.metadata.sorted_tables:
        if table.name in existing_tables:
            _add_missing_columns(bind, table)

    # Every schema change after this baseline requires a new Alembic revision.


def downgrade() -> None:
    pass
