"""Baseline for existing production and fresh databases.

Revision ID: 0001_baseline
Revises:
"""

import sqlalchemy as sa

from alembic import op

revision = "0001_baseline"
down_revision = None
branch_labels = None
depends_on = None


def _columns(table: str) -> set[str]:
    inspector = sa.inspect(op.get_bind())
    if table not in inspector.get_table_names():
        return set()
    return {column["name"] for column in inspector.get_columns(table)}


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)

    # Existing tables are updated check-first. This is a stamp-compatible baseline
    # for databases created by S0/S1/S2/S3; every future schema change needs a new revision.
    if "users" not in inspector.get_table_names():
        op.create_table(
            "users",
            sa.Column("id", sa.String(36), primary_key=True),
            sa.Column("email", sa.String(320), nullable=False, unique=True),
            sa.Column("password_hash", sa.String(255), nullable=False),
            sa.Column("role", sa.String(32), nullable=False),
            sa.Column("name", sa.String(200), nullable=False),
            sa.Column(
                "created_at",
                sa.DateTime(timezone=True),
                server_default=sa.text("now()"),
                nullable=False,
            ),
        )

    if "restaurants" not in inspector.get_table_names():
        op.create_table(
            "restaurants",
            sa.Column("id", sa.String(36), primary_key=True),
            sa.Column("user_id", sa.String(36), sa.ForeignKey("users.id"), nullable=False),
            sa.Column("name", sa.String(200), nullable=False),
            sa.Column("lat", sa.Float(), nullable=False),
            sa.Column("lng", sa.Float(), nullable=False),
        )

    table_names = sa.inspect(bind).get_table_names()
    if "riders" not in table_names:
        op.create_table(
            "riders",
            sa.Column("id", sa.String(36), primary_key=True),
            sa.Column("user_id", sa.String(36), sa.ForeignKey("users.id"), nullable=False),
            sa.Column("capacity", sa.Integer(), nullable=False, server_default="2"),
            sa.Column("active_load", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("status", sa.String(32), nullable=False, server_default="offline"),
            sa.Column("last_seen_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("last_lat", sa.Float(), nullable=True),
            sa.Column("last_lng", sa.Float(), nullable=True),
            sa.Column("ewma_speed_kmh", sa.Float(), nullable=False, server_default="20"),
        )
    else:
        current = {column["name"] for column in sa.inspect(bind).get_columns("riders")}
        if "active_load" not in current:
            bind.exec_driver_sql(
                "ALTER TABLE riders ADD COLUMN active_load INTEGER NOT NULL DEFAULT 0"
            )
        if "status" not in current:
            bind.exec_driver_sql(
                "ALTER TABLE riders ADD COLUMN status VARCHAR NOT NULL DEFAULT 'offline'"
            )
        if "last_seen_at" not in current:
            bind.exec_driver_sql(
                "ALTER TABLE riders ADD COLUMN last_seen_at TIMESTAMP WITH TIME ZONE"
            )
        if "last_lat" not in current:
            bind.exec_driver_sql("ALTER TABLE riders ADD COLUMN last_lat FLOAT")
        if "last_lng" not in current:
            bind.exec_driver_sql("ALTER TABLE riders ADD COLUMN last_lng FLOAT")
        if "ewma_speed_kmh" not in current:
            bind.exec_driver_sql(
                "ALTER TABLE riders ADD COLUMN ewma_speed_kmh FLOAT NOT NULL DEFAULT 20"
            )

    if "orders" not in inspector.get_table_names():
        op.create_table(
            "orders",
            sa.Column("id", sa.String(36), primary_key=True),
            sa.Column("customer_id", sa.String(36), sa.ForeignKey("users.id"), nullable=False),
            sa.Column(
                "restaurant_id", sa.String(36), sa.ForeignKey("restaurants.id"), nullable=False
            ),
            sa.Column("delivery_lat", sa.Float(), nullable=False),
            sa.Column("delivery_lng", sa.Float(), nullable=False),
            sa.Column("status", sa.String(32), nullable=False, server_default="PLACED"),
            sa.Column("total", sa.Integer(), nullable=False),
            sa.Column("payment_status", sa.String(32), nullable=False, server_default="pending"),
            sa.Column(
                "assigned_rider_id", sa.String(36), sa.ForeignKey("riders.id"), nullable=True
            ),
            sa.Column("idempotency_key", sa.Text(), nullable=False),
            sa.Column("cancel_reason", sa.Text(), nullable=True),
            sa.Column("delay_reason", sa.Text(), nullable=True),
            sa.Column(
                "created_at",
                sa.DateTime(timezone=True),
                server_default=sa.text("now()"),
                nullable=False,
            ),
            sa.Column(
                "updated_at",
                sa.DateTime(timezone=True),
                server_default=sa.text("now()"),
                nullable=False,
            ),
            sa.UniqueConstraint(
                "customer_id", "idempotency_key", name="uq_order_customer_idempotency"
            ),
        )

    if "order_events" not in inspector.get_table_names():
        op.create_table(
            "order_events",
            sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
            sa.Column("order_id", sa.String(36), sa.ForeignKey("orders.id"), nullable=False),
            sa.Column("from_status", sa.String(32), nullable=True),
            sa.Column("to_status", sa.String(32), nullable=False),
            sa.Column("actor_role", sa.String(32), nullable=False),
            sa.Column("actor_id", sa.String(36), nullable=False),
            sa.Column(
                "at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False
            ),
            sa.Column("meta", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
        )

    if "jobs" not in inspector.get_table_names():
        op.create_table(
            "jobs",
            sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
            sa.Column("type", sa.String(64), nullable=False),
            sa.Column("payload", sa.JSON(), nullable=False, server_default=sa.text("'{}'")),
            sa.Column(
                "run_at",
                sa.DateTime(timezone=True),
                server_default=sa.text("now()"),
                nullable=False,
            ),
            sa.Column("status", sa.String(32), nullable=False, server_default="pending"),
            sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("locked_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("locked_by", sa.String(128), nullable=True),
            sa.Column("last_error", sa.Text(), nullable=True),
        )

    if "payments" not in inspector.get_table_names():
        op.create_table(
            "payments",
            sa.Column("id", sa.String(36), primary_key=True),
            sa.Column("order_id", sa.String(36), sa.ForeignKey("orders.id"), nullable=True),
            sa.Column("provider_event_id", sa.String(255), nullable=False, unique=True),
            sa.Column("amount", sa.Integer(), nullable=False),
            sa.Column("status", sa.String(32), nullable=False),
            sa.Column("raw", sa.JSON(), nullable=False),
            sa.Column(
                "received_at",
                sa.DateTime(timezone=True),
                server_default=sa.text("now()"),
                nullable=False,
            ),
        )


def downgrade() -> None:
    pass
