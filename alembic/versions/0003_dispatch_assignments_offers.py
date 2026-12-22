"""Add S4 assignments and offers tables plus partial unique indexes.

Revision ID: 0003_dispatch
Revises: 0002_enum_column_types
"""

import sqlalchemy as sa

from alembic import op

revision = "0003_dispatch"
down_revision = "0002_enum_column_types"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)

    if "assignments" not in inspector.get_table_names():
        op.create_table(
            "assignments",
            sa.Column("id", sa.String(36), primary_key=True),
            sa.Column("order_id", sa.String(36), sa.ForeignKey("orders.id"), nullable=False),
            sa.Column("rider_id", sa.String(36), sa.ForeignKey("riders.id"), nullable=False),
            sa.Column("status", sa.String(16), nullable=False, server_default="active"),
            sa.Column(
                "accepted_at",
                sa.DateTime(timezone=True),
                server_default=sa.text("now()"),
                nullable=False,
            ),
        )

    if "offers" not in inspector.get_table_names():
        op.create_table(
            "offers",
            sa.Column("id", sa.String(36), primary_key=True),
            sa.Column("order_id", sa.String(36), sa.ForeignKey("orders.id"), nullable=False),
            sa.Column("rider_id", sa.String(36), sa.ForeignKey("riders.id"), nullable=False),
            sa.Column("status", sa.String(16), nullable=False, server_default="pending"),
            sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column(
                "created_at",
                sa.DateTime(timezone=True),
                server_default=sa.text("now()"),
                nullable=False,
            ),
            sa.Column("accepted_at", sa.DateTime(timezone=True), nullable=True),
        )

    inspector = sa.inspect(bind)
    assignment_indexes = {index["name"] for index in inspector.get_indexes("assignments")}
    offer_indexes = {index["name"] for index in inspector.get_indexes("offers")}

    if bind.dialect.name == "postgresql":
        op.execute(
            """
            DO $$
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM pg_type WHERE typname = 'assignment_status'
                ) THEN
                    CREATE TYPE assignment_status AS ENUM
                        ('active', 'completed', 'released');
                END IF;
            END $$;
            """
        )
        op.execute(
            """
            DO $$
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM pg_type WHERE typname = 'offer_status'
                ) THEN
                    CREATE TYPE offer_status AS ENUM
                        ('pending', 'accepted', 'expired', 'declined');
                END IF;
            END $$;
            """
        )

        # SQLAlchemy may report ENUM types as their type object or VARCHAR depending
        # on whether 0003 just created the table. Re-check through pg_type/udt_name.
        pg_columns = bind.execute(
            sa.text(
                "SELECT table_name, udt_name FROM information_schema.columns "
                "WHERE table_name IN ('assignments', 'offers') AND column_name = 'status'"
            )
        )
        pg_udt = {row.table_name: row.udt_name for row in pg_columns}

        if pg_udt.get("assignments") not in {"assignment_status"}:
            op.execute("ALTER TABLE assignments ALTER COLUMN status DROP DEFAULT")
            op.execute(
                "ALTER TABLE assignments ALTER COLUMN status "
                "TYPE assignment_status USING status::text::assignment_status"
            )
            op.execute("ALTER TABLE assignments ALTER COLUMN status SET DEFAULT 'active'")

        if pg_udt.get("offers") not in {"offer_status"}:
            op.execute("ALTER TABLE offers ALTER COLUMN status DROP DEFAULT")
            op.execute(
                "ALTER TABLE offers ALTER COLUMN status "
                "TYPE offer_status USING status::text::offer_status"
            )
            op.execute("ALTER TABLE offers ALTER COLUMN status SET DEFAULT 'pending'")

    if "uq_assignment_active_order" not in assignment_indexes:
        op.execute(
            "CREATE UNIQUE INDEX uq_assignment_active_order ON assignments (order_id) "
            "WHERE status = 'active'"
        )
    if "uq_offer_pending_order" not in offer_indexes:
        op.execute(
            "CREATE UNIQUE INDEX uq_offer_pending_order ON offers (order_id) "
            "WHERE status = 'pending'"
        )


def downgrade() -> None:
    op.drop_table("offers")
    op.drop_table("assignments")
