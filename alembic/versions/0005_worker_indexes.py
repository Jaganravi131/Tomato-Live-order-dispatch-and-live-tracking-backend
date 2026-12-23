"""Add job, dispatch, and tracking query indexes.

Revision ID: 0005_worker_indexes
Revises: 0004_tracking_prep_minutes
"""

from alembic import op

revision = "0005_worker_indexes"
down_revision = "0004_tracking_prep_minutes"
branch_labels = None
depends_on = None

INDEX_NAMES = (
    "ix_jobs_status_run_at",
    "ix_offers_rider_id_status",
    "ix_orders_status",
    "ix_orders_assigned_rider_id",
    "ix_order_events_order_id_at",
)


def upgrade() -> None:
    op.execute("CREATE INDEX IF NOT EXISTS ix_jobs_status_run_at ON jobs (status, run_at)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_offers_rider_id_status ON offers (rider_id, status)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_orders_status ON orders (status)")
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_orders_assigned_rider_id ON orders (assigned_rider_id)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_order_events_order_id_at ON order_events (order_id, at)"
    )


def downgrade() -> None:
    for name in INDEX_NAMES:
        op.execute(f"DROP INDEX IF EXISTS {name}")
