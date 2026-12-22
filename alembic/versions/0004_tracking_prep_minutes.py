"""Add restaurant prep time required by live ETA calculations.

Revision ID: 0004_tracking_prep_minutes
Revises: 0003_dispatch
"""

import sqlalchemy as sa

from alembic import op

revision = "0004_tracking_prep_minutes"
down_revision = "0003_dispatch"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    if "restaurants" not in sa.inspect(bind).get_table_names():
        return
    columns = {column["name"] for column in sa.inspect(bind).get_columns("restaurants")}
    if "prep_minutes" not in columns:
        op.add_column(
            "restaurants",
            sa.Column("prep_minutes", sa.Integer(), nullable=False, server_default="10"),
        )


def downgrade() -> None:
    with op.batch_alter_table("restaurants") as batch_op:
        batch_op.drop_column("prep_minutes")
