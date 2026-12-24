"""Link sibling batched offers via nullable offers.batch_with self-FK.

Revision ID: 0006_offer_batch_with
Revises: 0005_worker_indexes

Note: offers.id is VARCHAR(36) (UUID string), so batch_with is String(36)
rather than integer/bigint to satisfy PostgreSQL foreign-key type matching.
"""

import sqlalchemy as sa

from alembic import op

revision = "0006_offer_batch_with"
down_revision = "0005_worker_indexes"
branch_labels = None
depends_on = None

FK_NAME = "fk_offers_batch_with_offers"


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if "offers" not in inspector.get_table_names():
        return
    columns = {column["name"] for column in inspector.get_columns("offers")}
    if "batch_with" in columns:
        return
    if bind.dialect.name == "postgresql":
        op.add_column(
            "offers",
            sa.Column(
                "batch_with",
                sa.String(36),
                sa.ForeignKey("offers.id", name=FK_NAME),
                nullable=True,
            ),
        )
    else:
        with op.batch_alter_table("offers", recreate="auto") as batch_op:
            batch_op.add_column(sa.Column("batch_with", sa.String(36), nullable=True))
            batch_op.create_foreign_key(FK_NAME, "offers", ["batch_with"], ["id"])


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if "offers" not in inspector.get_table_names():
        return
    columns = {column["name"] for column in inspector.get_columns("offers")}
    if "batch_with" not in columns:
        return
    if bind.dialect.name == "postgresql":
        fk_names = {fk.get("name") for fk in inspector.get_foreign_keys("offers")}
        if FK_NAME in fk_names:
            op.drop_constraint(FK_NAME, "offers", type_="foreignkey")
        op.drop_column("offers", "batch_with")
    else:
        with op.batch_alter_table("offers", recreate="auto") as batch_op:
            fk_names = {fk.get("name") for fk in inspector.get_foreign_keys("offers")}
            if FK_NAME in fk_names:
                batch_op.drop_constraint(FK_NAME, type_="foreignkey")
            batch_op.drop_column("batch_with")
