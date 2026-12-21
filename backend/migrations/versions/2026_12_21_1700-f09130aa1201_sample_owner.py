"""Keep fork session ownership across the upstream sample external_id drop."""

import sqlalchemy as sa
from alembic import op

from app.repositories.legacy_sample_owners import copy_legacy_owners

revision = "f09130aa1201"
down_revision = "c186fe1b9042"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "sample_owner",
        sa.Column("data_source_id", sa.UUID(), primary_key=True),
        sa.Column("series_type_definition_id", sa.Integer(), primary_key=True),
        sa.Column("recorded_at", sa.DateTime(timezone=True), primary_key=True),
        sa.Column("owner_id", sa.Text(), nullable=False),
        sa.ForeignKeyConstraint(
            ["data_source_id", "series_type_definition_id", "recorded_at"],
            ["series_sample.data_source_id", "series_sample.series_type_definition_id", "series_sample.recorded_at"],
            ondelete="CASCADE",
            onupdate="CASCADE",
        ),
        if_not_exists=True,
    )
    op.create_index("ix_sample_owner_owner_source", "sample_owner", ["owner_id", "data_source_id"], if_not_exists=True)
    # Release SHARE ROW EXCLUSIVE on series_sample before copying. If interrupted,
    # Alembic retries this revision with the table and index already in place.
    with op.get_context().autocommit_block():
        pass
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '5min'")
    copy_legacy_owners(op.get_bind())


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_table("sample_owner")
