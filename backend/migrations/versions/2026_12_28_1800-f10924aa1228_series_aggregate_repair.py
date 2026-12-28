"""Copies of the daily totals the one-off repair changes, so they can be put back (fork).

Revision ID: f10924aa1228
Revises: f11911aa1228

"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "f10924aa1228"
down_revision = "f11911aa1228"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # The foreign key locks data_source against writes while it is added.
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "series_aggregate_repair",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("restored_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("data_source_id", sa.UUID(), nullable=False),
        sa.Column("series_type_definition_id", sa.Integer(), nullable=False),
        sa.Column("local_day", sa.Date(), nullable=False),
        sa.Column("before", postgresql.JSONB(none_as_null=True), nullable=True),
        sa.Column("after", postgresql.JSONB(none_as_null=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.CheckConstraint("before IS NOT NULL OR after IS NOT NULL", name="ck_series_aggregate_repair_has_copy"),
        sa.ForeignKeyConstraint(["data_source_id"], ["data_source.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_series_aggregate_repair_data_source_id", "series_aggregate_repair", ["data_source_id"])


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_table("series_aggregate_repair")
