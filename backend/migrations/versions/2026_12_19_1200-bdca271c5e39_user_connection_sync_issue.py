# begin fork: withings-plus-required
"""Persist the current sync issue independently of OAuth status."""

import sqlalchemy as sa
from alembic import op

revision = "bdca271c5e39"
down_revision = "ef28c217a654"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("user_connection", sa.Column("sync_issue", sa.String(64), nullable=True))


def downgrade() -> None:
    op.drop_column("user_connection", "sync_issue")


# end fork: withings-plus-required
