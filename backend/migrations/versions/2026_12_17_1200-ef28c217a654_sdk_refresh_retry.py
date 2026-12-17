"""Record the direct child and proof of SDK refresh rotation."""

import sqlalchemy as sa
from alembic import op

revision = "ef28c217a654"
down_revision = "9e60393a5fa3"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("refresh_token", sa.Column("rotated_to_id", sa.String(64), nullable=True))
    op.add_column("refresh_token", sa.Column("rotation_key_hash", sa.String(64), nullable=True))


def downgrade() -> None:
    op.drop_column("refresh_token", "rotation_key_hash")
    op.drop_column("refresh_token", "rotated_to_id")
