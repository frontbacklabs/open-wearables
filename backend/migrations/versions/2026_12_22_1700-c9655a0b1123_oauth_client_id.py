"""Track the issuing OAuth client for revocation checks (fork-provider: coros)."""

import sqlalchemy as sa
from alembic import op

revision = "c9655a0b1123"
down_revision = "badc9520ab12"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("user_connection", sa.Column("oauth_client_id", sa.String(), nullable=True))


def downgrade() -> None:
    op.drop_column("user_connection", "oauth_client_id")
