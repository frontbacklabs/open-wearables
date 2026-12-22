"""Reconcile the last legacy writes after pre-link workers drained."""

from alembic import op

from app.repositories.legacy_sample_owners import copy_legacy_owners

revision = "f09153aa1201"
down_revision = "f09130aa1201"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '5min'")
    copy_legacy_owners(op.get_bind())


def downgrade() -> None:
    pass
