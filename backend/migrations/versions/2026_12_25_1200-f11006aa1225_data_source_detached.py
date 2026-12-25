"""Let a data source lose its owner, so its rows can be purged in the background (fork).

NULL user_id means its owner asked for deletion and the purge is pending, and nothing else.
"""

from alembic import op

revision = "f11006aa1225"
down_revision = "c9655a0b1123"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Catalog-only: no rewrite and no data change.
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.alter_column("data_source", "user_id", nullable=True)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    # Hold the lock from the check on, so no source is detached in between.
    op.execute("LOCK TABLE data_source IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM data_source WHERE user_id IS NULL) THEN
                RAISE EXCEPTION 'data_source still has detached rows (user_id IS NULL); '
                    'let purge_detached_sources finish before downgrading';
            END IF;
        END $$
    """)
    op.alter_column("data_source", "user_id", nullable=False)
