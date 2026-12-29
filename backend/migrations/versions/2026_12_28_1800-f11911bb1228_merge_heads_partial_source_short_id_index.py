"""merge fork and upstream heads, make the source short id index partial

Revision ID: f11911bb1228
Revises: f11911aa1228, bc7919069555

Upstream's 0b1e044e76aa adds a plain unique constraint on (user_id, short_id). PostgreSQL then takes the row lock
of a key change when a detach sets user_id to NULL, and that lock waits for every running sample insert of the
source (AGENTS.md rule 41). A partial index is no such key. It allows the same rows: NULL owners never collide.
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "f11911bb1228"
down_revision: Union[str, Sequence[str], None] = ("f11911aa1228", "bc7919069555")
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_constraint("uq_data_source_user_short_id", "data_source", type_="unique")
    op.create_index(
        "uq_data_source_user_short_id",
        "data_source",
        ["user_id", "short_id"],
        unique=True,
        postgresql_where=sa.text("user_id IS NOT NULL"),
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_index("uq_data_source_user_short_id", table_name="data_source")
    # The constraint itself, not an index: the downgrade of 0b1e044e76aa drops it by name
    op.create_unique_constraint("uq_data_source_user_short_id", "data_source", ["user_id", "short_id"])
