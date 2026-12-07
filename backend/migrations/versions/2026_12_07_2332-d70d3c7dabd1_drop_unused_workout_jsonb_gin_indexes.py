"""drop unused workout jsonb gin indexes

Revision ID: d70d3c7dabd1
Revises: 3546515d4f19

The application reads and writes the JSONB columns but never searches them with a
containment or path operator. Their jsonb_path_ops GIN indexes therefore only tax
workout-detail inserts and updates.
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "d70d3c7dabd1"
down_revision: Union[str, None] = "3546515d4f19"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_INDEX_COLUMNS = {
    "ix_workout_details_segments_gin": "segments",
    "ix_workout_details_hr_zones_gin": "hr_zones",
    "ix_workout_details_power_zones_gin": "power_zones",
}


def upgrade() -> None:
    with op.get_context().autocommit_block():
        for index_name in _INDEX_COLUMNS:
            op.drop_index(
                index_name,
                table_name="workout_details",
                postgresql_concurrently=True,
                if_exists=True,
            )


def downgrade() -> None:
    with op.get_context().autocommit_block():
        for index_name, column in _INDEX_COLUMNS.items():
            # A failed earlier build leaves an invalid index that IF NOT EXISTS would keep; drop it so a retry
            # rebuilds it, as in 76f7f8b66312.
            invalid = (
                op.get_bind()
                .execute(
                    sa.text("SELECT NOT indisvalid FROM pg_index WHERE indexrelid = to_regclass(:index_name)"),
                    {"index_name": index_name},
                )
                .scalar()
            )
            if invalid:
                op.drop_index(
                    index_name,
                    table_name="workout_details",
                    postgresql_concurrently=True,
                )
            op.create_index(
                index_name,
                "workout_details",
                [column],
                unique=False,
                postgresql_using="gin",
                postgresql_ops={column: "jsonb_path_ops"},
                postgresql_concurrently=True,
                if_not_exists=True,
            )
