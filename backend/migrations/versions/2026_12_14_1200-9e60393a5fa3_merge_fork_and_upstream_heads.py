"""merge fork and upstream heads

Revision ID: 9e60393a5fa3
Revises: d70d3c7dabd1, db81d1e482af

"""

from typing import Sequence, Union

# revision identifiers, used by Alembic.
revision: str = "9e60393a5fa3"
down_revision: Union[str, Sequence[str], None] = ("d70d3c7dabd1", "db81d1e482af")
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
