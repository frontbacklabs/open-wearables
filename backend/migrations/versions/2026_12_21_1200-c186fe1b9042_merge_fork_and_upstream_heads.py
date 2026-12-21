"""merge fork and upstream heads

Revision ID: c186fe1b9042
Revises: bdca271c5e39, 5d2f8a91c3e6

"""

from typing import Sequence, Union

# revision identifiers, used by Alembic.
revision: str = "c186fe1b9042"
down_revision: Union[str, Sequence[str], None] = ("bdca271c5e39", "5d2f8a91c3e6")
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
