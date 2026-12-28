"""merge fork and upstream heads

Revision ID: f11911bb1228
Revises: f11911aa1228, bc7919069555

"""

from typing import Sequence, Union

# revision identifiers, used by Alembic.
revision: str = "f11911bb1228"
down_revision: Union[str, Sequence[str], None] = ("f11911aa1228", "bc7919069555")
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
