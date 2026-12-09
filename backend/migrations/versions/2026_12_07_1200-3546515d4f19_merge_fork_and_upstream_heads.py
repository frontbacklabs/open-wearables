"""merge fork and upstream heads

Revision ID: 3546515d4f19
Revises: b1dbec994718, bad2e0ed50a3

"""

from typing import Sequence, Union

# revision identifiers, used by Alembic.
revision: str = "3546515d4f19"
down_revision: Union[str, None] = ("b1dbec994718", "bad2e0ed50a3")
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
