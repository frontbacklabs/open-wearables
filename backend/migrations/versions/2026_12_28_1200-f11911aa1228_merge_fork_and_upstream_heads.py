"""merge fork and upstream heads

Revision ID: f11911aa1228
Revises: f11006aa1225, 67de921ac7cd

"""

from typing import Sequence, Union

# revision identifiers, used by Alembic.
revision: str = "f11911aa1228"
down_revision: Union[str, Sequence[str], None] = ("f11006aa1225", "67de921ac7cd")
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
