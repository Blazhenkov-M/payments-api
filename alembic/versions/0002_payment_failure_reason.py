"""payment failure_reason column

Revision ID: 0002_payment_failure_reason
Revises: 0001_initial_payment_and_outbox
Create Date: 2026-04-13

"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = '0002_payment_failure_reason'
down_revision: Union[str, Sequence[str], None] = '0001_initial_payment_and_outbox'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column('payments', sa.Column('failure_reason', sa.Text(), nullable=True))


def downgrade() -> None:
    op.drop_column('payments', 'failure_reason')
