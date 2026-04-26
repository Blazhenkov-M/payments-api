"""webhook_delivered_at on payments

Revision ID: 0003_webhook_delivered_at
Revises: 0002_payment_failure_reason
Create Date: 2026-04-13

"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = '0003_webhook_delivered_at'
down_revision: Union[str, Sequence[str], None] = '0002_payment_failure_reason'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        'payments',
        sa.Column('webhook_delivered_at', sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_column('payments', 'webhook_delivered_at')
