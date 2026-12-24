"""add keyset and retention indexes

Revision ID: a4e1c5bdcc34
Revises: f1ba3dec8937
Create Date: 2026-12-24 00:00:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "a4e1c5bdcc34"
down_revision: str | Sequence[str] | None = "f1ba3dec8937"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # Keyset-пагинация /v1/deliveries и /v1/dlq: WHERE (created_at, id) < (...) ORDER BY ... DESC
    op.create_index("ix_deliveries_created_at_id", "deliveries", ["created_at", "id"], unique=False)
    # Retention-чистка воркером: DELETE FROM delivery_attempts WHERE created_at < cutoff
    op.create_index(
        "ix_delivery_attempts_created_at", "delivery_attempts", ["created_at"], unique=False
    )


def downgrade() -> None:
    op.drop_index("ix_delivery_attempts_created_at", table_name="delivery_attempts")
    op.drop_index("ix_deliveries_created_at_id", table_name="deliveries")
