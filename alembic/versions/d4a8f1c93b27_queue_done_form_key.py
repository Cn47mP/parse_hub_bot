"""queue done form key

Revision ID: d4a8f1c93b27
Revises: c9e2b7a41d05
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "d4a8f1c93b27"
down_revision: str | Sequence[str] | None = "c9e2b7a41d05"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _columns(table: str) -> set[str]:
    inspector = sa.inspect(op.get_bind())
    if not inspector.has_table(table):
        return set()
    return {col["name"] for col in inspector.get_columns(table)}


def upgrade() -> None:
    cols = _columns("parse_queue_done")
    if cols and "form_key" not in cols:
        op.add_column(
            "parse_queue_done",
            sa.Column("form_key", sa.Text(), nullable=False, server_default=""),
        )


def downgrade() -> None:
    cols = _columns("parse_queue_done")
    if "form_key" in cols:
        op.drop_column("parse_queue_done", "form_key")
