"""queue pending partial media state

Revision ID: c9e2b7a41d05
Revises: b7c9d2a41f08

缺图补全（审查复核 C2/C10）：parse_queue_pending 加 partial_state
JSON 列，存缺失下标/已发消息 ID/已发 file_id，重启恢复带上。
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "c9e2b7a41d05"
down_revision: str | Sequence[str] | None = "b7c9d2a41f08"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _columns(table: str) -> set[str]:
    inspector = sa.inspect(op.get_bind())
    if not inspector.has_table(table):
        return set()
    return {col["name"] for col in inspector.get_columns(table)}


def upgrade() -> None:
    cols = _columns("parse_queue_pending")
    if cols and "partial_state" not in cols:
        op.add_column(
            "parse_queue_pending",
            sa.Column("partial_state", sa.Text(), nullable=True),
        )


def downgrade() -> None:
    cols = _columns("parse_queue_pending")
    if "partial_state" in cols:
        op.drop_column("parse_queue_pending", "partial_state")
