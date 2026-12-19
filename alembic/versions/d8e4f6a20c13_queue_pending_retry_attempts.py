"""queue pending auto-retry attempts

Revision ID: d8e4f6a20c13
Revises: c7d2e5a91b04
Create Date: 2026-12-19 13:55:00.000000

失败自动重试：parse_queue_pending 加 attempts（已重试次数）与
next_retry_at（下次重试时间），失败保留行退避重入队，
成功或超次才删行。
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "d8e4f6a20c13"
down_revision: str | Sequence[str] | None = "c7d2e5a91b04"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _columns(table: str) -> set[str]:
    inspector = sa.inspect(op.get_bind())
    if not inspector.has_table(table):
        return set()
    return {col["name"] for col in inspector.get_columns(table)}


def upgrade() -> None:
    cols = _columns("parse_queue_pending")
    if not cols:
        return
    if "attempts" not in cols:
        op.add_column(
            "parse_queue_pending",
            sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
        )
    if "next_retry_at" not in cols:
        op.add_column(
            "parse_queue_pending",
            sa.Column("next_retry_at", sa.DateTime(timezone=True), nullable=True),
        )


def downgrade() -> None:
    cols = _columns("parse_queue_pending")
    if "next_retry_at" in cols:
        op.drop_column("parse_queue_pending", "next_retry_at")
    if "attempts" in cols:
        op.drop_column("parse_queue_pending", "attempts")
