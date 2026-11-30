"""parse_queue_done per-user isolation

Revision ID: f3c8a1d90b27
Revises: a1f3c7d92b64
Create Date: 2026-11-30 18:22:00.000000

断点续跑的已完成 URL 从「全局按 URL 去重」改为「按用户 + URL 去重」。
SQLite 无法直接修改主键，采用旧表改名 -> 新表重建 -> 数据回灌。
历史记录没有 user_id，统一回灌为 0：Telegram user_id 均为正整数，
因此旧记录不会再匹配任何真实用户（自然失效，但保留数据可回溯）。
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "f3c8a1d90b27"
down_revision: str | Sequence[str] | None = "a1f3c7d92b64"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_NEW_TABLE = "parse_queue_done"


def _columns(table: str) -> set[str]:
    inspector = sa.inspect(op.get_bind())
    if not inspector.has_table(table):
        return set()
    return {col["name"] for col in inspector.get_columns(table)}


def upgrade() -> None:
    cols = _columns(_NEW_TABLE)
    if not cols:
        # 全新库：init_db 的 create_all 已按新模型建好带 user_id 的表。
        return
    if "user_id" in cols:
        # 已迁移过（或 create_all 已建新表），幂等跳过。
        return

    op.execute("ALTER TABLE parse_queue_done RENAME TO parse_queue_done_old")
    op.create_table(
        _NEW_TABLE,
        sa.Column("user_id", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column(
            "finished_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("user_id", "url"),
    )
    op.execute(
        "INSERT INTO parse_queue_done (user_id, url, finished_at) "
        "SELECT 0, url, finished_at FROM parse_queue_done_old"
    )
    op.execute("DROP TABLE parse_queue_done_old")
    op.create_index("ix_parse_queue_done_finished_at", _NEW_TABLE, ["finished_at"], unique=False)


def downgrade() -> None:
    cols = _columns(_NEW_TABLE)
    if not cols or "user_id" not in cols:
        return

    op.execute("ALTER TABLE parse_queue_done RENAME TO parse_queue_done_user")
    op.create_table(
        _NEW_TABLE,
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column(
            "finished_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("url"),
    )
    op.execute(
        "INSERT INTO parse_queue_done (url, finished_at) "
        "SELECT url, finished_at FROM parse_queue_done_user WHERE user_id = 0"
    )
    op.execute("DROP TABLE parse_queue_done_user")
    op.create_index("ix_parse_queue_done_finished_at", _NEW_TABLE, ["finished_at"], unique=False)
