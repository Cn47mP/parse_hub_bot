"""queue dedupe key adds chat_id/mode/bypass_cache

Revision ID: c7d2e5a91b04
Revises: f3c8a1d90b27
Create Date: 2026-12-19 00:40:00.000000

去重键从 (user_id, url) 扩为 (user_id, chat_id, mode, bypass_cache, url)：
同一链接在不同聊天/模式下是不同任务，不能互相吞（审计第一批）。
parse_queue_done 主键与 parse_queue_pending 唯一约束同步扩展。
SQLite 无法直接改主键/唯一约束，采用旧表改名 -> 新表重建 -> 数据回灌。
历史 done 记录没有 chat/mode，回灌为 0/preview/False，不再匹配真实
请求（自然失效，批量重发时会重新解析一次）。
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "c7d2e5a91b04"
down_revision: str | Sequence[str] | None = "f3c8a1d90b27"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _columns(table: str) -> set[str]:
    inspector = sa.inspect(op.get_bind())
    if not inspector.has_table(table):
        return set()
    return {col["name"] for col in inspector.get_columns(table)}


def _rebuild_done() -> None:
    cols = _columns("parse_queue_done")
    if not cols or "chat_id" in cols:
        return
    op.execute("ALTER TABLE parse_queue_done RENAME TO parse_queue_done_old")
    op.create_table(
        "parse_queue_done",
        sa.Column("user_id", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("chat_id", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("mode", sa.String(32), nullable=False, server_default="preview"),
        sa.Column("bypass_cache", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column(
            "finished_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("user_id", "chat_id", "mode", "bypass_cache", "url"),
    )
    op.execute(
        "INSERT INTO parse_queue_done (user_id, chat_id, mode, bypass_cache, url, finished_at) "
        "SELECT user_id, 0, 'preview', 0, url, finished_at FROM parse_queue_done_old"
    )
    op.execute("DROP TABLE parse_queue_done_old")
    op.create_index("ix_parse_queue_done_finished_at", "parse_queue_done", ["finished_at"])


def _rebuild_pending() -> None:
    cols = _columns("parse_queue_pending")
    if not cols:
        return
    inspector = sa.inspect(op.get_bind())
    uniques = {tuple(u["column_names"]) for u in inspector.get_unique_constraints("parse_queue_pending")}
    if ("user_id", "chat_id", "mode", "bypass_cache", "url") in uniques:
        return
    op.execute("ALTER TABLE parse_queue_pending RENAME TO parse_queue_pending_old")
    op.create_table(
        "parse_queue_pending",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("user_id", sa.BigInteger(), nullable=False),
        sa.Column("chat_id", sa.BigInteger(), nullable=False),
        sa.Column("msg_id", sa.BigInteger(), nullable=False),
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column("mode", sa.String(32), nullable=False, server_default="preview"),
        sa.Column("bypass_cache", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("delete_share_url_msg", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("custom_content", sa.Text(), nullable=False, server_default=""),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "user_id", "chat_id", "mode", "bypass_cache", "url", name="uq_parse_queue_pending_dedupe"
        ),
    )
    op.execute(
        "INSERT OR IGNORE INTO parse_queue_pending "
        "(id, user_id, chat_id, msg_id, url, mode, bypass_cache, delete_share_url_msg, custom_content, created_at) "
        "SELECT id, user_id, chat_id, msg_id, url, mode, bypass_cache, delete_share_url_msg, custom_content, created_at "
        "FROM parse_queue_pending_old"
    )
    op.execute("DROP TABLE parse_queue_pending_old")
    op.create_index("ix_parse_queue_pending_user_id", "parse_queue_pending", ["user_id"])
    op.create_index("ix_parse_queue_pending_created_at", "parse_queue_pending", ["created_at"])


def upgrade() -> None:
    _rebuild_done()
    _rebuild_pending()


def downgrade() -> None:
    # 回退到 (user_id, url) 键：done 只保留 chat_id=0 的历史行语义无法还原，
    # 直接按旧结构重建并去重回灌。
    cols = _columns("parse_queue_done")
    if cols and "chat_id" in cols:
        op.execute("ALTER TABLE parse_queue_done RENAME TO parse_queue_done_new")
        op.create_table(
            "parse_queue_done",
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
            "INSERT OR IGNORE INTO parse_queue_done (user_id, url, finished_at) "
            "SELECT user_id, url, finished_at FROM parse_queue_done_new"
        )
        op.execute("DROP TABLE parse_queue_done_new")
        op.create_index("ix_parse_queue_done_finished_at", "parse_queue_done", ["finished_at"])
    _downgrade_pending()


def _downgrade_pending() -> None:
    """pending 唯一约束回退到 c7d2 之前的 (user_id, url)。

    原 downgrade 只回退 done，pending 仍是新键，降级后结构与旧代码
    不一致（批次 F）。同 (user_id, url) 多行按 INSERT OR IGNORE 只留
    一行——旧键下它们本就是同一任务。attempts/next_retry_at 若在
    （跳过 d8e4 直接降级时）保留列与数据。
    """
    cols = _columns("parse_queue_pending")
    if not cols:
        return
    inspector = sa.inspect(op.get_bind())
    uniques = {tuple(u["column_names"]) for u in inspector.get_unique_constraints("parse_queue_pending")}
    if ("user_id", "url") in uniques:
        return
    has_attempts = "attempts" in cols
    has_next_retry = "next_retry_at" in cols
    op.execute("ALTER TABLE parse_queue_pending RENAME TO parse_queue_pending_new")
    columns = [
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("user_id", sa.BigInteger(), nullable=False),
        sa.Column("chat_id", sa.BigInteger(), nullable=False),
        sa.Column("msg_id", sa.BigInteger(), nullable=False),
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column("mode", sa.String(32), nullable=False, server_default="preview"),
        sa.Column("bypass_cache", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("delete_share_url_msg", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("custom_content", sa.Text(), nullable=False, server_default=""),
    ]
    if has_attempts:
        columns.append(sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"))
    if has_next_retry:
        columns.append(sa.Column("next_retry_at", sa.DateTime(timezone=True), nullable=True))
    columns.append(
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False)
    )
    op.create_table(
        "parse_queue_pending",
        *columns,
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("user_id", "url", name="uq_parse_queue_pending_user_url"),
    )
    extra_cols = (", attempts" if has_attempts else "") + (", next_retry_at" if has_next_retry else "")
    op.execute(
        "INSERT OR IGNORE INTO parse_queue_pending "
        "(id, user_id, chat_id, msg_id, url, mode, bypass_cache, delete_share_url_msg, "
        f"custom_content{extra_cols}, created_at) "
        "SELECT id, user_id, chat_id, msg_id, url, mode, bypass_cache, delete_share_url_msg, "
        f"custom_content{extra_cols}, created_at FROM parse_queue_pending_new"
    )
    op.execute("DROP TABLE parse_queue_pending_new")
    op.create_index("ix_parse_queue_pending_user_id", "parse_queue_pending", ["user_id"])
    op.create_index("ix_parse_queue_pending_created_at", "parse_queue_pending", ["created_at"])
