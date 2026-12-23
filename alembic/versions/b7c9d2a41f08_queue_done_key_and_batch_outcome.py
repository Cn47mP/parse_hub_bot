"""queue done key drops bypass_cache, pending dedupe adds custom, batch outcome

Revision ID: b7c9d2a41f08
Revises: d8e4f6a20c13
Create Date: 2026-12-23 18:30:00.000000

批次 B 队列审查：
- parse_queue_done 主键去掉 bypass_cache（/jxjx 成功后普通重发要能
  命中跳过）、加 custom_content（默认空串）。旧行 bypass True/False
  两行合并为一行，保留最早 finished_at——生产已有 done 行不丢，
  合并后普通重发与 /jxjx 残行过滤都按新键判定。
- parse_queue_pending 唯一约束加 custom_content（同链接不同文案
  并发是两个任务），保留 attempts/next_retry_at。
- parse_message_batch_done 加 succeeded（逐链接最终结果，跨重启
  批次判定）；旧行只在全成功结算时写，回填 True。
SQLite 改主键/唯一约束走旧表改名 -> 新表重建 -> 回灌；各步按
现有列/约束守卫，create_all 已建新表的新库直接跳过。
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "b7c9d2a41f08"
down_revision: str | Sequence[str] | None = "d8e4f6a20c13"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _columns(table: str) -> set[str]:
    inspector = sa.inspect(op.get_bind())
    if not inspector.has_table(table):
        return set()
    return {col["name"] for col in inspector.get_columns(table)}


def _rebuild_done() -> None:
    cols = _columns("parse_queue_done")
    if not cols or "bypass_cache" not in cols:
        return
    op.execute("ALTER TABLE parse_queue_done RENAME TO parse_queue_done_old")
    op.create_table(
        "parse_queue_done",
        sa.Column("user_id", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("chat_id", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("mode", sa.String(32), nullable=False, server_default="preview"),
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column("custom_content", sa.Text(), nullable=False, server_default=""),
        sa.Column(
            "finished_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("user_id", "chat_id", "mode", "url", "custom_content"),
    )
    # bypass 两态合并：同键保留最早完成时间
    op.execute(
        "INSERT INTO parse_queue_done (user_id, chat_id, mode, url, custom_content, finished_at) "
        "SELECT user_id, chat_id, mode, url, '', MIN(finished_at) "
        "FROM parse_queue_done_old GROUP BY user_id, chat_id, mode, url"
    )
    op.execute("DROP TABLE parse_queue_done_old")
    op.create_index("ix_parse_queue_done_finished_at", "parse_queue_done", ["finished_at"])


def _rebuild_pending() -> None:
    cols = _columns("parse_queue_pending")
    if not cols:
        return
    inspector = sa.inspect(op.get_bind())
    uniques = {tuple(u["column_names"]) for u in inspector.get_unique_constraints("parse_queue_pending")}
    if ("user_id", "chat_id", "mode", "bypass_cache", "url", "custom_content") in uniques:
        return
    has_attempts = "attempts" in cols
    has_next_retry = "next_retry_at" in cols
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
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("next_retry_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "user_id",
            "chat_id",
            "mode",
            "bypass_cache",
            "url",
            "custom_content",
            name="uq_parse_queue_pending_dedupe",
        ),
    )
    attempts_expr = "attempts" if has_attempts else "0"
    next_retry_expr = "next_retry_at" if has_next_retry else "NULL"
    op.execute(
        "INSERT OR IGNORE INTO parse_queue_pending "
        "(id, user_id, chat_id, msg_id, url, mode, bypass_cache, delete_share_url_msg, "
        "custom_content, attempts, next_retry_at, created_at) "
        "SELECT id, user_id, chat_id, msg_id, url, mode, bypass_cache, delete_share_url_msg, "
        f"custom_content, {attempts_expr}, {next_retry_expr}, created_at "
        "FROM parse_queue_pending_old"
    )
    op.execute("DROP TABLE parse_queue_pending_old")
    op.create_index("ix_parse_queue_pending_user_id", "parse_queue_pending", ["user_id"])
    op.create_index("ix_parse_queue_pending_created_at", "parse_queue_pending", ["created_at"])


def _add_batch_succeeded() -> None:
    cols = _columns("parse_message_batch_done")
    if cols and "succeeded" not in cols:
        op.add_column(
            "parse_message_batch_done",
            sa.Column("succeeded", sa.Boolean(), nullable=False, server_default="1"),
        )


def upgrade() -> None:
    _rebuild_done()
    _rebuild_pending()
    _add_batch_succeeded()


def downgrade() -> None:
    cols = _columns("parse_message_batch_done")
    if cols and "succeeded" in cols:
        op.drop_column("parse_message_batch_done", "succeeded")
    # done 回退为带 bypass_cache 的主键：custom_content 信息丢失，
    # 全部回灌为 bypass_cache=0（/jxjx 完成记录退化为普通完成）。
    cols = _columns("parse_queue_done")
    if cols and "bypass_cache" not in cols:
        op.execute("ALTER TABLE parse_queue_done RENAME TO parse_queue_done_new")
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
            "INSERT OR IGNORE INTO parse_queue_done "
            "(user_id, chat_id, mode, bypass_cache, url, finished_at) "
            "SELECT user_id, chat_id, mode, 0, url, finished_at FROM parse_queue_done_new"
        )
        op.execute("DROP TABLE parse_queue_done_new")
        op.create_index("ix_parse_queue_done_finished_at", "parse_queue_done", ["finished_at"])
    _downgrade_pending()


def _downgrade_pending() -> None:
    """pending 唯一约束回退到不含 custom_content（批次 F 补齐，
    原 downgrade 只回退 done/batch）。同键不同文案多行只留一行。"""
    cols = _columns("parse_queue_pending")
    if not cols:
        return
    inspector = sa.inspect(op.get_bind())
    uniques = {tuple(u["column_names"]) for u in inspector.get_unique_constraints("parse_queue_pending")}
    if ("user_id", "chat_id", "mode", "bypass_cache", "url") in uniques:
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
        sa.UniqueConstraint(
            "user_id", "chat_id", "mode", "bypass_cache", "url", name="uq_parse_queue_pending_dedupe"
        ),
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
