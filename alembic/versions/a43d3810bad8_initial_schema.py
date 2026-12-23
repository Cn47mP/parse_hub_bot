"""initial_schema

Revision ID: a43d3810bad8
Revises:
Create Date: 2026-06-30 02:50:17.344824

批次 F 补齐：原初始迁移是 pass，空库单独 ``alembic upgrade head``
只有后续迁移建的 3 张表，users/chats/settings/cache/
parse_queue_pending/forum_topics 全靠 init_db 的 create_all 掩盖。
现按当时（后续迁移之前）的形态建表，全部带 has_table 守卫：
生产库已有表时逐表跳过，不重复建、不动数据。pending 建的是
c7d2 之后的去重键形态（不含 custom_content、无 attempts），
后续 d8e4/b7c9 迁移照常往上叠。仅支持 SQLite（见 README）。
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "a43d3810bad8"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_SCOPE_SHAPE_SQL = (
    "(scope = 'user' AND user_id IS NOT NULL AND chat_id IS NULL AND forum_topic_id IS NULL)"
    " OR (scope = 'group' AND user_id IS NULL AND chat_id IS NOT NULL AND forum_topic_id IS NULL)"
    " OR (scope = 'group_member' AND user_id IS NOT NULL AND chat_id IS NOT NULL AND forum_topic_id IS NULL)"
    " OR (scope = 'forum_topic' AND user_id IS NULL AND chat_id IS NULL AND forum_topic_id IS NOT NULL)"
    " OR (scope = 'forum_topic_member' AND user_id IS NOT NULL AND chat_id IS NULL AND forum_topic_id IS NOT NULL)"
    " OR (scope = 'channel' AND user_id IS NULL AND chat_id IS NOT NULL AND forum_topic_id IS NULL)"
)


def _has(table: str) -> bool:
    return sa.inspect(op.get_bind()).has_table(table)


def upgrade() -> None:
    if not _has("users"):
        op.create_table(
            "users",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column("telegram_user_id", sa.BigInteger(), nullable=False),
            sa.Column("language_code", sa.String(16), nullable=False, server_default="zh-hans"),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.PrimaryKeyConstraint("id"),
            sa.UniqueConstraint("telegram_user_id"),
        )
    if not _has("chats"):
        op.create_table(
            "chats",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column("telegram_chat_id", sa.BigInteger(), nullable=False),
            sa.Column("type", sa.String(), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.PrimaryKeyConstraint("id"),
            sa.UniqueConstraint("telegram_chat_id"),
        )
    if not _has("forum_topics"):
        op.create_table(
            "forum_topics",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column("chat_id", sa.Integer(), nullable=False),
            sa.Column("telegram_thread_id", sa.BigInteger(), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.ForeignKeyConstraint(["chat_id"], ["chats.id"], ondelete="CASCADE"),
            sa.PrimaryKeyConstraint("id"),
            sa.UniqueConstraint("chat_id", "telegram_thread_id", name="uq_forum_topics_chat_thread"),
        )
    if not _has("settings"):
        op.create_table(
            "settings",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column("scope", sa.String(), nullable=False),
            sa.Column("user_id", sa.Integer(), nullable=True),
            sa.Column("chat_id", sa.Integer(), nullable=True),
            sa.Column("forum_topic_id", sa.Integer(), nullable=True),
            sa.Column("config", sa.JSON(), nullable=False),
            sa.Column("schema_version", sa.Integer(), nullable=False, server_default="1"),
            sa.Column("lock_version", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.CheckConstraint(_SCOPE_SHAPE_SQL, name="ck_settings_scope_shape"),
            sa.ForeignKeyConstraint(["chat_id"], ["chats.id"], ondelete="CASCADE"),
            sa.ForeignKeyConstraint(["forum_topic_id"], ["forum_topics.id"], ondelete="CASCADE"),
            sa.ForeignKeyConstraint(["user_id"], ["users.id"], ondelete="CASCADE"),
            sa.PrimaryKeyConstraint("id"),
        )
        for name, cols, where in [
            ("uq_settings_user", ["user_id"], "scope = 'user'"),
            ("uq_settings_group", ["chat_id"], "scope = 'group'"),
            ("uq_settings_group_member", ["chat_id", "user_id"], "scope = 'group_member'"),
            ("uq_settings_forum_topic", ["forum_topic_id"], "scope = 'forum_topic'"),
            ("uq_settings_forum_topic_member", ["forum_topic_id", "user_id"], "scope = 'forum_topic_member'"),
            ("uq_settings_channel", ["chat_id"], "scope = 'channel'"),
        ]:
            op.create_index(name, "settings", cols, unique=True, sqlite_where=sa.text(where))
    if not _has("cache"):
        op.create_table(
            "cache",
            sa.Column("key", sa.String(64), nullable=False),
            sa.Column("url", sa.Text(), nullable=False),
            sa.Column("entry_json", sa.JSON(), nullable=False),
            sa.Column("accessed_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.PrimaryKeyConstraint("key"),
        )
        op.create_index("ix_cache_lru", "cache", ["accessed_at", "updated_at", "created_at"])
    if not _has("parse_queue_pending"):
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
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.PrimaryKeyConstraint("id"),
            sa.UniqueConstraint(
                "user_id", "chat_id", "mode", "bypass_cache", "url", name="uq_parse_queue_pending_dedupe"
            ),
        )
        op.create_index("ix_parse_queue_pending_user_id", "parse_queue_pending", ["user_id"])
        op.create_index("ix_parse_queue_pending_created_at", "parse_queue_pending", ["created_at"])


def downgrade() -> None:
    for table in ("parse_queue_pending", "cache", "settings", "forum_topics", "chats", "users"):
        if _has(table):
            op.drop_table(table)
