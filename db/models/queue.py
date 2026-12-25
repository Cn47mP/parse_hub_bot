from __future__ import annotations

from datetime import datetime

from sqlalchemy import BigInteger, Boolean, DateTime, Integer, String, Text, UniqueConstraint, func
from sqlalchemy.orm import Mapped, mapped_column

from db.base import Base


class ParseQueueDone(Base):
    """已完成解析的 URL 记录，用于重启后断点续跑时跳过。

    去重键 (user_id, chat_id, mode, url, custom_content)：同一链接在
    不同聊天/模式/自定义文案下是不同产物，不能互相吞。不含
    bypass_cache：/jxjx 成功后普通重发必须命中跳过（批次 B #2）。
    """

    __tablename__ = "parse_queue_done"

    user_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, default=0)
    """请求用户 ID(req.msg.from_user.id)；无 from_user 时回退 chat_id，再回退 0。"""

    chat_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, default=0)
    mode: Mapped[str] = mapped_column(String(32), primary_key=True, default="preview")

    url: Mapped[str] = mapped_column(Text, primary_key=True)
    """用户原始分享链接(req.url), 不是 raw_url"""

    custom_content: Mapped[str] = mapped_column(Text, primary_key=True, default="")
    """自定义文案；判定见 queue._is_done。"""
    form_key: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default="")
    """形态签名（A5）：改 /cfg 形态后重发同链接重新解析。"""

    finished_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), index=True
    )


class ParseQueuePending(Base):
    """待处理解析任务（入队时落库、结束时删除），进程重启后据此恢复队列。

    只存重建 ParseRequest 所需的最小字段；config/lang 在恢复时按当前设置重读，
    原始消息在恢复时按 chat_id+msg_id 向 Telegram 重新拉取。
    """

    __tablename__ = "parse_queue_pending"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    user_id: Mapped[int] = mapped_column(BigInteger, nullable=False, index=True)
    """去重隔离键，与 ParseQueueDone.user_id 同义。"""

    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    msg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    url: Mapped[str] = mapped_column(Text, nullable=False)
    mode: Mapped[str] = mapped_column(String(32), nullable=False, default="preview")
    bypass_cache: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    delete_share_url_msg: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    custom_content: Mapped[str] = mapped_column(Text, nullable=False, default="")
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    """已自动重试次数（失败退避重入队时 +1，成功或超次删行）。"""
    next_retry_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    partial_state: Mapped[str | None] = mapped_column(Text, nullable=True)
    """缺图补全状态 JSON（C2/C10），重启恢复带上。"""
    """下次自动重试时间；重启恢复时据此判断是否仍在退避期。"""
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), index=True
    )

    __table_args__ = (
        UniqueConstraint(
            "user_id",
            "chat_id",
            "mode",
            "bypass_cache",
            "url",
            "custom_content",
            name="uq_parse_queue_pending_dedupe",
        ),
    )
