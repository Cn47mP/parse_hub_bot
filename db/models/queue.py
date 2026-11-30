from __future__ import annotations

from datetime import datetime

from sqlalchemy import BigInteger, DateTime, Text, func
from sqlalchemy.orm import Mapped, mapped_column

from db.base import Base


class ParseQueueDone(Base):
    """已完成解析的 URL 记录（按用户隔离），用于重启后断点续跑时跳过。"""

    __tablename__ = "parse_queue_done"

    user_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, default=0)
    """请求用户 ID(req.msg.from_user.id)；无 from_user 时回退 chat_id，再回退 0。"""

    url: Mapped[str] = mapped_column(Text, primary_key=True)
    """用户原始分享链接(req.url), 不是 raw_url"""

    finished_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), index=True
    )
