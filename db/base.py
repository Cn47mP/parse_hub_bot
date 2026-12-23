import enum
from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncAttrs
from sqlalchemy.orm import DeclarativeBase

_SENSITIVE_FIELDS = {"url", "entry_json", "config", "custom_content"}
_SCALAR_TYPES = (str, int, float, bool, datetime, enum.Enum, type(None))


def _short(value: object) -> str:
    text = repr(value)
    return text if len(text) <= 80 else text[:77] + "..."


class Base(AsyncAttrs, DeclarativeBase):
    def __str__(self) -> str:
        # 只输出标量字段且截断：Cache 的 url/entry_json、Settings 的
        # config、Queue 的 custom_content 不进 repr（日志泄漏）；已加载
        # 的 relationship 不碰，避免双向引用递归 repr（批次 F）。
        kv = ", ".join(
            f"{k}={'<...>' if k in _SENSITIVE_FIELDS else _short(v)}"
            for k, v in self.__dict__.items()
            if not k.startswith("_") and isinstance(v, _SCALAR_TYPES)
        )
        return f"{self.__class__.__name__}({kv})"

    def __repr__(self) -> str:
        return self.__str__()
