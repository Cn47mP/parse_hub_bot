import inspect
import logging
import re
import sys
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import loguru

if TYPE_CHECKING:
    from loguru import Logger

logger: "Logger" = loguru.logger.bind(name="Main")

_SENSITIVE_PARAM_RE = re.compile(
    r"token|cookie|session|secret|password|passwd|auth|credential|sign|key", re.I
)
_URL_RE = re.compile(r"https?://[^\s'\"<>]+")


def redact_url(url: str) -> str:
    """脱敏 URL 中的敏感查询参数（如 xsec_token），供日志使用。"""
    try:
        parts = urlsplit(url)
    except ValueError:
        return url
    if not parts.query:
        return url
    query = urlencode(
        [
            (k, "***" if _SENSITIVE_PARAM_RE.search(k) else v)
            for k, v in parse_qsl(parts.query, keep_blank_values=True)
        ]
    )
    return urlunsplit(parts._replace(query=query))


def _redact_record(record: Any) -> None:
    """loguru patcher：所有日志消息里的 URL 敏感参数统一脱敏。"""
    record["message"] = _URL_RE.sub(lambda m: redact_url(m.group(0)), record["message"])


def formatter(record: Any) -> str:
    record["extra"].setdefault("name", "UNNAMED")

    rid = record["extra"].get("req_id")
    if rid:
        return (
            "<green>{time:HH:mm:ss}</green> | "
            "<level>{level: <8}</level> | "
            "<cyan>{name}:{function}:{line}</cyan> | "
            "<level>[{extra[name]}][{extra[req_id]}] {message}</level>\n"
            "{exception}"
        )
    else:
        return (
            "<green>{time:HH:mm:ss}</green> | "
            "<level>{level: <8}</level> | "
            "<cyan>{name}:{function}:{line}</cyan> | "
            "<level>[{extra[name]}] {message}</level>\n"
            "{exception}"
        )


def setup_logging(debug: bool = False) -> None:
    logger.remove()

    # diagnose 默认开会把异常帧内变量（cookie 等）明文写进日志，必须关。
    logger.configure(patcher=_redact_record)
    level = "DEBUG" if debug else "INFO"
    logger.add(sys.stderr, level=level, format=formatter, diagnose=False, backtrace=False)

    logger.add(
        "logs/bot.log",
        rotation="10 MB",
        retention="14 days",
        level="INFO",
        format=formatter,
        enqueue=True,
        diagnose=False,
        backtrace=False,
    )

    if debug:
        logger.debug("调试模式已启用")


class InterceptHandler(logging.Handler):
    def emit(self, record: logging.LogRecord) -> None:
        try:
            level: str | int = logger.level(record.levelname).name
        except ValueError:
            level = record.levelno

        frame, depth = inspect.currentframe(), 0
        while frame:
            filename = frame.f_code.co_filename
            is_logging = filename == logging.__file__
            is_frozen = "importlib" in filename and "_bootstrap" in filename
            if depth > 0 and not (is_logging or is_frozen):
                break
            frame = frame.f_back
            depth += 1

        logger.opt(depth=depth, exception=record.exc_info).log(level, record.getMessage())


logging.basicConfig(handlers=[InterceptHandler()], level="ERROR", force=True)
setup_logging()
