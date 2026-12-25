import inspect
import logging
import re
import sys
import traceback
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import loguru

if TYPE_CHECKING:
    from loguru import Logger

logger: "Logger" = loguru.logger.bind(name="Main")

# 分段匹配（A14）：author/design/monkey 不误伤；__biz/sn/a_bogus 入名单
_SENSITIVE_SEGMENTS = {
    "token", "cookie", "session", "secret", "password", "passwd", "auth",
    "credential", "sign", "sig", "key", "code", "phpsessid", "sessdata",
    "api", "hash", "bot", "biz", "sn", "bogus", "xsec",
}


def _is_sensitive_param(name: str) -> bool:
    segments = [seg for seg in re.split(r"[^a-z0-9]+", name.lower()) if seg]
    return any(seg in _SENSITIVE_SEGMENTS for seg in segments)
_URL_RE = re.compile(r"(?:https?|socks5h?|ftp)://[^\s'\"<>]+", re.I)
# 非 URL 形态的凭据：Cookie 头、key=value 形式的会话/令牌。
# 值到空白/分号/逗号为止；Cookie 头整段（含多个 cookie）一并脱敏。
_COOKIE_HEADER_RE = re.compile(r"(?i)\b(cookie\s*:\s*)[^\r\n]+")
_KV_SECRET_RE = re.compile(
    r"(?i)\b(SESSDATA|PHPSESSID|api_hash|bot_token|access_token|refresh_token|"
    r"xsec_token|authorization)\s*[:=]\s*[^\s;,]+"
)


def redact_url(url: str) -> str:
    """脱敏 URL 供日志使用：去掉 userinfo 与 fragment，敏感查询参数打码。

    userinfo（代理/带凭据链接的 user:pass@）与 fragment（可能藏 token）
    一律不进日志；查询参数按敏感名打码，其余保留方便排查。
    """
    try:
        parts = urlsplit(url)
    except ValueError:
        return "***"
    netloc = parts.hostname or ""
    if ":" in netloc:  # IPv6 字面量
        netloc = f"[{netloc}]"
    try:
        port = parts.port
    except ValueError:
        port = None
    if port is not None:
        netloc = f"{netloc}:{port}"
    query = urlencode(
        [
            (k, "***" if _is_sensitive_param(k) else v)
            for k, v in parse_qsl(parts.query, keep_blank_values=True)
        ]
    )
    return urlunsplit(parts._replace(netloc=netloc, query=query, fragment=""))


def redact_text(text: str) -> str:
    """脱敏任意文本（异常信息等）：URL、Cookie 头、key=value 凭据统一打码。"""
    text = _URL_RE.sub(lambda m: redact_url(m.group(0)), text)
    text = _COOKIE_HEADER_RE.sub(r"\g<1>***", text)
    return _KV_SECRET_RE.sub(r"\g<1>=***", text)


def _redact_record(record: Any) -> None:
    """loguru patcher：消息与异常文本统一脱敏（URL/Cookie 头/凭据键值）。

    loguru 的 exception 占位符直接渲染 traceback，末行异常信息里的签名
    URL/cookie 不经 message 脱敏（审查复核 A4）。这里先把异常格式化成
    文本、脱敏后放进 extra，formatter 改用 extra 里的 exception_text。
    """
    record["message"] = redact_text(record["message"])
    exc = record.get("exception")
    if exc is not None and exc.type is not None:
        text = "".join(traceback.format_exception(exc.type, exc.value, exc.traceback))
        record.setdefault("extra", {})["exception_text"] = redact_text(text)
    else:
        record.setdefault("extra", {})["exception_text"] = ""


def formatter(record: Any) -> str:
    record["extra"].setdefault("name", "UNNAMED")

    rid = record["extra"].get("req_id")
    if rid:
        return (
            "<green>{time:HH:mm:ss}</green> | "
            "<level>{level: <8}</level> | "
            "<cyan>{name}:{function}:{line}</cyan> | "
            "<level>[{extra[name]}][{extra[req_id]}] {message}</level>\n"
            "{extra[exception_text]}"
        )
    else:
        return (
            "<green>{time:HH:mm:ss}</green> | "
            "<level>{level: <8}</level> | "
            "<cyan>{name}:{function}:{line}</cyan> | "
            "<level>[{extra[name]}] {message}</level>\n"
            "{extra[exception_text]}"
        )


def setup_logging(debug: bool = False) -> None:
    logger.remove()

    # diagnose 默认开会把异常帧内变量（cookie 等）明文写进日志，必须关。
    logger.configure(patcher=_redact_record)
    level = "DEBUG" if debug else "INFO"
    logger.add(sys.stderr, level=level, format=formatter, diagnose=False, backtrace=False)

    log_file = Path(__file__).resolve().parent / "logs" / "bot.log"
    log_file.parent.mkdir(parents=True, exist_ok=True)
    logger.add(
        log_file,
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
