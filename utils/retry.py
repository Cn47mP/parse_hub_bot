"""统一异步重试 helper（审计第四批 #27，批次 D #4 扩分类）。

尝试次数、退避策略（固定/指数）、可重试判定、重试回调都可配；
取消不重试。批次 D：固定退避可加 jitter 避免整批同刻重试撞 CDN；
服务端 Retry-After（httpx 响应头 / 异常属性）覆盖本地退避。
HTTP 状态分类收敛在此，pipeline._step 与 image_download 共用：
403/404/410 等 4xx（408/425/429 除外）、超限、非媒体内容不做
步内重试；429/5xx/网络错误重试。未知错误默认仍重试（保持旧
语义：没见过的失败不轻易放弃，步内次数有限，队列层还有
1/5/15min 退避兜底）。
"""

from __future__ import annotations

import asyncio
import random
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

# Retry-After 尊重但封顶：服务端给几小时也不能把下载名额/信号量
# 吊死那么久，封顶后失败交给队列层 1/5/15min 退避再来。
MAX_RETRY_AFTER_SECONDS = 300.0

_DETERMINISTIC_MESSAGE_MARKERS = (
    "超过大小上限",
    "下载内容过大",
    "打包内容过大",
    "非媒体",
    "非图片内容",
    "不是图片",
    "Unsupported media type",
)


def _exception_chain(e: BaseException) -> list[BaseException]:
    """异常链（__cause__/__context__），防环。包装层（如图片下载的
    RuntimeError from HTTPStatusError）靠它找回原始状态码/响应头。"""
    chain: list[BaseException] = []
    seen: set[int] = set()
    cur: BaseException | None = e
    while cur is not None and id(cur) not in seen and len(chain) < 10:
        chain.append(cur)
        seen.add(id(cur))
        cur = cur.__cause__ or cur.__context__
    return chain


def http_status_code(e: BaseException) -> int | None:
    """从异常链取 HTTP 状态码：status_code（parsehub DownloadError）、
    response.status_code（httpx）、status 属性。"""
    for exc in _exception_chain(e):
        for value in (
            getattr(exc, "status_code", None),
            getattr(getattr(exc, "response", None), "status_code", None),
        ):
            if isinstance(value, int) and 100 <= value <= 599:
                return value
        # 裸 .status 只认 HTTP 客户端异常（aiohttp 等），普通异常的
        # .status 可能是业务状态码，误认会把可重试判成 4xx（C9）。
        value = getattr(exc, "status", None)
        module = type(exc).__module__
        if (
            isinstance(value, int)
            and 100 <= value <= 599
            and module.split(".")[0] in ("aiohttp", "httpx", "requests")
        ):
            return value
    return None


def _parse_retry_after_value(value: object) -> float | None:
    if value is None:
        return None
    if isinstance(value, int | float):
        seconds = float(value)
    else:
        text = str(value).strip()
        if not text:
            return None
        try:
            seconds = float(text)
        except ValueError:
            try:
                when = parsedate_to_datetime(text)
            except (TypeError, ValueError):
                return None
            if when is None:
                return None
            if when.tzinfo is None:
                when = when.replace(tzinfo=UTC)
            seconds = (when - datetime.now(UTC)).total_seconds()
    if seconds != seconds:  # NaN
        return None
    return min(max(seconds, 0.0), MAX_RETRY_AFTER_SECONDS)


def extract_retry_after(e: BaseException) -> float | None:
    """异常携带的 Retry-After 秒数（封顶 MAX_RETRY_AFTER_SECONDS）。

    依次看异常属性 retry_after / retry_after_seconds、异常或其
    response 的 headers（httpx Headers 与普通 dict 都认，大小写
    不敏感），并沿异常链找包装层底下的原始异常。
    """
    for exc in _exception_chain(e):
        for attr in ("retry_after", "retry_after_seconds"):
            parsed = _parse_retry_after_value(getattr(exc, attr, None))
            if parsed is not None:
                return parsed
        for headers in (
            getattr(exc, "headers", None),
            getattr(getattr(exc, "response", None), "headers", None),
        ):
            if headers is None:
                continue
            value = None
            get = getattr(headers, "get", None)
            if callable(get):
                value = get("Retry-After") or get("retry-after")
            if value is None and isinstance(headers, dict):
                for key, val in headers.items():
                    if str(key).lower() == "retry-after":
                        value = val
                        break
            parsed = _parse_retry_after_value(value)
            if parsed is not None:
                return parsed
    return None


def is_retryable_error(e: BaseException) -> bool:
    """步内/单图重试判定（批次 D #4）。

    不重试：显式 non_retryable/permanent_failure 标记、403/404/410
    等 4xx（408/425/429 除外）、超限、非媒体内容。
    重试：429/5xx、网络类异常、未知错误（保持旧语义）。
    步骤总超时 TimeoutError 的判定在 pipeline._step（只有它知道
    超时是不是本步 wait_for 触发的），不在这里一刀切。
    """
    for exc in _exception_chain(e):
        if getattr(exc, "non_retryable", False) or getattr(exc, "permanent_failure", False):
            return False
    # DownloadFallbackError 等带 attempts：任一可重试才步内重试，
    # 全 404/410 不再步内跑三遍（批次 F）
    attempts = getattr(e, "attempts", None)
    if attempts:
        return any(is_retryable_error(a.error) for a in attempts)
    status = http_status_code(e)
    if status is not None:
        return status in (408, 425, 429) or status >= 500
    if any(marker in str(e)[:80] for marker in _DETERMINISTIC_MESSAGE_MARKERS):
        return False
    return True


async def retry_async[T](
    action: Callable[[], Awaitable[T]],
    *,
    attempts: int = 3,
    delay: float | Sequence[float] = 1.0,
    backoff: float = 1.0,
    jitter: float = 0.0,
    retryable: Callable[[Exception], bool] | None = None,
    on_retry: Callable[[int, Exception], None] | None = None,
    max_retry_after: float = MAX_RETRY_AFTER_SECONDS,
) -> T:
    """执行 action，失败按退避重试；最后一次失败原样抛出。

    attempts 为总尝试次数；第 n 次失败后等待 delay * backoff**(n-1)，
    delay 也可传序列逐次指定（超出序列长度取最后一项）。
    jitter 为比例（0.5 = 再加 0~50% 随机量），整批同刻失败时把
    重试时刻打散。异常带 Retry-After 时以它覆盖本地退避（封顶见
    extract_retry_after），jitter 只在其上叠加、不会等得比服务端
    要求短。retryable 返回 False 立即抛出；CancelledError 永不重试。
    on_retry(attempt, error) 在每次决定重试时调用（attempt 从 1 计）。
    """
    if attempts < 1:
        raise ValueError("attempts 至少为 1")
    for attempt in range(1, attempts + 1):
        try:
            return await action()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if attempt >= attempts or (retryable is not None and not retryable(e)):
                raise
            if on_retry is not None:
                on_retry(attempt, e)
            if isinstance(delay, Sequence):
                wait = delay[min(attempt - 1, len(delay) - 1)]
            else:
                wait = delay * backoff ** (attempt - 1)
            retry_after = extract_retry_after(e)
            if retry_after is not None:
                retry_after = min(retry_after, max_retry_after)
            if retry_after is not None:
                wait = retry_after
            if jitter > 0 and wait > 0:
                wait += random.uniform(0, wait * jitter)
            await asyncio.sleep(wait)
    raise AssertionError("unreachable")  # pragma: no cover
