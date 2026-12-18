"""统一异步重试 helper（审计第四批 #27）。

此前重试循环散落多处、退避各异。收敛为一处：尝试次数、退避
策略（固定/指数）、可重试判定、重试回调都可配；取消不重试。
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence


async def retry_async[T](
    action: Callable[[], Awaitable[T]],
    *,
    attempts: int = 3,
    delay: float | Sequence[float] = 1.0,
    backoff: float = 1.0,
    retryable: Callable[[Exception], bool] | None = None,
    on_retry: Callable[[int, Exception], None] | None = None,
) -> T:
    """执行 action，失败按退避重试；最后一次失败原样抛出。

    attempts 为总尝试次数；第 n 次失败后等待 delay * backoff**(n-1)，
    delay 也可传序列逐次指定（超出序列长度取最后一项）。
    retryable 返回 False 的异常立即抛出；CancelledError 永不重试。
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
            await asyncio.sleep(wait)
    raise AssertionError("unreachable")  # pragma: no cover
