"""永久性解析失败不自动重试（2026-12-21）。

小红书裸链接被风控、旧短链映射失效这类失败重试结果一样，
队列层 1/5/15min 自动重试应跳过；网络类/未知错误照常重试。
"""

from parsehub.types import (
    ContentUnavailableError,
    FallbackAttempt,
    FallbackError,
    ParseError,
)

from services.parser import (
    _is_retryable,
    is_permanent_failure,
    permanent_failure_seen,
    reset_permanent_failure,
)


def test_wind_control_is_permanent():
    assert is_permanent_failure(ParseError("被风控拦截")) is True


def test_dead_short_link_is_permanent():
    err = ParseError("未获取到有效的帖子链接")
    assert is_permanent_failure(err) is True
    # 解析层内部零间隔重试也应跳过
    assert _is_retryable(err) is False


def test_content_unavailable_is_permanent():
    assert is_permanent_failure(ContentUnavailableError("x")) is True


def test_fallback_all_permanent():
    err = FallbackError(
        [
            FallbackAttempt("cookie", ParseError("被风控拦截")),
            FallbackAttempt("游客 session", ParseError("被风控拦截")),
        ]
    )
    assert is_permanent_failure(err) is True


def test_fallback_with_transient_layer_not_permanent():
    err = FallbackError(
        [
            FallbackAttempt("cookie", ParseError("被风控拦截")),
            FallbackAttempt("移动端", TimeoutError()),
        ]
    )
    assert is_permanent_failure(err) is False


def test_transient_and_unknown_not_permanent():
    assert is_permanent_failure(TimeoutError()) is False
    assert is_permanent_failure(ParseError("网络连接错误")) is False
    assert is_permanent_failure(RuntimeError("没见过的错误")) is False


def test_seen_flag_reset():
    reset_permanent_failure()
    assert permanent_failure_seen() is False
