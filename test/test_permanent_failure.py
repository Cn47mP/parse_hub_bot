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


def test_tiny_non_media_is_permanent(tmp_path):
    """死链假成功下载的错误响应（38 字节 JSON）不应队列重试三轮。"""
    from services.media import _is_tiny_non_media
    from services.parser import mark_permanent_failure

    f = tmp_path / "unknown_video"
    f.write_bytes(b'{"code":-404,"message":"x"}')
    err = ValueError(f"Unsupported media type: {f}")
    assert _is_tiny_non_media(f, err) is True
    reset_permanent_failure()
    mark_permanent_failure()
    assert permanent_failure_seen() is True
    reset_permanent_failure()


def test_large_unsupported_still_retryable(tmp_path):
    """大文件 Unsupported 可能是下载截断，重下可能好，不判永久。"""
    from services.media import _is_tiny_non_media

    f = tmp_path / "video.mp4"
    f.write_bytes(b"\0" * 4096)
    err = ValueError(f"Unsupported media type: {f}")
    assert _is_tiny_non_media(f, err) is False
    assert _is_tiny_non_media(f, RuntimeError("Unsupported media type")) is False
