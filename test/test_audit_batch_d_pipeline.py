# 批次 D【流水线簇】回归测试：看门狗竞态/多文件、重试分类、
# 8GB/空下载、run_subprocess、raw/zip tiny、图集信号量、清理竞态、
# core watchdog。语义不变项（60s/120s/20KB/s、并发数）不在此改。
import asyncio
import io
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from parsehub import DownloadResult
from parsehub.types import ImageFile, ImageRef, LivePhotoFile, PostType, VideoFile
from PIL import Image

import core.watchdog as core_watchdog
import services.image_download as image_download
import services.media as media_mod
import services.pipeline as pipeline_mod
import utils.helpers as helpers
import utils.retry as retry_mod
from services.image_download import download_images_parallel
from services.parser import permanent_failure_seen, reset_permanent_failure
from services.pipeline import (
    DownloadStallError,
    DownloadTooLargeError,
    ParsePipeline,
    PipelineProgressCallback,
    PipelineResult,
    _dir_progress_snapshot,
    _download_total_size,
    _validate_download_media,
    run_with_stall_watchdog,
)
from utils.helpers import run_subprocess, sniff_media_format
from utils.retry import extract_retry_after, is_retryable_error, retry_async


def _image_bytes(fmt: str = "JPEG") -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (8, 8), (200, 30, 30)).save(buf, fmt)
    return buf.getvalue()


class _Reporter:
    def __init__(self, report_error_raises: bool = False):
        self.errors: list = []
        self.report_error_raises = report_error_raises

    async def report(self, text: str) -> None:
        pass

    async def report_error(self, stage: str, error: Exception) -> None:
        self.errors.append((stage, error))
        if self.report_error_raises:
            raise RuntimeError("reporter boom")

    async def dismiss(self) -> None:
        pass


def _pipeline(reporter: _Reporter | None = None, **overrides: Any) -> ParsePipeline:
    kwargs: dict[str, Any] = {"singleflight": False, "t": lambda s: s}
    kwargs.update(overrides)
    return ParsePipeline(
        "https://example.com/1",
        "https://example.com/1",
        cast(Any, reporter or _Reporter()),
        **kwargs,
    )


_REAL_ASYNC_CLIENT = httpx.AsyncClient


def _mock_client(monkeypatch: pytest.MonkeyPatch, handler: Any) -> None:
    transport = httpx.MockTransport(handler)
    real_client = _REAL_ASYNC_CLIENT
    monkeypatch.setattr(
        "services.image_download.httpx.AsyncClient",
        lambda **kw: real_client(
            transport=transport, **{k: v for k, v in kw.items() if k != "proxy"}
        ),
    )


# --- #3 看门狗：回调真增长 / 多文件累计 / 豁免边界 ---------------------


def test_progress_callback_same_value_heartbeat_not_progress():
    cb = PipelineProgressCallback(cast(Any, _Reporter()), _t=cast(Any, lambda s: s))

    async def main():
        await cb(1000, 100_000, "bytes")
        assert cb.cumulative_bytes == 1000
        cb.last_progress_at = 0.0
        await cb(1000, 100_000, "bytes")  # 同值心跳
        assert cb.last_progress_at == 0.0
        await cb(2000, 100_000, "bytes")
        assert cb.last_progress_at > 0
        # 换文件 current 重置：累计单调、generation 自增
        gen = cb.progress_generation
        await cb(500, 50_000, "bytes")
        assert cb.cumulative_bytes == 2500
        assert cb.last_current == 500 and cb.last_total == 50_000
        assert cb.progress_generation > gen
        # 计数同值不算进展
        await cb(1, 10, "count")
        cb.last_progress_at = 0.0
        await cb(1, 10, "count")
        assert cb.last_progress_at == 0.0
        await cb(2, 10, "count")
        assert cb.last_progress_at > 0

    asyncio.run(main())


def test_same_value_heartbeat_does_not_keep_download_alive(tmp_path):
    cb = PipelineProgressCallback(cast(Any, _Reporter()), _t=cast(Any, lambda s: s))

    async def heartbeat_only():
        await cb(1000, 100_000, "bytes")
        while True:
            await cb(1000, 100_000, "bytes")
            await asyncio.sleep(0.05)

    async def main():
        with pytest.raises(DownloadStallError):
            await run_with_stall_watchdog(
                heartbeat_only, tmp_path, cb, stall_timeout=0.3, poll_interval=0.05
            )

    asyncio.run(main())


def test_snapshot_allocated_bytes_not_logical(tmp_path):
    f = tmp_path / "prealloc.mp4"
    with f.open("wb") as fh:
        fh.truncate(64 * 1024 * 1024)  # 稀疏预分配：逻辑大、分配小
    count, logical, allocated, _mtime = _dir_progress_snapshot(tmp_path)
    assert count == 1
    assert logical == 64 * 1024 * 1024
    assert allocated < logical // 4


def test_rate_uses_callback_cumulative_not_prealloc_logical(tmp_path):
    cb = PipelineProgressCallback(cast(Any, _Reporter()), _t=cast(Any, lambda s: s))

    async def drip_prealloc():
        f = tmp_path / "v.mp4"
        with f.open("wb") as fh:
            fh.truncate(64 * 1024 * 1024)
        current = 0
        while True:
            current += 1024
            await cb(current, 64 * 1024 * 1024, "bytes")
            await asyncio.sleep(0.1)

    async def main():
        with pytest.raises(DownloadStallError, match="滴速"):
            await run_with_stall_watchdog(
                drip_prealloc, tmp_path, cb, stall_timeout=60, poll_interval=0.05,
                rate_window=0.6, min_rate_bytes=100 * 1024,
            )

    asyncio.run(main())


def test_near_complete_remaining_too_large_not_exempt(tmp_path):
    cb = PipelineProgressCallback(cast(Any, _Reporter()), _t=cast(Any, lambda s: s))

    async def drip_tail():
        await cb(950_000, 1_000_000, "bytes")
        while True:
            await asyncio.sleep(0.1)

    async def main():
        with pytest.raises(DownloadStallError, match="滴速"):
            await run_with_stall_watchdog(
                drip_tail, tmp_path, cb, stall_timeout=60, poll_interval=0.05,
                rate_window=0.4, min_rate_bytes=100 * 1024,
                near_complete_max_remaining=1000,  # 剩余 50KB > 上限
            )

    asyncio.run(main())


def test_near_complete_exemption_has_no_time_cap(tmp_path):
    # C6: 近完成滴速尾段不设豁免总时长，只看进展；慢慢下完不被掐
    cb = PipelineProgressCallback(cast(Any, _Reporter()), _t=cast(Any, lambda s: s))

    async def drip_tail():
        current = 950
        await cb(current, 1000, "bytes")
        while current < 1000:
            await asyncio.sleep(0.05)
            current += 2
            await cb(current, 1000, "bytes")
        return "done"

    async def main():
        result = await run_with_stall_watchdog(
            drip_tail, tmp_path, cb, stall_timeout=60, poll_interval=0.05,
            rate_window=0.3, min_rate_bytes=100 * 1024,
            near_complete_max_seconds=0.3,
        )
        assert result == "done"

    asyncio.run(main())


def test_watchdog_task_done_during_snapshot_not_killed(tmp_path, monkeypatch):
    calls = {"n": 0}

    def slow_snapshot(watch_dir):
        calls["n"] += 1
        if calls["n"] > 1:
            time.sleep(0.3)  # 快照期间下载完成
        return (0, 0, 0, 0)

    monkeypatch.setattr(pipeline_mod, "_dir_progress_snapshot", slow_snapshot)

    async def quick():
        await asyncio.sleep(0.1)
        return "done"

    result = asyncio.run(
        run_with_stall_watchdog(quick, tmp_path, stall_timeout=0.05, poll_interval=0.01)
    )
    assert result == "done"


def test_watchdog_cancel_during_initial_snapshot_no_orphan(tmp_path, monkeypatch):
    def slow_snapshot(watch_dir):
        time.sleep(0.3)
        return (0, 0, 0, 0)

    monkeypatch.setattr(pipeline_mod, "_dir_progress_snapshot", slow_snapshot)
    started = False

    async def action():
        nonlocal started
        started = True
        await asyncio.sleep(60)

    async def main():
        task = asyncio.ensure_future(run_with_stall_watchdog(action, tmp_path))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0.35)
        assert started is False

    asyncio.run(main())


# --- #5 8GB 熔断 / 空下载校验 -------------------------------------------


def test_watchdog_oversize_fuse_marks_permanent(tmp_path):
    async def write_big():
        (tmp_path / "big.bin").write_bytes(b"x" * 200_000)
        await asyncio.sleep(60)

    async def main():
        reset_permanent_failure()
        with pytest.raises(DownloadTooLargeError):
            await run_with_stall_watchdog(
                write_big, tmp_path, stall_timeout=60, poll_interval=0.05,
                max_total_bytes=10_000,
            )
        assert permanent_failure_seen() is True
        reset_permanent_failure()

    asyncio.run(main())


def test_download_total_size_rglob_and_stat_failure(tmp_path):
    (tmp_path / "a.mp4").write_bytes(b"x" * 100)
    sub = tmp_path / "processed"
    sub.mkdir()
    (sub / "b.m4s").write_bytes(b"y" * 50)
    (tmp_path / "metadata.json").write_bytes(b"z" * 10)
    assert _download_total_size(tmp_path) == 160
    (tmp_path / "broken").symlink_to(tmp_path / "nonexistent")
    with pytest.raises(OSError):
        _download_total_size(tmp_path)


def test_validate_download_media_empty_missing_zero_live(tmp_path):
    empty = DownloadResult([], tmp_path)
    assert _validate_download_media(empty) is not None

    missing = DownloadResult([ImageFile(path=tmp_path / "no.jpg", width=1, height=1)], tmp_path)
    assert "缺失" in (_validate_download_media(missing) or "")

    zero_path = tmp_path / "zero.jpg"
    zero_path.write_bytes(b"")
    zero = DownloadResult([ImageFile(path=zero_path, width=1, height=1)], tmp_path)
    assert "为空" in (_validate_download_media(zero) or "")

    img = tmp_path / "live.jpg"
    img.write_bytes(_image_bytes())
    live_no_video = DownloadResult(
        [LivePhotoFile(path=img, width=1, height=1, video_path=None)], tmp_path
    )
    assert "实况视频段" in (_validate_download_media(live_no_video) or "")

    vid = tmp_path / "live.mov"
    vid.write_bytes(b"")
    live_zero = DownloadResult([LivePhotoFile(path=img, width=1, height=1, video_path=vid)], tmp_path)
    assert "实况视频段" in (_validate_download_media(live_zero) or "")

    vid.write_bytes(b"v" * 100)
    live_ok = DownloadResult([LivePhotoFile(path=img, width=1, height=1, video_path=vid)], tmp_path)
    assert _validate_download_media(live_ok) is None


def test_richtext_skip_download_not_killed_by_empty_validation():
    pipe = _pipeline(richtext_skip_download=True)
    parse_result = SimpleNamespace(type=PostType.RICHTEXT, media=[])
    assert pipe._should_skip_download(cast(Any, parse_result)) is True


def test_no_media_parse_result_skips_download_text_only():
    # 推特直播回放卡片/纯文本帖：解析成功但 media 为空。此前仍进
    # 下载，空 download 被校验判失败，队列 1/5/15min 重试三轮。
    pipe = _pipeline()
    parse_result = SimpleNamespace(type=PostType.MULTIMEDIA, media=[])
    assert pipe._should_skip_download(cast(Any, parse_result)) is True
    # 补图重试重新解析无媒体不能假装补齐：不跳过，照常失败结算
    pipe_partial = _pipeline(only_media_indices=[1])
    assert pipe_partial._should_skip_download(cast(Any, parse_result)) is False


def test_download_step_empty_media_fails_and_cleans(tmp_path, monkeypatch):
    out = tmp_path / "out"
    out.mkdir()
    (out / "metadata.json").write_bytes(b"{}")
    download = DownloadResult([], out)
    reporter = _Reporter()
    pipe = _pipeline(reporter)

    async def _noop(*a: Any, **k: Any) -> None:
        return None

    monkeypatch.setattr(pipeline_mod.lanes, "acquire_backlog", _noop)
    monkeypatch.setattr(pipeline_mod.lanes, "acquire_download", _noop)
    monkeypatch.setattr(pipeline_mod.lanes, "release_download", lambda: None)
    monkeypatch.setattr(pipeline_mod.lanes, "release_backlog", lambda: None)

    async def fake_step(*a: Any, **k: Any) -> Any:
        return download

    monkeypatch.setattr(pipe, "_step", fake_step)
    ps = SimpleNamespace(get_platform_or_none=lambda url: SimpleNamespace(id="x"))
    result = asyncio.run(pipe._download_step(cast(Any, ps), cast(Any, SimpleNamespace(media=[]))))
    assert result is None
    assert reporter.errors
    assert not out.exists()


# --- #4 重试分类 / jitter / Retry-After ----------------------------------


def test_is_retryable_error_classification():
    def with_status(code: int) -> Exception:
        err = RuntimeError(f"http {code}")
        err.status_code = code  # type: ignore[attr-defined]
        return err

    for code in (400, 401, 403, 404, 410, 416):
        assert is_retryable_error(with_status(code)) is False
    for code in (408, 425, 429, 500, 502, 503):
        assert is_retryable_error(with_status(code)) is True
    assert is_retryable_error(ValueError("图片超过大小上限 100 字节")) is False
    assert is_retryable_error(ValueError("非图片内容")) is False
    assert is_retryable_error(ConnectionError("reset")) is True
    assert is_retryable_error(RuntimeError("unknown")) is True
    # C9: 普通异常的业务 .status 不当 HTTP 状态码误分类
    biz = RuntimeError("biz")
    biz.status = 404  # type: ignore[attr-defined]
    assert is_retryable_error(biz) is True
    # C9: 确定性文案只认开头附近，正文深处出现不误杀
    assert is_retryable_error(ValueError("x" * 100 + "非图片内容")) is True


def test_retry_async_jitter_and_retry_after(monkeypatch):
    sleeps: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    monkeypatch.setattr(retry_mod.asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(retry_mod.random, "uniform", lambda a, b: b)

    calls = {"n": 0}

    async def flaky() -> str:
        calls["n"] += 1
        if calls["n"] < 2:
            raise ValueError("boom")
        return "ok"

    assert asyncio.run(retry_async(flaky, attempts=3, delay=1.0, jitter=0.5)) == "ok"
    assert sleeps == [1.5]

    sleeps.clear()
    calls["n"] = 0

    async def rate_limited() -> str:
        calls["n"] += 1
        if calls["n"] < 2:
            err = RuntimeError("429")
            err.response = SimpleNamespace(  # type: ignore[attr-defined]
                status_code=429, headers={"Retry-After": "7"}
            )
            raise err
        return "ok"

    assert asyncio.run(retry_async(rate_limited, attempts=3, delay=1.0)) == "ok"
    assert sleeps == [7.0]  # Retry-After 覆盖本地退避

    err = RuntimeError("x")
    err.retry_after = 99999  # type: ignore[attr-defined]
    assert extract_retry_after(err) == retry_mod.MAX_RETRY_AFTER_SECONDS


def test_step_retry_classification_and_cleanup():
    async def main():
        # 404 不步内重试
        pipe = _pipeline()
        calls = {"n": 0}
        cleaned: list[bool] = []

        async def not_found():
            calls["n"] += 1
            err = RuntimeError("404")
            err.status_code = 404  # type: ignore[attr-defined]
            raise err

        async def cleanup() -> None:
            cleaned.append(True)

        result = await pipe._step(
            "下载", not_found, cleanup=cleanup, timeout=60, retries=2, retry_delay=0.01
        )
        assert result is None and calls["n"] == 1 and cleaned == [True]

        # 503 重试到上限
        calls["n"] = 0

        async def unavailable():
            calls["n"] += 1
            err = RuntimeError("503")
            err.status_code = 503  # type: ignore[attr-defined]
            raise err

        result = await pipe._step("下载", unavailable, timeout=60, retries=2, retry_delay=0.01)
        assert result is None and calls["n"] == 3

        # 步骤总超时不重试
        calls["n"] = 0

        async def hang():
            calls["n"] += 1
            await asyncio.sleep(60)

        result = await pipe._step("下载", hang, timeout=0.05, retries=2, retry_delay=0.01)
        assert result is None and calls["n"] == 1

        # stall 可重试
        calls["n"] = 0

        async def stall_then_ok():
            calls["n"] += 1
            if calls["n"] < 2:
                raise DownloadStallError("stall")
            return "ok"

        result = await pipe._step(
            "下载", stall_then_ok, timeout=60, retries=2, retry_delay=0.01
        )
        assert result == "ok" and calls["n"] == 2

    asyncio.run(main())


def test_step_cleanup_on_cancel_and_report_error_failure():
    async def main():
        # report_error 抛错不掩盖原错、不跳 cleanup
        pipe = _pipeline(_Reporter(report_error_raises=True))
        cleaned: list[bool] = []

        async def fail():
            raise ValueError("orig")

        async def cleanup() -> None:
            cleaned.append(True)

        assert await pipe._step("下载", fail, cleanup=cleanup) is None
        assert cleaned == [True]

        # 取消时 cleanup 照跑
        cleaned.clear()

        async def hang():
            await asyncio.sleep(60)

        task = asyncio.ensure_future(pipe._step("下载", hang, cleanup=cleanup))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert cleaned == [True]

    asyncio.run(main())


# --- #4/#14 image_download 分类 / 内容校验 / 信号量 -----------------------


def test_image_download_status_classification(tmp_path, monkeypatch):
    for code, permanent in ((404, True), (410, True), (403, False)):
        attempts = {"n": 0}

        def handler(request: httpx.Request, code: int = code, attempts: dict = attempts) -> httpx.Response:
            attempts["n"] += 1
            return httpx.Response(code, content=b"nope")

        _mock_client(monkeypatch, handler)

        async def main(attempts: dict = attempts, permanent: bool = permanent):
            reset_permanent_failure()
            with pytest.raises(RuntimeError):
                await download_images_parallel(
                    [ImageRef(url="https://img/x.jpg", ext="jpg")], tmp_path, "album"
                )
            assert attempts["n"] == 1  # 确定性失败不重试
            assert permanent_failure_seen() is permanent
            reset_permanent_failure()

        asyncio.run(main())


def test_image_download_429_retry_after_then_ok(tmp_path, monkeypatch):
    attempts = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["n"] += 1
        if attempts["n"] < 2:
            return httpx.Response(429, headers={"Retry-After": "0"}, content=b"slow")
        return httpx.Response(200, content=_image_bytes())

    _mock_client(monkeypatch, handler)
    result = asyncio.run(
        download_images_parallel(
            [ImageRef(url="https://img/x.jpg", ext="jpg")], tmp_path, "album"
        )
    )
    assert attempts["n"] == 2
    assert len(result.media) == 1
    result.delete()


def test_image_download_html_200_permanent_no_retry(tmp_path, monkeypatch):
    attempts = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["n"] += 1
        return httpx.Response(200, content=b"<html><body>error</body></html>")

    _mock_client(monkeypatch, handler)

    async def main():
        reset_permanent_failure()
        with pytest.raises(RuntimeError, match="非图片内容"):
            await download_images_parallel(
                [ImageRef(url="https://img/x.jpg", ext="jpg")], tmp_path, "album"
            )
        assert attempts["n"] == 1
        assert permanent_failure_seen() is True
        reset_permanent_failure()

    asyncio.run(main())


def test_image_download_oversize_permanent(tmp_path, monkeypatch):
    monkeypatch.setattr(image_download, "MAX_IMAGE_BYTES", 10)
    _mock_client(monkeypatch, lambda req: httpx.Response(200, content=_image_bytes()))

    async def main():
        reset_permanent_failure()
        with pytest.raises(RuntimeError, match="超过大小上限"):
            await download_images_parallel(
                [ImageRef(url="https://img/x.jpg", ext="jpg")], tmp_path, "album"
            )
        assert permanent_failure_seen() is True
        reset_permanent_failure()

    asyncio.run(main())


def test_image_download_sniff_ext_name_sanitize_progress(tmp_path, monkeypatch):
    _mock_client(
        monkeypatch, lambda req: httpx.Response(200, content=_image_bytes("WEBP"))
    )
    seen: list[tuple[int, int, str]] = []

    async def progress_cb(current: int, total: int, unit: str) -> None:
        seen.append((current, total, unit))

    result = asyncio.run(
        download_images_parallel(
            [ImageRef(url="https://img/x.jpg", ext="../../evil")],
            tmp_path,
            "../../etc/passwd",
            progress_cb=progress_cb,
        )
    )
    path = Path(result.media[0].path)
    assert path.suffix == ".webp"  # 扩展名以嗅探为准
    assert path.parent.parent == tmp_path  # name 清洗后不穿越
    assert ".." not in path.name
    assert any(unit == "bytes" and current > 0 for current, _t, unit in seen)
    assert seen[-1] == (1, 1, "count")
    result.delete()


def test_image_download_backoff_releases_semaphore(tmp_path, monkeypatch):
    order: list[str] = []
    attempts: dict[str, int] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        key = str(request.url)
        attempts[key] = attempts.get(key, 0) + 1
        order.append(key)
        if "flaky" in key and attempts[key] < 2:
            return httpx.Response(500, content=b"err")
        return httpx.Response(200, content=_image_bytes())

    _mock_client(monkeypatch, handler)
    refs = [
        ImageRef(url="https://img/flaky.jpg", ext="jpg"),
        ImageRef(url="https://img/ok.jpg", ext="jpg"),
    ]
    result = asyncio.run(
        download_images_parallel(refs, tmp_path, "album", concurrency=1)
    )
    # flaky 退避期间 ok 先下载，flaky 的重试在最后
    assert order == [
        "https://img/flaky.jpg",
        "https://img/ok.jpg",
        "https://img/flaky.jpg",
    ]
    result.delete()


# --- #10 run_subprocess ----------------------------------------------------


def test_run_subprocess_stderr_tail_stdout_full():
    code = (
        "import sys; sys.stdout.write('o'*100000);"
        "sys.stderr.write('x'*200000 + 'TAIL')"
    )
    rc, out, err = asyncio.run(run_subprocess(["python3", "-c", code]))
    assert rc == 0
    assert len(out) == 100_000
    assert len(err) == helpers._STDERR_TAIL_BYTES
    assert err.endswith(b"TAIL")


def test_run_subprocess_spawn_cancel_kills_child(monkeypatch):
    killed: list[bool] = []

    class FakeProc:
        returncode = None
        stdout = None
        stderr = None
        pid = 4242

        def kill(self) -> None:
            killed.append(True)
            self.returncode = -9

        async def wait(self) -> int:
            return -9

    async def slow_spawn(*args: Any, **kwargs: Any) -> FakeProc:
        await asyncio.sleep(0.2)
        return FakeProc()

    monkeypatch.setattr(asyncio, "create_subprocess_exec", slow_spawn)

    async def main():
        task = asyncio.ensure_future(run_subprocess(["sleep", "30"]))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert killed == [True]

    asyncio.run(main())


def test_run_subprocess_kill_wait_timeout_fallback(monkeypatch):
    monkeypatch.setattr(helpers, "_KILL_WAIT_TIMEOUT", 0.05)
    kills: list[bool] = []

    class StubbornProc:
        returncode = None
        stdout = None
        stderr = None
        pid = 4243

        def kill(self) -> None:
            kills.append(True)

        async def wait(self) -> int:
            await asyncio.sleep(60)
            return 0

    async def fake_spawn(*args: Any, **kwargs: Any) -> StubbornProc:
        return StubbornProc()

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_spawn)

    async def main():
        start = time.monotonic()
        with pytest.raises(TimeoutError):
            await run_subprocess(["sleep", "30"], timeout=0.05)
        assert time.monotonic() - start < 5
        assert len(kills) == 2  # 超时再 kill 一次后放弃，不挂死

    asyncio.run(main())


# --- #14 tiny 非媒体 --------------------------------------------------------


def test_sniff_and_tiny_non_media(tmp_path, monkeypatch):
    assert sniff_media_format(b'{"code":-404}') is None
    assert sniff_media_format(b"<html>") is None
    assert sniff_media_format(b"ID3\x03\x00") == "mp3"

    tiny_json = tmp_path / "dead.mp3"
    tiny_json.write_bytes(b'{"code":-404,"message":"x"}')
    tiny_mp3 = tmp_path / "ok.mp3"
    tiny_mp3.write_bytes(b"ID3\x03\x00\x00\x00\x00\x00\x00" + b"\xff\xfb" + b"\x00" * 50)
    tiny_jpg = tmp_path / "ok.jpg"
    tiny_jpg.write_bytes(_image_bytes())

    async def main():
        assert await media_mod.is_tiny_non_media(tiny_json) is True
        assert await media_mod.is_tiny_non_media(tiny_mp3) is False
        assert await media_mod.is_tiny_non_media(tiny_jpg) is False
        # magic 未知但 ffprobe 探到流：放行不误判
        exotic = tmp_path / "exotic.bin"
        exotic.write_bytes(b"\x01\x02\x03\x04" * 10)

        async def fake_probe(path):
            return SimpleNamespace(
                format_name="mp3", has_video=False, audio_codec="mp3", video_codec=""
            )

        monkeypatch.setattr(media_mod, "probe_file", fake_probe)
        monkeypatch.setattr(media_mod, "cached_probe", lambda path: None)
        assert await media_mod.is_tiny_non_media(exotic) is False

    asyncio.run(main())


def test_process_media_files_tiny_json_named_mp3_permanent(tmp_path, monkeypatch):
    tiny = tmp_path / "dead.mp3"
    tiny.write_bytes(b'{"code":-404}')

    class FakeProcessor:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        async def process(self, path: Any) -> Any:
            # 音频分支直通假成功，tiny 预检必须先拦
            return SimpleNamespace(output_paths=[Path(path)], temp_dir=None, as_photos=False)

    monkeypatch.setattr(media_mod, "MediaProcessingUnit", FakeProcessor)
    download = SimpleNamespace(
        output_dir=tmp_path, media=[SimpleNamespace(path=str(tiny))]
    )

    async def main():
        reset_permanent_failure()
        with pytest.raises(ValueError, match="Unsupported"):
            await media_mod.process_media_files(cast(Any, download))
        assert permanent_failure_seen() is True
        reset_permanent_failure()

    asyncio.run(main())


def test_raw_pipeline_tiny_non_media_permanent(tmp_path, monkeypatch):
    out = tmp_path / "out"
    out.mkdir()
    tiny = out / "dead.jpg"
    tiny.write_bytes(b'{"code":-404}')
    download = DownloadResult([ImageFile(path=tiny, width=1, height=1)], out)
    reporter = _Reporter()
    pipe = _pipeline(reporter, skip_media_processing=True)

    async def _noop(*a: Any, **k: Any) -> None:
        return None

    monkeypatch.setattr(pipeline_mod.lanes, "acquire", _noop)
    parse_result = SimpleNamespace(media=[])

    async def main():
        reset_permanent_failure()
        result = await pipe._process_step(
            cast(Any, parse_result), cast(Any, parse_result), download
        )
        assert result is None
        assert permanent_failure_seen() is True
        reset_permanent_failure()

    asyncio.run(main())
    assert reporter.errors
    assert not out.exists()


def test_raw_pipeline_tiny_legit_mp3_passes(tmp_path, monkeypatch):
    out = tmp_path / "out"
    out.mkdir()
    mp3 = out / "ok.mp3"
    mp3.write_bytes(b"ID3\x03\x00\x00\x00\x00\x00\x00" + b"\xff\xfb" + b"\x00" * 50)
    from parsehub.types import MusicFile

    download = DownloadResult([MusicFile(path=mp3, duration=1)], out)
    pipe = _pipeline(skip_media_processing=True, slideshow_to_images=False)

    async def _noop(*a: Any, **k: Any) -> None:
        return None

    monkeypatch.setattr(pipeline_mod.lanes, "acquire", _noop)
    parse_result = SimpleNamespace(media=[])
    result = asyncio.run(
        pipe._process_step(cast(Any, parse_result), cast(Any, parse_result), download)
    )
    assert result is not None
    assert len(result.processed_list) == 1


# --- #17 图集信号量分离 -----------------------------------------------------


def test_process_media_files_video_does_not_block_images(tmp_path, monkeypatch):
    files: list[Any] = []
    for i in range(3):
        p = tmp_path / f"v{i}.mp4"
        p.write_bytes(b"v" * 2048)
        files.append(VideoFile(path=p, width=1, height=1, duration=1))
    for i in range(3):
        p = tmp_path / f"i{i}.jpg"
        p.write_bytes(_image_bytes())
        files.append(ImageFile(path=p, width=1, height=1))

    release = asyncio.Event()
    started_videos: list[str] = []
    done_images: list[str] = []

    class FakeProcessor:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        async def process(self, path: Any) -> Any:
            path = Path(path)
            if path.suffix == ".mp4":
                started_videos.append(path.name)
                await release.wait()
            else:
                done_images.append(path.name)
            return SimpleNamespace(output_paths=[path], temp_dir=None, as_photos=False)

    monkeypatch.setattr(media_mod, "MediaProcessingUnit", FakeProcessor)
    download = DownloadResult(files, tmp_path)

    async def main():
        task = asyncio.ensure_future(media_mod.process_media_files(download))
        await asyncio.sleep(0.2)
        # 视频占满视频路（2 路）等转码时，图片照常处理完
        assert len(started_videos) == 2
        assert len(done_images) == 3
        release.set()
        processed = await task
        assert [Path(p.source.path).name for p in processed] == [
            "v0.mp4", "v1.mp4", "v2.mp4", "i0.jpg", "i1.jpg", "i2.jpg",
        ]

    asyncio.run(main())


# --- #18 清理竞态 ------------------------------------------------------------


def test_cover_cleanup_waits_for_task_before_delete(tmp_path):
    async def main():
        pipe = _pipeline()
        pipe._cover_dir = tempfile.TemporaryDirectory(dir=tmp_path)
        cover_path = Path(pipe._cover_dir.name)

        async def cover_work() -> dict[int, str]:
            try:
                await asyncio.sleep(60)
            except asyncio.CancelledError:
                await asyncio.sleep(0.05)
                (cover_path / "late.jpg").write_bytes(b"x")
                raise
            return {}

        pipe._cover_task = asyncio.ensure_future(cover_work())
        await pipe.cleanup_async()
        assert not cover_path.exists()
        assert pipe._cover_task is None and pipe._cover_dir is None

    asyncio.run(main())


def test_cover_sync_cleanup_defers_delete_until_task_done(tmp_path):
    async def main():
        pipe = _pipeline()
        pipe._cover_dir = tempfile.TemporaryDirectory(dir=tmp_path)
        cover_path = Path(pipe._cover_dir.name)

        async def cover_work() -> dict[int, str]:
            try:
                await asyncio.sleep(60)
            except asyncio.CancelledError:
                await asyncio.sleep(0.05)
                raise
            return {}

        pipe._cover_task = asyncio.ensure_future(cover_work())
        pipe.cleanup()  # 同步版只取消，删除转后台
        assert cover_path.exists()
        await asyncio.sleep(0.2)
        assert not cover_path.exists()

    asyncio.run(main())


def test_pipeline_result_cleanup_respects_debug_skip(tmp_path, monkeypatch):
    out = tmp_path / "out"
    out.mkdir()
    (out / "a.jpg").write_bytes(b"x")
    cover_dir = tempfile.TemporaryDirectory(dir=tmp_path)
    result = PipelineResult(
        parse_result=cast(Any, SimpleNamespace()),
        output_dir=out,
        cover_dir=cover_dir,
    )
    monkeypatch.setattr(pipeline_mod.bs, "debug_skip_cleanup", True)
    result.cleanup()
    assert out.exists()
    assert Path(cover_dir.name).exists()
    monkeypatch.setattr(pipeline_mod.bs, "debug_skip_cleanup", False)
    result.cleanup()
    assert not out.exists()
    assert not Path(cover_dir.name).exists()


def test_rmtree_async_respects_debug_skip(tmp_path, monkeypatch):
    target = tmp_path / "staging"
    target.mkdir()
    (target / "a.bin").write_bytes(b"x")

    async def main():
        monkeypatch.setattr(pipeline_mod.bs, "debug_skip_cleanup", True)
        await pipeline_mod._rmtree_async(target)
        assert target.exists()
        monkeypatch.setattr(pipeline_mod.bs, "debug_skip_cleanup", False)
        await pipeline_mod._rmtree_async(target)
        assert not target.exists()

    asyncio.run(main())


# --- #19 core watchdog --------------------------------------------------------


@pytest.fixture()
def core_watchdog_state(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    exit_codes: list[int] = []
    monkeypatch.setattr(
        core_watchdog,
        "ws",
        SimpleNamespace(exit_flag=False, reconnect_grace_seconds=0.05),
    )
    monkeypatch.setattr(core_watchdog.os, "_exit", exit_codes.append)
    monkeypatch.setattr(core_watchdog, "STOP_TIMEOUT", 0.03)
    core_watchdog._grace_task = None
    core_watchdog._disconnected_at = None
    core_watchdog._stopping = False
    yield exit_codes
    core_watchdog._grace_task = None
    core_watchdog._disconnected_at = None
    core_watchdog._stopping = False


def test_core_watchdog_stopping_callbacks_do_not_intervene(core_watchdog_state):
    async def main():
        session = SimpleNamespace(is_media=False)
        core_watchdog._stopping = True
        core_watchdog._disconnected_at = time.monotonic()
        grace = asyncio.ensure_future(asyncio.sleep(60))
        core_watchdog._grace_task = cast(Any, grace)
        # 退出阶段 on_connect 不取消 grace、on_disconnect 不排新 grace
        await core_watchdog.on_connect(cast(Any, None), cast(Any, session))
        assert not grace.cancelled()
        assert core_watchdog._disconnected_at is not None
        await core_watchdog.on_disconnect(cast(Any, SimpleNamespace()), cast(Any, session))
        assert core_watchdog._grace_task is grace
        grace.cancel()
        await asyncio.gather(grace, return_exceptions=True)

    asyncio.run(main())


def test_core_watchdog_reconnected_before_stop_abandons_exit(core_watchdog_state):
    stop_calls: list[bool] = []

    class Client:
        async def stop(self) -> None:
            stop_calls.append(True)

    async def main():
        session = SimpleNamespace(is_media=False)
        await core_watchdog.on_disconnect(cast(Any, Client()), cast(Any, session))
        # sleep 期间已重连但 grace 未被取消的竞态：stop 前复查放弃
        core_watchdog._disconnected_at = None
        await asyncio.sleep(0.15)
        assert stop_calls == []
        assert core_watchdog_state == []
        assert core_watchdog._grace_task is None

    asyncio.run(main())


def test_core_watchdog_logger_complete_timeout_still_exits(
    core_watchdog_state, monkeypatch
):
    async def hang_complete() -> None:
        await asyncio.sleep(60)

    fake_logger = SimpleNamespace(
        success=lambda *a: None,
        info=lambda *a: None,
        warning=lambda *a: None,
        error=lambda *a: None,
        exception=lambda *a: None,
        complete=hang_complete,
    )
    monkeypatch.setattr(core_watchdog, "logger", fake_logger)
    monkeypatch.setattr(core_watchdog, "LOG_COMPLETE_TIMEOUT", 0.05)

    class Client:
        async def stop(self) -> None:
            pass

    async def main():
        core_watchdog._disconnected_at = time.monotonic()
        await core_watchdog._exit_if_not_reconnected(cast(Any, Client()))
        assert core_watchdog_state == [1]

    asyncio.run(main())


def test_core_watchdog_grace_reference_race():
    async def main():
        old = asyncio.ensure_future(asyncio.sleep(0))
        new = asyncio.ensure_future(asyncio.sleep(60))
        core_watchdog._grace_task = cast(Any, new)
        core_watchdog._clear_grace_task(cast(Any, old))
        assert core_watchdog._grace_task is new
        new.cancel()
        await asyncio.gather(old, new, return_exceptions=True)
        core_watchdog._grace_task = None

    asyncio.run(main())
