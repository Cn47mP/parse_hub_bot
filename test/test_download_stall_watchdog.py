"""下载无进展看门狗：CDN 挂死取消、有进展不误杀。"""

import asyncio
import time
from types import SimpleNamespace
from typing import Any, cast

import pytest

from services.pipeline import (
    DOWNLOAD_MIN_RATE_BYTES,
    DOWNLOAD_RATE_WINDOW,
    DownloadStallError,
    PipelineProgressCallback,
    run_with_stall_watchdog,
)


def test_stalled_download_cancelled(tmp_path):
    cancelled = False

    async def hang():
        nonlocal cancelled
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled = True
            raise

    async def main():
        start = time.monotonic()
        with pytest.raises(DownloadStallError):
            await run_with_stall_watchdog(
                hang, tmp_path, stall_timeout=0.3, poll_interval=0.05
            )
        return time.monotonic() - start

    elapsed = asyncio.run(main())
    assert cancelled
    assert elapsed < 5  # 不等满总超时


def test_file_growth_counts_as_progress(tmp_path):
    async def slow_but_progressing():
        f = tmp_path / "v.mp4"
        for _i in range(10):
            with f.open("ab") as fh:
                fh.write(b"x" * 1024)
            await asyncio.sleep(0.1)
        return "done"

    result = asyncio.run(
        run_with_stall_watchdog(
            slow_but_progressing, tmp_path, stall_timeout=0.35, poll_interval=0.05
        )
    )
    assert result == "done"


def test_callback_counts_as_progress(tmp_path):
    # 预分配文件大小/mtime 都不变（如 B站 DASH pwrite 间隔），靠回调续命
    cb = PipelineProgressCallback(cast(Any, SimpleNamespace()), _t=cast(Any, lambda s: s))

    async def progressing_via_callback():
        for i in range(10):
            await cb((i + 1) * 1000, 100_000, "bytes")
            await asyncio.sleep(0.1)
        return "done"

    result = asyncio.run(
        run_with_stall_watchdog(
            progressing_via_callback,
            tmp_path,
            cb,
            stall_timeout=0.35,
            poll_interval=0.05,
        )
    )
    assert result == "done"


def test_outer_cancel_propagates(tmp_path):
    async def main():
        task = asyncio.ensure_future(
            run_with_stall_watchdog(
                lambda: asyncio.sleep(60),
                tmp_path,
                stall_timeout=60,
                poll_interval=0.05,
            )
        )
        await asyncio.sleep(0.15)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(main())


def test_zjcdn_urls_demoted():
    from parsers.fork_douyin import reorder_download_urls

    urls = [
        "https://v3-dy-o.zjcdn.com/a.mp4",
        "https://v26-web.douyinvod.com/a.mp4",
        "https://www.douyin.com/a.mp4",
        "https://v9-dy-o.zjcdn.com/a.mp4",
    ]
    assert reorder_download_urls(urls) == [urls[1], urls[2], urls[0], urls[3]]
    # 只剩慢节点时保留兜底
    assert reorder_download_urls(urls[:1]) == urls[:1]
    assert reorder_download_urls([]) == []


def test_drip_rate_cancelled(tmp_path):
    # 有进展但滴速：每 0.1s 写 1KB，窗口 0.6s 平均 ~10KB/s < 100KB/s
    cancelled = False

    async def drip():
        nonlocal cancelled
        f = tmp_path / "v.mp4"
        try:
            while True:
                with f.open("ab") as fh:
                    fh.write(b"x" * 1024)
                await asyncio.sleep(0.1)
        except asyncio.CancelledError:
            cancelled = True
            raise

    async def main():
        start = time.monotonic()
        with pytest.raises(DownloadStallError, match="滴速"):
            await run_with_stall_watchdog(
                drip, tmp_path, stall_timeout=60, poll_interval=0.05,
                rate_window=0.6, min_rate_bytes=100 * 1024,
            )
        return time.monotonic() - start

    elapsed = asyncio.run(main())
    assert cancelled
    assert elapsed < 5


def test_normal_rate_not_killed(tmp_path):
    async def fast():
        f = tmp_path / "v.mp4"
        for _i in range(10):
            with f.open("ab") as fh:
                fh.write(b"x" * 64 * 1024)
            await asyncio.sleep(0.1)
        return "done"

    result = asyncio.run(
        run_with_stall_watchdog(
            fast, tmp_path, stall_timeout=60, poll_interval=0.05,
            rate_window=0.6, min_rate_bytes=100 * 1024,
        )
    )
    assert result == "done"


def test_near_complete_exempt_from_rate_check(tmp_path):
    # 已下载 ≥90% 后滴速收尾，不掐
    cb = PipelineProgressCallback(cast(Any, SimpleNamespace()), _t=cast(Any, lambda s: s))

    async def drip_tail():
        await cb(950_000, 1_000_000, "bytes")
        for _i in range(10):
            await asyncio.sleep(0.1)
        return "done"

    result = asyncio.run(
        run_with_stall_watchdog(
            drip_tail, tmp_path, cb, stall_timeout=60, poll_interval=0.05,
            rate_window=0.6, min_rate_bytes=100 * 1024,
        )
    )
    assert result == "done"


def test_douyin_video_range_download(monkeypatch, tmp_path):
    from parsehub.types import VideoRef

    from parsers.fork_douyin import ForkDouyinVideoParseResult

    calls = []

    async def fake_range(url, dest, **kwargs):
        calls.append((url, kwargs))
        dest.write_bytes(b"v" * 2048)
        await kwargs["progress"](2048, 2048)
        return dest

    monkeypatch.setattr("parsers.fork_bilibili._download_range_file", fake_range)

    async def probe_alive(url, headers, extensions, proxy):
        return True

    monkeypatch.setattr("parsers.fork_douyin._probe_douyin_attempt", probe_alive)

    async def no_aaaa(host):
        return []

    monkeypatch.setattr("utils.doh_ipv6.resolve_aaaa", no_aaaa)

    result = ForkDouyinVideoParseResult(
        title="t",
        video=VideoRef(url="https://v26-web.douyinvod.com/a.mp4", width=720, height=1280, duration=15),
    )
    seen = []

    async def cb(current, total, unit):
        seen.append((current, total, unit))

    out = asyncio.run(result._do_download(output_dir=tmp_path, callback=cb))
    assert out.media.path.read_bytes() == b"v" * 2048
    assert out.media.width == 720
    assert calls[0][1]["concurrency"] == 4
    assert calls[0][1]["headers"]["Referer"] == "https://www.douyin.com/"
    assert seen == [(2048, 2048, "bytes")]


def test_douyin_range_failure_falls_back_upstream(monkeypatch, tmp_path):
    from parsehub.parsers.parser.douyin import DouyinVideoParseResult
    from parsehub.types import VideoRef

    from parsers.fork_douyin import ForkDouyinVideoParseResult

    async def boom(url, dest, **kwargs):
        raise RuntimeError("cdn down")

    monkeypatch.setattr("parsers.fork_bilibili._download_range_file", boom)

    async def probe_alive(url, headers, extensions, proxy):
        return True

    monkeypatch.setattr("parsers.fork_douyin._probe_douyin_attempt", probe_alive)

    async def no_aaaa(host):
        return []

    monkeypatch.setattr("utils.doh_ipv6.resolve_aaaa", no_aaaa)

    fell_back = False

    async def fake_super(self, **kwargs):
        nonlocal fell_back
        fell_back = True
        return "upstream-result"

    monkeypatch.setattr(DouyinVideoParseResult, "_do_download", fake_super)
    result = ForkDouyinVideoParseResult(
        title="t", video=VideoRef(url="https://v3-dy-o.zjcdn.com/a.mp4")
    )
    out = asyncio.run(result._do_download(output_dir=tmp_path))
    assert fell_back
    assert out == "upstream-result"


def test_rate_watchdog_defaults_lenient():
    """NAT64 正常速率低：默认只掐真挂死（20KB/s、120s 窗口）。"""
    assert DOWNLOAD_MIN_RATE_BYTES == 20 * 1024
    assert DOWNLOAD_RATE_WINDOW == 120.0
