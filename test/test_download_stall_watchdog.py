"""下载无进展看门狗：CDN 挂死取消、有进展不误杀。"""

import asyncio
import time
from types import SimpleNamespace
from typing import Any, cast

import pytest

from services.pipeline import (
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
        for _i in range(10):
            cb.last_progress_at = time.monotonic()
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
