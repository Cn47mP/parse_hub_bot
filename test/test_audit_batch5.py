# 审计第五批（真 bug 修复）回归测试。
import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from parsehub import DownloadResult
from parsehub.types import ImageRef
from pyrogram.errors import SlowmodeWait

import plugins.parse.queue as queue_mod
import plugins.parse.sender_modes as sender_modes
import services.image_download as image_download
import services.pipeline as pipeline_mod
import utils.media_probe as probe
from plugins.parse import sender_core
from plugins.parse.context import ParseRequest
from plugins.parse.queue import ParseQueue
from plugins.parse.sender_core import flood_retry
from repo.settings import ParseMode, SettingsConfig
from services.lanes import DOWNLOAD_BACKLOG_LIMIT, lanes
from services.pipeline import ParsePipeline
from utils.helpers import gather_cancel_others
from utils.media_transcode_strategy import build_hw_transcode_cmd


class _Reporter:
    def __init__(self) -> None:
        self.errors: list = []

    async def report(self, text: str) -> None:
        pass

    async def report_error(self, stage: str, error: Exception) -> None:
        self.errors.append((stage, error))

    async def dismiss(self) -> None:
        pass


# --- #1 /raw、/zip 失败如实上报 -------------------------------------------


def test_send_raw_failure_returns_false(monkeypatch, tmp_path):
    monkeypatch.setattr(sender_modes, "build_caption", lambda *a, **k: "CAP")
    f = tmp_path / "a.jpg"
    f.write_bytes(b"x")
    result = SimpleNamespace(
        parse_result=SimpleNamespace(media=[]),
        processed_list=[SimpleNamespace(output_paths=[f], source=SimpleNamespace(path=f))],
        cleanup=lambda: None,
    )

    class _Sender:
        config = SettingsConfig()

        async def upload_document(self):
            pass

        async def force_document(self, *a, **k):
            raise RuntimeError("boom")

    reporter = _Reporter()
    ok = asyncio.run(
        sender_modes.send_raw(
            cast(Any, _Sender()), cast(Any, result), cast(Any, reporter), _t=cast(Any, lambda s: s)
        )
    )
    assert ok is False
    assert reporter.errors


def test_send_zip_failure_returns_false(monkeypatch):
    monkeypatch.setattr(sender_modes, "build_caption", lambda *a, **k: "CAP")
    result = SimpleNamespace(
        parse_result=SimpleNamespace(media=[]), output_dir=None, cleanup=lambda: None
    )
    reporter = _Reporter()
    ok = asyncio.run(
        sender_modes.send_zip(
            cast(Any, SimpleNamespace(config=SettingsConfig())),
            cast(Any, result),
            cast(Any, reporter),
            _t=cast(Any, lambda s: s),
        )
    )
    assert ok is False
    assert reporter.errors


# --- #4 gather 失败取消其余 -------------------------------------------------


def test_gather_cancel_others_cancels_siblings():
    cancelled = []

    async def slow():
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled.append(True)
            raise

    async def fail():
        await asyncio.sleep(0.01)
        raise ValueError("boom")

    async def main():
        with pytest.raises(ValueError):
            await gather_cancel_others(slow(), fail())

    asyncio.run(main())
    assert cancelled == [True]


# --- #5 同名作品目录唯一 ----------------------------------------------------


def test_image_download_same_name_unique_dirs(monkeypatch, tmp_path):
    class _Resp:
        def raise_for_status(self):
            pass

        async def aiter_bytes(self, n):
            import io

            from PIL import Image

            buf = io.BytesIO()
            Image.new("RGB", (2, 2)).save(buf, "JPEG")
            yield buf.getvalue()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

    class _Client:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        def stream(self, *a, **k):
            return _Resp()

    monkeypatch.setattr(image_download.httpx, "AsyncClient", _Client)
    refs = [ImageRef(url="https://x/1.jpg", ext="jpg")]

    async def main():
        a, b = await asyncio.gather(
            image_download.download_images_parallel(refs, tmp_path, "same"),
            image_download.download_images_parallel(refs, tmp_path, "same"),
        )
        return a, b

    a, b = asyncio.run(main())
    assert a.output_dir != b.output_dir
    assert (a.output_dir / "001_same.jpg").exists()
    assert (b.output_dir / "001_same.jpg").exists()


# --- #6 去重覆盖运行期 -------------------------------------------------------


def test_queue_dedupe_covers_running(monkeypatch):
    q = ParseQueue()
    q._started = True

    async def fake_persist(requests):
        pass

    q._persist_pending = fake_persist  # type: ignore[method-assign]
    monkeypatch.setattr(
        queue_mod, "get_session", lambda: (_ for _ in ()).throw(RuntimeError("no db"))
    )
    msg = SimpleNamespace(
        chat=SimpleNamespace(id=1001), id=1, from_user=SimpleNamespace(id=777)
    )

    def req() -> ParseRequest:
        return ParseRequest(
            cli=cast(Any, None),
            msg=cast(Any, msg),
            url="https://example.com/1",
            mode=ParseMode.PREVIEW,
            config=SettingsConfig(),
            t_=cast(Any, lambda s: s),
        )

    async def main():
        assert await q.submit([req()]) == 1
        running_req = q._queue.get_nowait()
        # 模拟任务已开跑（旧行为在此摘去重键）：运行期重发同链接应被去重
        assert await q.submit([req()]) == 0
        await q._record_result(running_req, succeeded=True)
        # 成功后单条重发也跳过已完成（2026-12-21：缓存重发就是重复）
        assert await q.submit([req()]) == 0

    asyncio.run(main())


# --- #2/#3 排队不计超时、下载存量上限 --------------------------------------


def _pipeline() -> ParsePipeline:
    return ParsePipeline(
        "https://x/1", "https://x/1", cast(Any, _Reporter()), t=cast(Any, lambda s: s)
    )


def test_parse_queue_wait_not_counted_in_timeout(monkeypatch):
    lanes.init()
    monkeypatch.setattr(pipeline_mod, "PARSE_STEP_TIMEOUT", 0.05)
    pipe = _pipeline()

    class _PS:
        async def parse(self, url, **kwargs):
            return "parsed"

    async def main():
        for _ in range(12):
            await lanes.acquire_parse()
        task = asyncio.ensure_future(pipe._parse_step(cast(Any, _PS())))
        await asyncio.sleep(0.15)  # 排队超过超时值，旧行为已超时失败
        lanes.release_parse()
        result = await asyncio.wait_for(task, timeout=2)
        for _ in range(11):
            lanes.release_parse()
        return result

    assert asyncio.run(main()) == "parsed"


def test_download_backlog_limit():
    lanes.init()

    async def main():
        for _ in range(DOWNLOAD_BACKLOG_LIMIT):
            await lanes.acquire_backlog()
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(lanes.acquire_backlog(), timeout=0.05)
        lanes.release_backlog()
        await asyncio.wait_for(lanes.acquire_backlog(), timeout=1)
        for _ in range(DOWNLOAD_BACKLOG_LIMIT):
            lanes.release_backlog()

    asyncio.run(main())
    assert lanes.status()["backlog_in_use"] == 0


def test_download_size_counts_live_video_segment(monkeypatch, tmp_path):
    lanes.init()
    monkeypatch.setattr(pipeline_mod, "MAX_DOWNLOAD_TOTAL_BYTES", 10)
    img = tmp_path / "a.jpg"
    img.write_bytes(b"12345")
    vid = tmp_path / "a.mov"
    vid.write_bytes(b"123456")  # 图片 5 + 视频段 6 > 10，漏算视频段则误放行
    media = SimpleNamespace(path=img, video_path=vid)
    download_result = DownloadResult(cast(Any, [media]), tmp_path)

    async def fake_download(*a, **k):
        return download_result

    parse_result = SimpleNamespace(media=[media], name="n", download=fake_download)
    ps = SimpleNamespace(get_platform_or_none=lambda url: SimpleNamespace(id="x"))
    pipe = _pipeline()
    result = asyncio.run(pipe._download_step(cast(Any, ps), cast(Any, parse_result)))
    assert result is None
    assert lanes.status()["backlog_in_use"] == 0


# --- 第三档小项 --------------------------------------------------------------


def test_probe_empty_result_not_memoized(monkeypatch, tmp_path):
    probe.clear_probe_cache()
    f = tmp_path / "v.mp4"
    f.write_bytes(b"x")
    outputs = ["", '{"format": {"format_name": "mov,mp4"}, "streams": []}']

    async def fake_run_cmd(*cmd, timeout=30):
        return outputs.pop(0)

    monkeypatch.setattr(probe, "run_cmd", fake_run_cmd)

    async def main():
        first = await probe.probe_file(f)
        second = await probe.probe_file(f)
        return first, second

    first, second = asyncio.run(main())
    assert first.format_name == ""
    assert second.format_name == "mov,mp4"
    probe.clear_probe_cache()


def test_slowmode_wait_no_global_cooldown(monkeypatch):
    sender_core._flood_cooldown_until = 0.0

    async def no_sleep(*a, **k):
        return None

    monkeypatch.setattr(asyncio, "sleep", no_sleep)
    calls = {"n": 0}

    async def flaky():
        calls["n"] += 1
        if calls["n"] == 1:
            raise SlowmodeWait(30)
        return "ok"

    assert asyncio.run(flood_retry(flaky)) == "ok"
    assert sender_core._flood_cooldown_until == 0.0


def test_hw_transcode_even_scale():
    cmd = build_hw_transcode_cmd(Path("/tmp/in.mp4"), Path("/tmp/out.mp4"), 100, 1081, "h264_nvenc", True)
    assert cmd[cmd.index("-vf") + 1] == "scale=trunc(iw/2)*2:trunc(ih/2)*2"


def test_image_download_allow_missing_collects_indices(monkeypatch, tmp_path):
    # C2/C10: 一张坏不陪葬整批，缺失下标交上层补全
    import io

    from PIL import Image

    class _Resp:
        def __init__(self, ok: bool):
            self._ok = ok

        def raise_for_status(self):
            if not self._ok:
                err = RuntimeError("404")
                err.status_code = 404  # type: ignore[attr-defined]
                raise err

        async def aiter_bytes(self, n):
            buf = io.BytesIO()
            Image.new("RGB", (2, 2)).save(buf, "JPEG")
            yield buf.getvalue()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

    class _Client:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        def stream(self, method, url, **k):
            return _Resp("bad" not in url)

    monkeypatch.setattr(image_download.httpx, "AsyncClient", _Client)
    refs = [
        ImageRef(url="https://x/1.jpg", ext="jpg"),
        ImageRef(url="https://x/bad.jpg", ext="jpg"),
        ImageRef(url="https://x/3.jpg", ext="jpg"),
    ]
    result = asyncio.run(
        image_download.download_images_parallel(refs, tmp_path, "album", allow_missing=True)
    )
    assert result.missing_indices == [1]
    assert len(result.media) == 2
