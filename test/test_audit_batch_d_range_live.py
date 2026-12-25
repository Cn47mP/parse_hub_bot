"""审计批次 D【Range/实况簇】：#2 Range 拼接、#5 m4s 残留、#16 实况段规范化。

#2: 流式读分片超长立即断开、Content-Range 校验、长度不符纳入重试、
    200 整文件明确处理、pwrite 写满、downloaded==total 才成功、
    probe total 上限 8GB、固定 worker 池。
#5: DASH 合并成功/失败都删双轨，/zip 不再含 _video.m4s。
#16: 实况段非 h264/非 aac/非 mp4/无音轨规范化为 h264+aac mp4，
     产物校验、取消清临时文件、探测失败 fail-open。
"""

import asyncio
import inspect
import json
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import Any

import httpx
import pytest
from parsehub.errors import DownloadError
from parsehub.types import DownloadResult, VideoRef
from parsehub.types.media_file import VideoFile

import parsers.fork_bilibili as bili
import utils.tg_live_photo as tg
from parsers.fork_bilibili import (
    DashVideoRef,
    ForkBiliVideoParseResult,
    _download_range_file,
    _fetch_range,
)

# ---------------------------------------------------------------------------
# Range fakes
# ---------------------------------------------------------------------------


class _Resp:
    def __init__(self, status: int, headers: dict | None = None, chunks: list[bytes] | None = None):
        self.status_code = status
        self.headers = headers or {}
        self._chunks = chunks or []
        self.consumed = 0

    async def aiter_bytes(self):
        for chunk in self._chunks:
            self.consumed += 1
            yield chunk


class _Ctx:
    def __init__(self, item: Any):
        self._item = item

    async def __aenter__(self):
        if isinstance(self._item, BaseException):
            raise self._item
        return self._item

    async def __aexit__(self, *args: Any) -> bool:
        return False


class _QueueClient:
    """按队列逐次返回响应/抛异常的 httpx 替身（_fetch_range 直测用）。"""

    def __init__(self, items: list[Any]):
        self._items = list(items)
        self.calls: list[dict] = []

    def stream(self, method: str, url: str, headers: dict | None = None, **kwargs: Any) -> _Ctx:
        self.calls.append({"range": (headers or {}).get("Range"), **kwargs})
        assert self._items, "fake 响应队列已空"
        return _Ctx(self._items.pop(0))


def _range_resp(start: int, end: int, body: bytes, total: int | str | None = None,
                *, cr_start: int | None = None, cr_end: int | None = None) -> _Resp:
    total_s = "*" if total is None else str(total)
    headers = {
        "Content-Range": f"bytes {start if cr_start is None else cr_start}-"
                         f"{end if cr_end is None else cr_end}/{total_s}"
    }
    return _Resp(206, headers, [body])


@pytest.fixture
def no_backoff(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    delays: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        delays.append(seconds)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    return delays


# --- #2 _fetch_range: 流式 / Content-Range / 长度 / 200 / 重试分类 ----------


def test_fetch_range_streams_and_assembles(no_backoff: list[float]) -> None:
    body = bytes(range(100))
    resp = _Resp(206, {"Content-Range": "bytes 0-99/100"},
                 [body[i : i + 7] for i in range(0, 100, 7)])
    client = _QueueClient([resp])
    out = asyncio.run(_fetch_range(client, "https://x/v", 0, 99, total=100))  # type: ignore[arg-type]
    assert out == body


def test_fetch_range_oversize_disconnects_early(no_backoff: list[float]) -> None:
    # expected=10，第二块就超长：立即断开，不把后面块读完（不 aread 全量）
    resp = _Resp(206, {"Content-Range": "bytes 0-9/*"},
                 [b"x" * 10, b"y" * 10, b"z" * 10, b"w" * 10])
    client = _QueueClient([resp])
    with pytest.raises(DownloadError, match="分片大小不匹配"):
        asyncio.run(_fetch_range(client, "https://x/v", 0, 9, max_retries=0))  # type: ignore[arg-type]
    assert resp.consumed == 2


def test_fetch_range_oversize_retries_then_succeeds(no_backoff: list[float]) -> None:
    bad = _range_resp(0, 9, b"x" * 50, total=10)
    good = _range_resp(0, 9, b"0123456789", total=10)
    client = _QueueClient([bad, good])
    out = asyncio.run(_fetch_range(client, "https://x/v", 0, 9, total=10))  # type: ignore[arg-type]
    assert out == b"0123456789"
    assert len(client.calls) == 2
    assert 1 <= no_backoff[0] <= 2


def test_fetch_range_short_chunk_retries_then_succeeds(no_backoff: list[float]) -> None:
    bad = _range_resp(10, 19, b"short", total=20)
    good = _range_resp(10, 19, b"0123456789", total=20)
    client = _QueueClient([bad, good])
    out = asyncio.run(_fetch_range(client, "https://x/v", 10, 19, total=20))  # type: ignore[arg-type]
    assert out == b"0123456789"
    assert len(client.calls) == 2


def test_fetch_range_content_range_mismatch_retries(no_backoff: list[float]) -> None:
    # 区间错位（回了别的段）判失败重试，不能拼错位字节
    bad = _range_resp(0, 9, b"0123456789", total=20, cr_start=10, cr_end=19)
    good = _range_resp(0, 9, b"abcdefghij", total=20)
    client = _QueueClient([bad, good])
    out = asyncio.run(_fetch_range(client, "https://x/v", 0, 9, total=20))  # type: ignore[arg-type]
    assert out == b"abcdefghij"
    assert len(client.calls) == 2


def test_fetch_range_content_range_total_mismatch_retries(no_backoff: list[float]) -> None:
    # Content-Range 数字 total 与 probe total 不一致判失败重试
    bad = _range_resp(0, 9, b"0123456789", total=999)
    good = _range_resp(0, 9, b"abcdefghij", total=20)
    client = _QueueClient([bad, good])
    out = asyncio.run(_fetch_range(client, "https://x/v", 0, 9, total=20))  # type: ignore[arg-type]
    assert out == b"abcdefghij"
    assert len(client.calls) == 2


def test_fetch_range_content_range_star_total_accepted(no_backoff: list[float]) -> None:
    resp = _range_resp(0, 9, b"0123456789", total=None)  # total=*
    client = _QueueClient([resp])
    out = asyncio.run(_fetch_range(client, "https://x/v", 0, 9, total=20))  # type: ignore[arg-type]
    assert out == b"0123456789"


def test_fetch_range_missing_content_range_retries(no_backoff: list[float]) -> None:
    bad = _Resp(206, {}, [b"0123456789"])
    good = _range_resp(0, 9, b"abcdefghij", total=10)
    client = _QueueClient([bad, good])
    out = asyncio.run(_fetch_range(client, "https://x/v", 0, 9, total=10))  # type: ignore[arg-type]
    assert out == b"abcdefghij"
    assert len(client.calls) == 2


def test_fetch_range_200_whole_file_not_spliced_for_later_chunk(no_backoff: list[float]) -> None:
    # start>0 时 200 整文件绝不拼：判可重试失败，下一节点 206 才收
    whole = _Resp(200, {"Content-Length": "20"}, [b"0123456789ABCDEFGHIJ"])
    good = _range_resp(10, 19, b"ABCDEFGHIJ", total=20)
    client = _QueueClient([whole, good])
    out = asyncio.run(_fetch_range(client, "https://x/v", 10, 19, total=20))  # type: ignore[arg-type]
    assert out == b"ABCDEFGHIJ"
    assert whole.consumed == 1  # 200 降级单流切片（C18）
    assert len(client.calls) == 1  # 200 直接切片不重试


def test_fetch_range_200_first_chunk_of_bigger_file_rejected(no_backoff: list[float]) -> None:
    whole = _Resp(200, {"Content-Length": "20"}, [b"0123456789ABCDEFGHIJ"])
    good = _range_resp(0, 9, b"0123456789", total=20)
    client = _QueueClient([whole, good])
    out = asyncio.run(_fetch_range(client, "https://x/v", 0, 9, total=20))  # type: ignore[arg-type]
    assert out == b"0123456789"
    assert whole.consumed == 1


def test_fetch_range_200_accepted_when_whole_file_is_the_chunk(no_backoff: list[float]) -> None:
    # start=0 且整文件恰好就是这一片（total==expected）：可接受
    whole = _Resp(200, {"Content-Length": "10"}, [b"01234", b"56789"])
    client = _QueueClient([whole])
    out = asyncio.run(_fetch_range(client, "https://x/v", 0, 9, total=10))  # type: ignore[arg-type]
    assert out == b"0123456789"
    assert len(client.calls) == 1


def test_fetch_range_4xx_not_retried(no_backoff: list[float]) -> None:
    client = _QueueClient([_Resp(404, {}, [b"nope"])])
    with pytest.raises(DownloadError, match="HTTP 404"):
        asyncio.run(_fetch_range(client, "https://x/v", 0, 9, total=10))  # type: ignore[arg-type]
    assert len(client.calls) == 1
    assert no_backoff == []


def test_fetch_range_429_and_5xx_and_network_retried(no_backoff: list[float]) -> None:
    client = _QueueClient([
        _Resp(429, {}, []),
        _Resp(503, {}, []),
        httpx.ConnectError("boom", request=httpx.Request("GET", "https://x/v")),
        _range_resp(0, 9, b"0123456789", total=10),
    ])
    out = asyncio.run(_fetch_range(client, "https://x/v", 0, 9, total=10))  # type: ignore[arg-type]
    assert out == b"0123456789"
    assert len(client.calls) == 4
    assert all(b <= s <= b + 1 for s, b in zip(no_backoff, [1, 2, 4], strict=True))  # 退避+jitter


# --- #2 _download_range_file: 上限 / worker 池 / pwrite / 累计校验 ---------


class _BlobClient:
    """按 Range 切 blob 的 httpx 替身；handler 可改写每片响应。"""

    def __init__(self, blob: bytes, handler: Any = None):
        self.blob = blob
        self.handler = handler
        self.calls: list[dict] = []

    def stream(self, method: str, url: str, headers: dict | None = None, **kwargs: Any) -> _Ctx:
        range_h = (headers or {}).get("Range", "")
        self.calls.append({"range": range_h, **kwargs})
        m = re.fullmatch(r"bytes=(\d+)-(\d+)", range_h)
        assert m, range_h
        start, end = int(m.group(1)), int(m.group(2))
        if self.handler is not None:
            resp = self.handler(start, end, self.blob)
            if resp is not None:
                return _Ctx(resp)
        body = self.blob[start : end + 1]
        return _Ctx(_Resp(206, {"Content-Range": f"bytes {start}-{end}/{len(self.blob)}"}, [body]))

    async def __aenter__(self) -> "_BlobClient":
        return self

    async def __aexit__(self, *args: Any) -> bool:
        return False


def _patch_client(monkeypatch: pytest.MonkeyPatch, fake: Any) -> None:
    monkeypatch.setattr(httpx, "AsyncClient", lambda *a, **k: fake)


def test_download_range_max_total_rejected_before_creating_dest(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake = _BlobClient(b"x" * 1000)
    _patch_client(monkeypatch, fake)
    dest = tmp_path / "sub" / "v.m4s"
    from services.parser import is_permanent_failure
    from utils.download_guard import DownloadTooLargeError

    with pytest.raises(DownloadTooLargeError, match="总量超限") as exc_info:
        asyncio.run(_download_range_file("https://x/v.m4s", dest, chunk_size=100, max_total=999))
    # C7: 确定性超限标永久，队列不自动重试
    assert is_permanent_failure(exc_info.value)
    assert not dest.exists()
    assert not dest.parent.exists()  # 建 dest/目录/预分配/任务前就拒绝
    assert len(fake.calls) == 1  # 只 probe 了一次
    # 默认上限 8GB（与 pipeline 单任务上限衔接）
    assert inspect.signature(_download_range_file).parameters["max_total"].default == 8 * 1024**3


def test_download_range_worker_pool_bounds_concurrency_and_progress(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    blob = bytes(i % 251 for i in range(10_000))
    _patch_client(monkeypatch, _BlobClient(blob))
    peak = 0
    cur = 0
    real_fetch = bili._fetch_range

    async def counting_fetch(*args: Any, **kwargs: Any) -> bytes:
        nonlocal peak, cur
        cur += 1
        peak = max(peak, cur)
        await asyncio.sleep(0.001)
        try:
            return await real_fetch(*args, **kwargs)
        finally:
            cur -= 1

    monkeypatch.setattr(bili, "_fetch_range", counting_fetch)
    progress: list[tuple[int, int]] = []

    async def on_progress(current: int, total: int) -> None:
        progress.append((current, total))

    dest = tmp_path / "v.m4s"
    out = asyncio.run(
        _download_range_file(
            "https://x/v.m4s", dest, chunk_size=100, concurrency=3, progress=on_progress
        )
    )
    assert out.read_bytes() == blob  # 100 片拼对
    assert 1 < peak <= 3  # 固定 3 个 worker，不为每片建 task
    assert progress[-1] == (len(blob), len(blob))
    assert all(t == len(blob) for _, t in progress)
    assert [c for c, _ in progress] == sorted(c for c, _ in progress)  # 单调累计


def test_download_range_failure_cancels_other_workers(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_client(monkeypatch, _BlobClient(b"x" * 1000))
    cancelled: list[int] = []
    started: list[int] = []

    async def fake_fetch(client: Any, url: str, start: int, end: int, **kwargs: Any) -> bytes:
        started.append(start)
        if start == 0:
            await asyncio.sleep(0.05)  # 等其余 worker 都挂起
            raise DownloadError("分片下载失败: HTTP 404")
        try:
            await asyncio.Event().wait()  # 永远等，直到被取消
        except asyncio.CancelledError:
            cancelled.append(start)
            raise
        return b""  # pragma: no cover

    monkeypatch.setattr(bili, "_fetch_range", fake_fetch)

    async def run() -> None:
        with pytest.raises(DownloadError, match="404"):
            await asyncio.wait_for(
                _download_range_file("https://x/v.m4s", tmp_path / "v.m4s",
                                     chunk_size=100, concurrency=3),
                timeout=5,
            )

    asyncio.run(run())
    assert len(started) == 3  # 只起了 3 个 worker 在拉片
    assert sorted(cancelled) == [100, 200]  # 其余 worker 被取消收尾


def test_download_range_partial_pwrite_completed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    blob = bytes(range(256)) * 4
    _patch_client(monkeypatch, _BlobClient(blob))
    real_pwrite = os.pwrite

    def half_pwrite(fd: int, data: Any, offset: int) -> int:
        n = max(1, len(data) // 2)
        return real_pwrite(fd, bytes(data[:n]), offset)

    monkeypatch.setattr(os, "pwrite", half_pwrite)
    dest = tmp_path / "v.m4s"
    out = asyncio.run(_download_range_file("https://x/v.m4s", dest, chunk_size=300))
    assert out.read_bytes() == blob  # 部分写被补写满，无零洞


def test_download_range_pwrite_zero_is_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_client(monkeypatch, _BlobClient(b"x" * 100))
    monkeypatch.setattr(os, "pwrite", lambda fd, data, offset: 0)
    with pytest.raises(DownloadError, match="分片写入失败"):
        asyncio.run(_download_range_file("https://x/v.m4s", tmp_path / "v.m4s", chunk_size=100))


def test_download_range_downloaded_total_asserted_not_just_st_size(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # 预分配后 st_size==total 恒成立；分片实际少给了字节必须靠累计校验抓
    _patch_client(monkeypatch, _BlobClient(b"x" * 1000))

    async def short_fetch(client: Any, url: str, start: int, end: int, **kwargs: Any) -> bytes:
        return b"x" * (end - start)  # 每片少 1 字节，绕过 _fetch_range 校验

    monkeypatch.setattr(bili, "_fetch_range", short_fetch)
    with pytest.raises(DownloadError, match="下载不完整"):
        asyncio.run(_download_range_file("https://x/v.m4s", tmp_path / "v.m4s", chunk_size=100))


def test_download_range_content_range_total_mismatch_fails(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, no_backoff: list[float]
) -> None:
    def handler(start: int, end: int, blob: bytes) -> _Resp | None:
        if start == 0 and end == 0:
            return None  # probe 正常
        return _Resp(206, {"Content-Range": f"bytes {start}-{end}/999"},
                     [blob[start : end + 1]])

    _patch_client(monkeypatch, _BlobClient(b"x" * 1000, handler))
    with pytest.raises(DownloadError, match="总量不一致"):
        asyncio.run(_download_range_file("https://x/v.m4s", tmp_path / "v.m4s", chunk_size=500))


def test_download_range_douyin_caller_signature_compatible(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # 抖音 fork_douyin 以 proxy/progress/chunk_size/concurrency/headers/
    # extensions 关键字调用同一函数，签名必须兼容且 extensions 透传
    blob = b"douyin-bytes" * 100
    fake = _BlobClient(blob)
    _patch_client(monkeypatch, fake)
    seen: list[tuple[int, int]] = []

    async def on_progress(current: int, total: int) -> None:
        seen.append((current, total))

    dest = tmp_path / "v.mp4"
    out = asyncio.run(
        _download_range_file(
            "https://x/v.mp4",
            dest,
            proxy=None,
            progress=on_progress,
            chunk_size=256,
            concurrency=4,
            headers={"Host": "cdn.example", "User-Agent": "ua"},
            extensions={"sni_hostname": "cdn.example"},
        )
    )
    assert out.read_bytes() == blob
    assert seen[-1] == (len(blob), len(blob))
    assert all(c.get("extensions") == {"sni_hostname": "cdn.example"} for c in fake.calls)


# --- #5 m4s 残留：合并成功/失败删双轨 --------------------------------------


def _dash_ref() -> DashVideoRef:
    return DashVideoRef(
        url="https://example.com/v1080.m4s",
        thumb_url=None,
        width=1920,
        height=1080,
        duration=142,
        dash_audio_url="https://example.com/a192.m4a",
    )


def _patch_tracks(monkeypatch: pytest.MonkeyPatch, *, merge_fails: bool = False) -> None:
    async def fake_range_download(url: str, dest: Path, **kwargs: Any) -> Path:
        Path(dest).write_bytes(b"fake-track")
        return Path(dest)

    async def fake_merge(video_path: Path, audio_path: Path, output_dir: Path, *, logger: Any) -> Path:
        if merge_fails:
            raise RuntimeError("ffmpeg 炸了")
        merged = output_dir / (video_path.stem + "_merged.mp4")
        merged.write_bytes(b"merged")
        return merged

    monkeypatch.setattr(bili, "_download_range_file", fake_range_download)
    monkeypatch.setattr(bili, "merge_av_tracks", fake_merge)


def test_dash_merge_success_deletes_both_tracks(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_tracks(monkeypatch)
    result = ForkBiliVideoParseResult(title="t", content="c", video=_dash_ref())
    out = asyncio.run(result._do_download(output_dir=tmp_path))
    assert out.media.path.name.endswith(".mp4")
    assert out.media.path.exists()
    names = [p.name for p in tmp_path.iterdir()]
    assert not any(n.endswith((".m4s", ".m4a")) for n in names), names  # /zip 不再含双轨


def test_dash_merge_failure_deletes_both_tracks(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_tracks(monkeypatch, merge_fails=True)
    result = ForkBiliVideoParseResult(title="t", content="c", video=_dash_ref())
    with pytest.raises(DownloadError, match="DASH 音视频合并失败"):
        asyncio.run(result._do_download(output_dir=tmp_path))
    assert list(tmp_path.iterdir()) == []  # 两轨清理，重试会重下


def _mixed_result(tmp_path: Path) -> tuple[ForkBiliVideoParseResult, Path, Path]:
    """非全 DASH 路径：一个 DashVideoRef + 一个普通 VideoRef。"""
    dash_video = tmp_path / "dash_video.m4s"
    plain = tmp_path / "plain.mp4"
    dash_video.write_bytes(b"video-track")
    plain.write_bytes(b"plain")
    result = ForkBiliVideoParseResult(title="t", content="c", video=_dash_ref())
    result.media = [  # type: ignore[assignment]
        _dash_ref(),
        VideoRef(url="https://example.com/plain.mp4", thumb_url=None, width=1, height=1, duration=1),
    ]
    return result, dash_video, plain


def _patch_mixed(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, dash_video: Path,
                 plain: Path, *, merge_fails: bool = False) -> None:
    from parsehub.parsers.parser.bilibili import BiliVideoParseResult

    async def fake_super(self: Any, *, output_dir: Path, **kwargs: Any) -> DownloadResult:
        files = [
            VideoFile(path=dash_video, width=1920, height=1080, duration=142),
            VideoFile(path=plain, width=1, height=1, duration=1),
        ]
        return DownloadResult(files, output_dir, [])

    async def fake_audio_download(url: str, dest: Path, **kwargs: Any) -> Path:
        Path(dest).write_bytes(b"audio-track")
        return Path(dest)

    async def fake_merge(video_path: Path, audio_path: Path, output_dir: Path, *, logger: Any) -> Path:
        if merge_fails:
            raise RuntimeError("ffmpeg 炸了")
        merged = output_dir / (video_path.stem + "_merged.mp4")
        merged.write_bytes(b"merged")
        return merged

    monkeypatch.setattr(BiliVideoParseResult, "_do_download", fake_super)
    monkeypatch.setattr(bili, "_download_file", fake_audio_download)
    monkeypatch.setattr(bili, "merge_av_tracks", fake_merge)


def test_mixed_dash_merge_success_deletes_both_tracks(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    result, dash_video, plain = _mixed_result(tmp_path)
    _patch_mixed(monkeypatch, tmp_path, dash_video, plain)
    out = asyncio.run(result._do_download(output_dir=tmp_path))
    assert out.media[0].path.name.endswith(".mp4")
    assert out.media[0].path.exists()
    assert not dash_video.exists()  # 视频轨删
    assert not list(tmp_path.glob("*_audio.m4a"))  # 音频轨删
    assert plain.exists()  # 普通文件不动


def test_mixed_dash_merge_failure_deletes_both_tracks(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    result, dash_video, plain = _mixed_result(tmp_path)
    _patch_mixed(monkeypatch, tmp_path, dash_video, plain, merge_fails=True)
    with pytest.raises(DownloadError, match="DASH 音视频合并失败"):
        asyncio.run(result._do_download(output_dir=tmp_path))
    assert not dash_video.exists()
    assert not list(tmp_path.glob("*_audio.m4a"))
    assert plain.exists()


# --- #16 实况段规范化 -------------------------------------------------------

pytestmark_live = pytest.mark.skipif(
    shutil.which("ffmpeg") is None or shutil.which("ffprobe") is None,
    reason="需要 ffmpeg/ffprobe",
)


def _ffmpeg(*args: str) -> None:
    subprocess.run(["ffmpeg", "-y", "-v", "error", *args], check=True, timeout=60)


def _make_live(path: Path, vcodec: str, acodec: str | None, *, channels: int | None = None) -> Path:
    cmd = ["-f", "lavfi", "-i", "testsrc=duration=1:size=320x240:rate=30"]
    if acodec:
        cmd += ["-f", "lavfi", "-i", "sine=frequency=440:duration=1"]
    cmd += ["-c:v", vcodec]
    if vcodec == "libx264":
        cmd += ["-pix_fmt", "yuv420p"]
    if acodec:
        cmd += ["-c:a", acodec]
        if channels:
            cmd += ["-ac", str(channels)]
        cmd += ["-shortest"]
    cmd += [str(path)]
    _ffmpeg(*cmd)
    return path


def _streams(path: Path) -> dict[str, dict]:
    out = subprocess.run(
        ["ffprobe", "-v", "error", "-show_entries",
         "stream=codec_type,codec_name,channels", "-of", "json", str(path)],
        capture_output=True, text=True, check=True, timeout=30,
    )
    return {s["codec_type"]: s for s in json.loads(out.stdout)["streams"]}


def _assert_normalized(src: Path) -> None:
    out = asyncio.run(tg._ensure_audio_track(src))
    try:
        assert out != src
        assert out.suffix == ".mp4"
        streams = _streams(out)
        assert streams["video"]["codec_name"] == "h264"
        assert streams["audio"]["codec_name"] == "aac"
        assert streams["audio"]["channels"] == 2
    finally:
        if out != src:
            out.unlink(missing_ok=True)


@pytest.fixture(scope="module")
def live_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return tmp_path_factory.mktemp("live_d")


@pytestmark_live
def test_live_mkv_non_h264_non_aac_normalized(live_dir: Path) -> None:
    _assert_normalized(_make_live(live_dir / "a.mkv", "mpeg4", "libmp3lame"))


@pytestmark_live
def test_live_mp4_h264_ac3_audio_normalized(live_dir: Path) -> None:
    _assert_normalized(_make_live(live_dir / "b.mp4", "libx264", "ac3"))


@pytestmark_live
def test_live_mov_h264_aac_normalized(live_dir: Path) -> None:
    _assert_normalized(_make_live(live_dir / "c.mov", "libx264", "aac"))


@pytestmark_live
def test_live_no_audio_non_h264_normalized_with_silence(live_dir: Path) -> None:
    _assert_normalized(_make_live(live_dir / "d.mp4", "mpeg4", None))


@pytestmark_live
def test_live_aac_multichannel_normalized_to_stereo(live_dir: Path) -> None:
    _assert_normalized(_make_live(live_dir / "e.mp4", "libx264", "aac", channels=6))


@pytestmark_live
def test_live_h264_aac_mp4_passthrough(live_dir: Path) -> None:
    src = _make_live(live_dir / "f.mp4", "libx264", "aac")
    assert asyncio.run(tg._ensure_audio_track(src)) == src  # 直通不转


def test_live_probe_failure_fail_open(tmp_path: Path) -> None:
    corrupt = tmp_path / "corrupt.mp4"
    corrupt.write_bytes(b"not a video at all" * 10)
    assert asyncio.run(tg._ensure_audio_track(corrupt)) == corrupt
    missing = tmp_path / "missing.mp4"
    assert asyncio.run(tg._ensure_audio_track(missing)) == missing


@pytestmark_live
def test_live_normalize_empty_output_falls_back_and_cleans_tmp(
    live_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # ffmpeg rc=0 但没写出产物（mkstemp 空文件）：不算成功，原样返回且删 tmp
    src = _make_live(live_dir / "g.mkv", "mpeg4", "libmp3lame")
    before = set(Path(tempfile.gettempdir()).glob("livephoto_norm_*"))

    async def fake_run(cmd: list[str], **kwargs: Any) -> tuple[int, bytes, bytes]:
        return 0, b"", b""

    monkeypatch.setattr(tg, "run_subprocess", fake_run)
    assert asyncio.run(tg._ensure_audio_track(src)) == src
    assert set(Path(tempfile.gettempdir()).glob("livephoto_norm_*")) == before


def test_mux_silent_audio_empty_output_not_success(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dst = tmp_path / "muxed.mp4"
    dst.touch()  # 预创建空文件

    async def fake_run(cmd: list[str], **kwargs: Any) -> tuple[int, bytes, bytes]:
        return 0, b"", b""

    monkeypatch.setattr(tg, "run_subprocess", fake_run)
    assert asyncio.run(tg._mux_silent_audio(tmp_path / "src.mp4", dst)) is False


@pytestmark_live
def test_live_normalize_cancellation_cleans_tmp(
    live_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src = _make_live(live_dir / "h.mkv", "mpeg4", "libmp3lame")
    before = set(Path(tempfile.gettempdir()).glob("livephoto_norm_*"))

    async def hanging_run(cmd: list[str], **kwargs: Any) -> tuple[int, bytes, bytes]:
        await asyncio.Event().wait()
        return 0, b"", b""  # pragma: no cover

    monkeypatch.setattr(tg, "run_subprocess", hanging_run)

    async def run() -> None:
        task = asyncio.create_task(tg._ensure_audio_track(src))
        for _ in range(200):  # 等 tmp 建出来、ffmpeg 挂起
            if set(Path(tempfile.gettempdir()).glob("livephoto_norm_*")) - before:
                break
            await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(run())
    assert set(Path(tempfile.gettempdir()).glob("livephoto_norm_*")) == before


def test_upload_video_cancellation_cleans_normalized_tmp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src = tmp_path / "src.mov"
    src.write_bytes(b"x")
    tmp = tmp_path / "livephoto_norm_x.mp4"
    tmp.write_bytes(b"y")

    async def fake_ensure(path: Any) -> Path:
        return tmp

    monkeypatch.setattr(tg, "_ensure_audio_track", fake_ensure)

    class FakeClient:
        async def save_file(self, path: str) -> Any:
            await asyncio.Event().wait()  # 上传中被取消

        async def invoke(self, *args: Any, **kwargs: Any) -> Any:  # pragma: no cover
            raise AssertionError("save_file 未返回不该 invoke")

    async def run() -> None:
        task = asyncio.create_task(tg._upload_video(FakeClient(), "peer:1", src))  # type: ignore[arg-type]
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(run())
    assert not tmp.exists()  # finally 清理
    assert src.exists()
