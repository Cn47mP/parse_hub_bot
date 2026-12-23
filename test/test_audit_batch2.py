# 审计第二批（性能）：解析/下载限流、图集并行、B站并行、缓存版本、AAC copy。

import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from parsehub.types import DownloadResult, ImageFile

from parsers.fork_bilibili import _download_range_file, _try_dash_select
from services.cache import CACHE_POLICY_VERSION, CacheEntry, CacheParseResult, PersistentCache
from services.lanes import DOWNLOAD_CONCURRENCY, PARSE_CONCURRENCY, lanes
from services.media import process_media_files
from utils.media_probe import ProbeResult, audio_can_copy
from utils.media_transcode_strategy import build_hw_transcode_cmd, build_sw_transcode_cmd


def test_parse_and_download_slots_limit_concurrency() -> None:
    async def run() -> None:
        lanes.init()
        peak = {"parse": 0, "download": 0}
        cur = {"parse": 0, "download": 0}

        async def job(kind: str) -> None:
            slot = lanes.parse_slot() if kind == "parse" else lanes.download_slot()
            async with slot:
                cur[kind] += 1
                peak[kind] = max(peak[kind], cur[kind])
                await asyncio.sleep(0.01)
                cur[kind] -= 1

        await asyncio.gather(*(job("parse") for _ in range(PARSE_CONCURRENCY + 8)))
        await asyncio.gather(*(job("download") for _ in range(DOWNLOAD_CONCURRENCY + 5)))
        assert peak["parse"] == PARSE_CONCURRENCY
        assert peak["download"] == DOWNLOAD_CONCURRENCY
        status = lanes.status()
        assert status["parse_in_use"] == 0 and status["download_in_use"] == 0

    asyncio.run(run())


def test_process_media_files_parallel_preserves_order(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    files = []
    for i in range(6):
        p = tmp_path / f"{i}.jpg"
        # 真实 JPEG：≤1KB 非媒体文件会被 tiny 预检拦下（批次 D #14）
        import io

        from PIL import Image

        buf = io.BytesIO()
        Image.new("RGB", (10, 10)).save(buf, "JPEG")
        p.write_bytes(buf.getvalue())
        files.append(ImageFile(path=p, width=10, height=10))
    peak = 0
    cur = 0

    class FakeProcessor:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        async def process(self, path: Path) -> Any:
            nonlocal peak, cur
            cur += 1
            peak = max(peak, cur)
            # 后面的文件先完成，验证 gather 保序
            await asyncio.sleep(0.03 - int(path.stem) * 0.004)
            cur -= 1
            return SimpleNamespace(output_paths=[path], temp_dir=None, as_photos=False)

    monkeypatch.setattr("services.media.MediaProcessingUnit", FakeProcessor)
    result = DownloadResult(files, tmp_path, [])
    processed = asyncio.run(process_media_files(result))
    assert [Path(p.source.path).stem for p in processed] == [str(i) for i in range(6)]
    assert peak > 1  # 确实并行


def test_download_range_file_parallel_chunks(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    payload = bytes(range(256)) * 40  # 10240 字节
    peak = 0
    cur = 0

    def handler(request: httpx.Request) -> httpx.Response:
        range_header = request.headers.get("Range", "")
        start_s, _, end_s = range_header.removeprefix("bytes=").partition("-")
        start, end = int(start_s), int(end_s)
        return httpx.Response(
            206,
            content=payload[start : end + 1],
            headers={"Content-Range": f"bytes {start}-{end}/{len(payload)}"},
        )

    real_client = httpx.AsyncClient

    def fake_client(**kwargs: Any) -> httpx.AsyncClient:
        kwargs.pop("proxy", None)
        return real_client(transport=httpx.MockTransport(handler), **kwargs)

    monkeypatch.setattr("parsers.fork_bilibili.httpx.AsyncClient", fake_client)

    import parsers.fork_bilibili as bili

    real_fetch = bili._fetch_range

    async def counting_fetch(*args: Any, **kwargs: Any) -> bytes:
        nonlocal peak, cur
        cur += 1
        peak = max(peak, cur)
        await asyncio.sleep(0.01)
        try:
            return await real_fetch(*args, **kwargs)
        finally:
            cur -= 1

    monkeypatch.setattr(bili, "_fetch_range", counting_fetch)
    dest = tmp_path / "v.m4s"
    out = asyncio.run(_download_range_file("https://example.com/v.m4s", dest, chunk_size=1024))
    assert out.read_bytes() == payload
    assert peak > 1


def test_dash_probe_parallel() -> None:
    peak = 0
    cur = 0

    class FakeBili:
        async def get_video_playurl_dash(self, *args: Any) -> dict:
            return {
                "data": {
                    "dash": {
                        "video": [
                            {
                                "baseUrl": f"https://x/v{i}.m4s",
                                "codecs": "avc1.640028",
                                "mimeType": "video/mp4",
                                "id": 80,
                                "width": 1920,
                                "height": 1080,
                                "bandwidth": 1000 + i,
                            }
                            for i in range(6)
                        ],
                        "audio": [
                            {"baseUrl": "https://x/a.m4s", "codecs": "mp4a.40.2", "mimeType": "audio/mp4", "id": 30280, "bandwidth": 128}
                        ],
                    }
                }
            }

        async def probe_stream_size(self, url: str, *args: Any) -> int:
            nonlocal peak, cur
            cur += 1
            peak = max(peak, cur)
            await asyncio.sleep(0.01)
            cur -= 1
            return 1000

    pair = asyncio.run(_try_dash_select(FakeBili(), "https://x", 1, "s", "", ""))  # type: ignore[arg-type]
    assert pair is not None
    assert peak > 1


def test_cache_entry_version_invalidation() -> None:
    # 旧条目无 version 字段 -> 0，与当前版本不一致
    old = CacheEntry.model_validate({"parse_result": {"title": "t", "content": "c"}})
    assert old.version == 0
    assert old.version != CACHE_POLICY_VERSION
    # set 时盖当前版本（不连 DB，只验证盖章逻辑的字段赋值路径）
    entry = CacheEntry(parse_result=CacheParseResult(title="t"))
    entry.version = CACHE_POLICY_VERSION
    assert CacheEntry.model_validate(entry.model_dump(mode="json")).version == CACHE_POLICY_VERSION
    assert PersistentCache._make_key("https://x")  # key 逻辑不变


@pytest.mark.parametrize(
    "codec,profile,channels,expected",
    [
        ("aac", "LC", 2, True),
        ("aac", "LC", 1, True),
        ("aac", "HE-AAC", 2, False),  # SBR 部分客户端无声，必须重编码
        ("aac", "HE-AACv2", 2, False),
        ("aac", "LC", 6, False),  # 多声道回退重编码降混
        ("aac", "", 2, False),  # profile 探不到保守重编码
        ("opus", "", 2, False),
        ("", "", 0, False),
    ],
)
def test_audio_can_copy(codec: str, profile: str, channels: int, expected: bool) -> None:
    result = ProbeResult(audio_codec=codec, audio_profile=profile, audio_channels=channels)
    assert audio_can_copy(result) is expected


def test_transcode_cmd_audio_copy() -> None:
    sw = build_sw_transcode_cmd(Path("in.mp4"), Path("out.mp4"), 10, 720, True, audio_copy=True)
    assert sw[sw.index("-c:a") + 1] == "copy"
    sw_recode = build_sw_transcode_cmd(Path("in.mp4"), Path("out.mp4"), 10, 720, True)
    assert sw_recode[sw_recode.index("-c:a") + 1] == "aac"
    hw = build_hw_transcode_cmd(Path("in.mp4"), Path("out.mp4"), 10, 720, "h264_nvenc", True, audio_copy=True)
    assert hw[hw.index("-c:a") + 1] == "copy"
    no_audio = build_sw_transcode_cmd(Path("in.mp4"), Path("out.mp4"), 10, 720, False, audio_copy=True)
    assert "-c:a" not in no_audio
