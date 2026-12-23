# 全面审查残余三项 + 队列短指令回归（2026-12-24）：
# 1. 队列指令改短：会话级 /p /r /s，全局 /gp /gr /gs /qs，长名不留别名。
# 2. 缓存重发封面：首发同时走 thumb + video_cover，缓存提取 Photo 封面。
# 3. 分割关键帧对齐：段界落在关键帧，零缺口零重叠、copy 不重编码。
# 4. 小红书 2 图轮播：imageList >=2 即走原图（原 >=3 挡掉 2 图）。

import asyncio
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest
from parsehub.types import VideoFile, VideoParseResult, VideoRef
from pyrogram.file_id import FileId, FileType, ThumbnailSource

from parsers.fork_xhs import ForkXhsParser, ForkXhsVideoParseResult
from plugins.helpers import ADMIN_COMMANDS, COMMANDS
from plugins.parse.cache import build_cached_media_group, cache_media_from_message
from plugins.parse.sender_media import build_input_media
from services import CacheMediaType
from services.media import ProcessedMedia
from utils.media_video import VideoProcessor

ROOT = Path(__file__).resolve().parent.parent


# --- 1. 队列短指令 ---------------------------------------------------------


def test_queue_short_commands_no_long_aliases() -> None:
    text = (ROOT / "plugins/parse/handlers.py").read_text(encoding="utf-8")
    assert 'filters.command("s")' in text
    assert 'filters.command(["p", "r"])' in text
    assert 'filters.command(["gp", "gr", "gs", "qs"])' in text
    for old in ("pause", "resume", "stop", "gpause", "gresume", "gstop", "queuestatus"):
        assert f'"{old}"' not in text, f"长指令名 {old} 不应保留"


def test_queue_short_commands_no_conflict() -> None:
    existing = set(COMMANDS) | set(ADMIN_COMMANDS) | {"help"}
    assert not ({"p", "r", "s", "gp", "gr", "gs", "qs"} & existing)


# --- 2. 缓存重发封面 -------------------------------------------------------


def _photo_file_id() -> str:
    return FileId(
        file_type=FileType.PHOTO,
        dc_id=1,
        media_id=123,
        access_hash=456,
        volume_id=789,
        thumbnail_source=ThumbnailSource.LEGACY,
        secret=12345,
        local_id=1,
    ).encode()


def test_first_send_sets_thumb_and_video_cover(tmp_path: Path) -> None:
    video = tmp_path / "v.mp4"
    video.write_bytes(b"x")
    cover = tmp_path / "cover.jpg"
    cover.write_bytes(b"x")
    processed = ProcessedMedia(VideoFile(path=str(video), width=720, height=1280, duration=3), [video])
    photos_videos, _ = asyncio.run(
        build_input_media(
            [VideoRef(url="https://x/v.mp4")],
            [processed],
            video_cover=True,
            cover_map={0: str(cover)},
        )
    )
    item = photos_videos[0]
    assert item.thumb == str(cover)
    # video_cover 落 Photo 型，缓存重发才能保留封面
    assert item.video_cover == str(cover)


def test_cache_roundtrip_keeps_cover() -> None:
    photo_fid = _photo_file_id()
    sent = SimpleNamespace(
        photo=None,
        video=SimpleNamespace(
            file_id="v-id",
            width=720,
            height=1280,
            duration=3,
            video_cover=SimpleNamespace(file_id=photo_fid),
        ),
        animation=None,
        audio=None,
        document=None,
    )
    cm = cache_media_from_message(sent)  # type: ignore[arg-type]
    assert cm is not None and cm.type == CacheMediaType.VIDEO
    assert cm.cover_file_id == photo_fid
    group = build_cached_media_group([cm], video_cover=True)
    assert group[0].video_cover == photo_fid


# --- 3. 分割关键帧对齐 -----------------------------------------------------


def test_split_keyframe_aligned_no_gap_no_overlap(tmp_path: Path) -> None:
    video = tmp_path / "v.mp4"
    subprocess.run(
        [
            "ffmpeg", "-v", "error",
            "-f", "lavfi", "-i", "testsrc=duration=6:size=320x240:rate=30",
            "-f", "lavfi", "-i", "sine=frequency=440:duration=6",
            "-c:v", "libx264", "-pix_fmt", "yuv420p", "-g", "30",
            "-c:a", "aac", "-shortest", "-movflags", "+faststart", str(video),
        ],
        check=True,
    )
    limit = video.stat().st_size // 2
    proc = VideoProcessor(tmp_path / "out", logger=lambda *a: None)
    (tmp_path / "out").mkdir()
    paths, _ = asyncio.run(proc.split_video(video, tmp_path / "out", size_limit=limit))
    assert len(paths) >= 2
    assert all(p.stat().st_size <= limit for p in paths)
    durations = [asyncio.run(VideoProcessor.get_duration(p)) if hasattr(VideoProcessor, "get_duration") else None for p in paths]
    if durations[0] is None:
        from utils.media_probe import get_duration

        durations = [asyncio.run(get_duration(p)) for p in paths]
    # 零缺口零重叠：各段时长和约等于源时长（旧 keep_sec 重叠会多出约 1s/段界）
    assert sum(durations) == pytest.approx(6.0, abs=0.6)


# --- 4. 小红书 2 图轮播 ----------------------------------------------------


def _xhs_parser_with_urls(monkeypatch: pytest.MonkeyPatch, urls: list[str]) -> ForkXhsParser:
    parser = ForkXhsParser.__new__(ForkXhsParser)

    async def fake_super_parse(raw_url: str) -> VideoParseResult:
        result = VideoParseResult(title="t", video=VideoRef(url="https://x/v.mp4"), content="c")
        result.raw_url = raw_url
        return result

    async def fake_urls(raw_url: str) -> list[str]:
        return urls

    monkeypatch.setattr(
        "parsehub.parsers.parser.xhs.XHSParser._do_parse",
        lambda self, raw_url: fake_super_parse(raw_url),
    )
    parser._slideshow_image_urls = fake_urls  # type: ignore[method-assign]
    return parser


def test_xhs_two_image_slideshow_kept(monkeypatch: pytest.MonkeyPatch) -> None:
    parser = _xhs_parser_with_urls(monkeypatch, ["https://img/1.jpg", "https://img/2.jpg"])
    result = asyncio.run(parser._do_parse("https://www.xiaohongshu.com/explore/abc"))
    assert isinstance(result, ForkXhsVideoParseResult)
    assert len(result.slideshow_image_urls) == 2


def test_xhs_single_cover_stays_video(monkeypatch: pytest.MonkeyPatch) -> None:
    parser = _xhs_parser_with_urls(monkeypatch, ["https://img/cover.jpg"])
    result = asyncio.run(parser._do_parse("https://www.xiaohongshu.com/explore/abc"))
    assert not isinstance(result, ForkXhsVideoParseResult)
