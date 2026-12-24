# 对应计划「封面」一节：sender 的封面预下载与按视频比例裁切
# （2026-12-12 起偏差再大也裁切保留，不再丢弃封面）、
# cache 的 safe_thumb_file_id（封面走 thumb 复用，video_cover 破坏自动播放禁用）。
# 用假消息隔离 Telegram；封面下载用假 fetch_thumb + 真实 PIL 图片。

import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from PIL import Image
from pyrogram.file_id import FileId, FileType, ThumbnailSource

from plugins.parse.cache import (
    build_cached_media_group,
    cache_media_from_message,
    is_thumbnail_file_id,
    safe_thumb_file_id,
)
from plugins.parse.sender import (
    MessageSender,
    _aspect_mismatch,
    _prefetch_covers,
    send_cached_single,
)
from repo.settings import SettingsConfig
from services import CacheMedia, CacheMediaType


def _make_jpeg(path: Path, w: int, h: int) -> Path:
    Image.new("RGB", (w, h), "red").save(path, "JPEG")
    return path


def _make_file_id(file_type: FileType) -> str:
    return FileId(
        file_type=file_type,
        dc_id=1,
        media_id=123,
        access_hash=456,
        volume_id=789,
        thumbnail_source=ThumbnailSource.LEGACY,
        secret=999,
        local_id=1,
    ).encode()


@pytest.fixture
def photo_fid() -> str:
    return _make_file_id(FileType.PHOTO)


@pytest.fixture
def thumb_fid() -> str:
    return _make_file_id(FileType.THUMBNAIL)


# --- 长宽比偏差（纯函数） -------------------------------------------------


@pytest.mark.parametrize(
    "cover_w,cover_h,video_w,video_h,expected",
    [
        (1080, 1920, 1080, 1920, 0.0),  # 完全一致
        (540, 960, 1080, 1920, 0.0),  # 同比例不同尺寸
        (0, 0, 1080, 1920, 0.0),  # 信息不全 -> 0，不裁切
        (1080, 1920, 0, 0, 0.0),  # 信息不全 -> 0，不裁切
        (600, 800, 1080, 1920, pytest.approx(1 / 3, rel=1e-6)),  # 竖图 3:4，偏差 33%，裁切对齐
        (720, 1080, 1080, 1920, pytest.approx(5 / 27, rel=1e-6)),  # 竖图 2:3，偏差约 18.5%，裁切对齐
        (800, 600, 1080, 1920, pytest.approx(1.370, rel=1e-3)),  # 横图 4:3，偏差约 137%，照样裁切保留
        (320, 240, 1080, 1920, pytest.approx(1.370, rel=1e-3)),  # 抖音常被裁成的横图封面，同上
    ],
)
def test_aspect_mismatch(cover_w: int, cover_h: int, video_w: int, video_h: int, expected: float) -> None:
    assert _aspect_mismatch(cover_w, cover_h, video_w, video_h) == expected


# --- 封面预下载 -----------------------------------------------------------


def _ref(thumb_url: str | None, width: int = 1080, height: int = 1920) -> SimpleNamespace:
    return SimpleNamespace(thumb_url=thumb_url, width=width, height=height)


def _fake_fetch_factory(sizes: dict, fail_urls: set | None = None, bad_urls: set | None = None):
    async def fake_fetch_thumb(url: str, out_path: Any, *, aspect: float | None = None, client: Any = None) -> str | None:
        # 模拟真实 fetch_thumb：下载后按 aspect 一次裁切并压到 thumb 规格
        from services.media import make_thumb

        if fail_urls and url in fail_urls:
            return None
        if bad_urls and url in bad_urls:
            Path(out_path).write_text("not an image")
            return make_thumb(Path(out_path), out_path, aspect=aspect)
        w, h = sizes[url]
        _make_jpeg(Path(out_path), w, h)
        return make_thumb(Path(out_path), out_path, aspect=aspect)

    return fake_fetch_thumb


def test_prefetch_covers_keeps_matching_ratio(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """封面与视频同比例：按比例一次生成 thumb 规格（180x320）。"""
    monkeypatch.setattr(
        "services.covers.fetch_thumb",
        _fake_fetch_factory({"https://x/cover.jpg": (540, 960)}),
    )
    covers = asyncio.run(_prefetch_covers([_ref("https://x/cover.jpg")], [], tmp_path))

    assert set(covers) == {0}
    with Image.open(covers[0]) as img:
        assert img.size == (180, 320)


def test_prefetch_covers_crops_close_ratio(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """竖图 3:4（偏差 33%）：保留，按视频 9:16 裁切对齐。"""
    monkeypatch.setattr(
        "services.covers.fetch_thumb",
        _fake_fetch_factory({"https://x/cover.jpg": (600, 800)}),
    )
    covers = asyncio.run(_prefetch_covers([_ref("https://x/cover.jpg")], [], tmp_path))

    assert set(covers) == {0}
    with Image.open(covers[0]) as img:
        assert img.size == (180, 320)  # 9:16，压到 thumb 规格
        assert img.size[0] / img.size[1] == pytest.approx(9 / 16, rel=1e-2)


def test_prefetch_covers_crops_wide_cover(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """横图 4:3（偏差约 137%）：不再丢弃，中心裁切到视频 9:16 保留。

    没封面时 TG 抽的首帧常是黑场/转场，聊天里很难看（2026-12-12 改策略）。
    """
    monkeypatch.setattr(
        "services.covers.fetch_thumb",
        _fake_fetch_factory({"https://x/cover.jpg": (800, 600)}),
    )
    covers = asyncio.run(_prefetch_covers([_ref("https://x/cover.jpg")], [], tmp_path))

    assert set(covers) == {0}
    with Image.open(covers[0]) as img:
        assert img.size == (180, 320)  # 中心裁 9:16 后压到 thumb 规格
        assert img.size[0] / img.size[1] == pytest.approx(9 / 16, rel=1e-2)


def test_prefetch_covers_skips_missing_and_failed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "services.covers.fetch_thumb",
        _fake_fetch_factory(
            {"https://x/ok.jpg": (540, 960)},
            fail_urls={"https://x/fail.jpg"},
        ),
    )
    covers = asyncio.run(_prefetch_covers(
        [_ref(None), _ref("https://x/fail.jpg"), _ref("https://x/ok.jpg")],
        [],
        tmp_path,
    ))

    assert set(covers) == {2}


def test_prefetch_covers_keeps_unreadable_image(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """下载到的文件打不开（非图片）：生成 thumb 失败，跳过封面交给 TG 抽首帧。"""
    monkeypatch.setattr(
        "services.covers.fetch_thumb",
        _fake_fetch_factory({}, bad_urls={"https://x/bad.jpg"}),
    )
    covers = asyncio.run(_prefetch_covers([_ref("https://x/bad.jpg")], [], tmp_path))

    assert covers == {}


def test_prefetch_covers_missing_video_dims_keeps(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """视频宽高未知时偏差算 0，不拦封面。"""
    monkeypatch.setattr(
        "services.covers.fetch_thumb",
        _fake_fetch_factory({"https://x/cover.jpg": (800, 600)}),
    )
    covers = asyncio.run(_prefetch_covers([_ref("https://x/cover.jpg", 0, 0)], [], tmp_path))

    assert set(covers) == {0}


# --- safe_thumb_file_id / 缓存提取 ------------------------------------------


def test_is_thumbnail_file_id(photo_fid: str, thumb_fid: str) -> None:
    assert is_thumbnail_file_id(thumb_fid) is True
    assert is_thumbnail_file_id(photo_fid) is False
    assert is_thumbnail_file_id(None) is False
    assert is_thumbnail_file_id("") is False
    assert is_thumbnail_file_id("not-a-file-id") is False


def test_safe_thumb_file_id(photo_fid: str, thumb_fid: str) -> None:
    assert safe_thumb_file_id(thumb_fid) == thumb_fid
    # 历史 Photo 型封面不传：只能经 video_cover 重发，而它破坏自动播放
    assert safe_thumb_file_id(photo_fid) is None
    assert safe_thumb_file_id(None) is None


def test_cache_extract_stores_thumb_not_video_cover(thumb_fid: str, photo_fid: str) -> None:
    """缓存提取存首发 thumbs[0]，不存 video_cover Photo。"""
    msg = SimpleNamespace(
        photo=None,
        video=SimpleNamespace(
            file_id="v1", width=720, height=1280, duration=6,
            thumbs=[SimpleNamespace(file_id=thumb_fid)],
            video_cover=SimpleNamespace(file_id=photo_fid),
        ),
        animation=None, audio=None, document=None,
    )
    cm = cache_media_from_message(cast(Any, msg))
    assert cm is not None and cm.cover_file_id == thumb_fid

    msg.video.thumbs = []
    cm = cache_media_from_message(cast(Any, msg))
    assert cm is not None and cm.cover_file_id is None


def test_build_cached_media_group_cover_safety(photo_fid: str, thumb_fid: str) -> None:
    """缓存重发组装：Thumbnail 封面进 thumb=，Photo 不进，永不传 video_cover。"""
    video_thumb = CacheMedia(type=CacheMediaType.VIDEO, file_id="v1", cover_file_id=thumb_fid)
    video_photo = CacheMedia(type=CacheMediaType.VIDEO, file_id="v2", cover_file_id=photo_fid)
    photo = CacheMedia(type=CacheMediaType.PHOTO, file_id="p1")
    anim = CacheMedia(type=CacheMediaType.ANIMATION, file_id="a1")

    group = build_cached_media_group([video_thumb, video_photo, photo, anim], video_cover=True)

    assert len(group) == 3  # ANIMATION 不进 media group
    assert group[0].thumb == thumb_fid
    assert group[0].video_cover is None
    assert group[0].media == "v1"
    assert group[1].thumb is None
    assert group[1].video_cover is None
    assert group[2].media == "p1"


def test_build_cached_media_group_cover_disabled(thumb_fid: str) -> None:
    video = CacheMedia(type=CacheMediaType.VIDEO, file_id="v1", cover_file_id=thumb_fid)
    group = build_cached_media_group([video], video_cover=False)
    assert group[0].thumb is None
    assert group[0].video_cover is None


# --- send_cached_single 的封面校验 ----------------------------------------


class FakeMessage:
    """test_music.py 同款替身的精简版：只实现视频缓存发送用到的入口。"""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def reply_chat_action(self, action: Any) -> None:
        return None

    async def answer_video(self, video: Any, **kwargs: Any) -> Any:
        self.calls.append({"kind": "video", "payload": video, **kwargs})
        return SimpleNamespace(
            photo=None,
            video=SimpleNamespace(file_id="video-id", width=1080, height=1920, duration=3, video_cover=None),
            animation=None,
            audio=None,
            document=None,
        )


def _sender(msg: FakeMessage, *, video_cover: bool) -> MessageSender:
    return MessageSender(
        cli=cast(Any, None),
        msg=cast(Any, msg),
        config=SettingsConfig(reply_msg=False, video_cover=video_cover),
    )


def test_send_cached_single_video_thumbnail_cover_kept(thumb_fid: str) -> None:
    """缓存单发：Thumbnail 封面经 thumb= 带上，video_cover 永不传。"""
    msg = FakeMessage()
    m = CacheMedia(type=CacheMediaType.VIDEO, file_id="v1", cover_file_id=thumb_fid)

    asyncio.run(send_cached_single(_sender(msg, video_cover=True), m, "cap", video_cover=True))

    assert len(msg.calls) == 1
    assert msg.calls[0]["thumb"] == thumb_fid
    assert msg.calls[0]["video_cover"] is None


def test_send_cached_single_video_photo_cover_dropped(photo_fid: str) -> None:
    """历史 Photo 型封面不传（video_cover 破坏自动播放），退回 TG 抽帧。"""
    msg = FakeMessage()
    m = CacheMedia(type=CacheMediaType.VIDEO, file_id="v1", cover_file_id=photo_fid)

    asyncio.run(send_cached_single(_sender(msg, video_cover=True), m, "cap", video_cover=True))

    assert msg.calls[0]["thumb"] is None
    assert msg.calls[0]["video_cover"] is None


def test_send_cached_single_cover_disabled(thumb_fid: str) -> None:
    msg = FakeMessage()
    m = CacheMedia(type=CacheMediaType.VIDEO, file_id="v1", cover_file_id=thumb_fid)

    asyncio.run(send_cached_single(_sender(msg, video_cover=False), m, "cap", video_cover=False))

    assert msg.calls[0]["thumb"] is None
    assert msg.calls[0]["video_cover"] is None


def test_fetch_missing_covers_retries_only_missing(monkeypatch, tmp_path: Path) -> None:
    # C15: 预下载缺失的封面现下回退，已有的不重下
    from parsehub.types import VideoRef

    import services.covers as covers

    fetched: list[str] = []

    async def fake_fetch(url: str, out: Path, *, aspect=None, client=None) -> str:
        fetched.append(url)
        return str(out)

    monkeypatch.setattr(covers, "fetch_thumb", fake_fetch)
    refs = [
        VideoRef(url="https://cdn.example.com/1.mp4", thumb_url="https://cdn.example.com/1.jpg"),
        VideoRef(url="https://cdn.example.com/2.mp4", thumb_url="https://cdn.example.com/2.jpg"),
        VideoRef(url="https://cdn.example.com/3.mp4"),
    ]
    result = asyncio.run(
        covers.fetch_missing_covers(refs, [], {0: "/tmp/existing.jpg"}, tmp_path)
    )
    assert result[0] == "/tmp/existing.jpg"
    assert result[1].endswith("_cover_1.jpg")
    assert 2 not in result
    assert fetched == ["https://cdn.example.com/2.jpg"]
