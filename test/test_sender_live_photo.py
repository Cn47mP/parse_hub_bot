# 对应计划「实况照片」一节：sender/build_live_photo_items 的分发、
# send_media 走实况照片通道、失败回退常规视频发送。
# 用假消息/假客户端隔离 Telegram；回退分支用 2 秒以内的真实小视频。

import asyncio
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from parsehub.types import (
    ImageFile,
    ImageParseResult,
    ImageRef,
    LivePhotoFile,
    LivePhotoRef,
    VideoFile,
    VideoParseResult,
    VideoRef,
)
from PIL import Image

from plugins.parse.sender import MessageSender, build_live_photo_items, send_media
from repo.settings import SettingsConfig
from services import CacheMediaType
from services.media import ProcessedMedia


def _make_jpeg(path: Path, w: int = 1080, h: int = 1920) -> Path:
    Image.new("RGB", (w, h), "blue").save(path, "JPEG")
    return path


def _make_video(path: Path) -> Path:
    subprocess.run(
        [
            "ffmpeg", "-y", "-v", "error",
            "-f", "lavfi", "-i", "testsrc=duration=2:size=320x240:rate=30",
            "-c:v", "libx264", "-pix_fmt", "yuv420p", str(path),
        ],
        check=True,
        timeout=60,
    )
    return path


def _live_file(photo: Path, video: Path | None, *, duration: int = 3) -> LivePhotoFile:
    return LivePhotoFile(path=str(photo), video_path=str(video) if video else None, width=1080, height=1920, duration=duration)


def _image_file(photo: Path) -> ImageFile:
    return ImageFile(path=str(photo), width=1080, height=1920)


def _processed(source: Any, outputs: list[Path]) -> ProcessedMedia:
    return ProcessedMedia(source, outputs)


# --- build_live_photo_items（纯分发逻辑） -----------------------------------


def test_build_live_photo_items_empty() -> None:
    assert build_live_photo_items([]) is None


def test_build_live_photo_items_single_live(tmp_path: Path) -> None:
    photo = _make_jpeg(tmp_path / "p.jpg")
    video = tmp_path / "v.mp4"
    items = build_live_photo_items([_processed(_live_file(photo, video), [photo])])

    assert items == [(photo, video, 1080, 1920, 3000)]


def test_build_live_photo_items_mixed_live_and_image(tmp_path: Path) -> None:
    photo1 = _make_jpeg(tmp_path / "p1.jpg")
    photo2 = _make_jpeg(tmp_path / "p2.jpg")
    video = tmp_path / "v.mp4"
    items = build_live_photo_items(
        [
            _processed(_live_file(photo1, video), [photo1]),
            _processed(_image_file(photo2), [photo2]),
        ]
    )

    assert items is not None
    assert len(items) == 2
    assert items[0][1] == video
    assert items[1] == (photo2, None, 1080, 1920, 0)


def test_build_live_photo_items_all_images_returns_none(tmp_path: Path) -> None:
    photo = _make_jpeg(tmp_path / "p.jpg")
    assert build_live_photo_items([_processed(_image_file(photo), [photo])]) is None


def test_build_live_photo_items_video_returns_none(tmp_path: Path) -> None:
    video = tmp_path / "v.mp4"
    source = VideoFile(path=str(video), width=1080, height=1920, duration=10)
    assert build_live_photo_items([_processed(source, [video])]) is None


def test_build_live_photo_items_live_without_video_returns_none(tmp_path: Path) -> None:
    photo = _make_jpeg(tmp_path / "p.jpg")
    assert build_live_photo_items([_processed(_live_file(photo, None), [photo])]) is None


def test_build_live_photo_items_live_without_video_kept_if_other_live(tmp_path: Path) -> None:
    photo1 = _make_jpeg(tmp_path / "p1.jpg")
    photo2 = _make_jpeg(tmp_path / "p2.jpg")
    video = tmp_path / "v.mp4"
    items = build_live_photo_items(
        [
            _processed(_live_file(photo1, None), [photo1]),
            _processed(_live_file(photo2, video), [photo2]),
        ]
    )

    assert items is not None
    assert items[0][1] is None  # 无动图视频的当普通照片混进相册
    assert items[1][1] == video


# --- send_media 实况通道 ----------------------------------------------------


class FakeCli:
    def __init__(self) -> None:
        self.get_messages_calls: list[int] = []

    async def get_messages(self, chat_id: int, msg_id: int) -> SimpleNamespace:
        self.get_messages_calls.append(msg_id)
        return SimpleNamespace(id=msg_id)


class FakeMessage:
    def __init__(self) -> None:
        self.chat = SimpleNamespace(id=1001)
        self.calls: list[dict[str, Any]] = []

    async def reply_chat_action(self, action: Any) -> None:
        return None

    def _record(self, kind: str, payload: Any, kwargs: dict[str, Any]) -> SimpleNamespace:
        self.calls.append({"kind": kind, "payload": payload, **kwargs})
        return SimpleNamespace(
            photo=SimpleNamespace(file_id="photo-id") if kind == "photo" else None,
            video=SimpleNamespace(file_id="video-id", width=1080, height=1920, duration=3, video_cover=None)
            if kind == "video"
            else None,
            animation=None,
            audio=None,
            document=None,
        )

    async def answer_photo(self, photo: Any, **kwargs: Any) -> Any:
        return self._record("photo", photo, kwargs)

    async def answer_video(self, video: Any, **kwargs: Any) -> Any:
        return self._record("video", video, kwargs)

    async def answer_animation(self, animation: Any, **kwargs: Any) -> Any:
        return self._record("animation", animation, kwargs)


def _sender(msg: FakeMessage, cli: FakeCli | None = None, *, video_cover: bool = False) -> MessageSender:
    return MessageSender(
        cli=cast(Any, cli),
        msg=cast(Any, msg),
        config=SettingsConfig(reply_msg=False, video_cover=video_cover),
    )


def _live_result() -> ImageParseResult:
    return ImageParseResult(
        title="Live",
        photo=[LivePhotoRef(url="https://x/p.jpg", video_url="https://x/v.mp4", width=1080, height=1920, duration=3)],
        content="cap",
    )


def test_send_media_live_photo_uses_live_channel(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """实况照片走 send_live_photos，且不写缓存（缓存只有静态 file_id，复述会丢动态）。"""
    photo = _make_jpeg(tmp_path / "p.jpg")
    video = tmp_path / "v.mp4"
    calls: list[dict[str, Any]] = []

    async def fake_send_live_photos(cli: Any, chat_id: Any, items: Any, *, caption: str, **kwargs: Any) -> list[int]:
        calls.append({"chat_id": chat_id, "items": items, "caption": caption, **kwargs})
        return [101]

    monkeypatch.setattr("plugins.parse.sender_live.send_live_photos", fake_send_live_photos)
    msg = FakeMessage()
    cli = FakeCli()
    sender = _sender(msg, cli)

    entry = asyncio.run(
        send_media(sender, _live_result(), [_processed(_live_file(photo, video), [photo])], "cap", _t=None)
    )

    assert entry is None
    assert len(calls) == 1
    assert calls[0]["chat_id"] == 1001
    assert calls[0]["items"] == [(photo, video, 1080, 1920, 3000)]
    assert calls[0]["caption"] == "cap"
    # delete_after_seconds 为 None 时不取消息（批次 C #1：取失败曾整批回退重发）
    assert cli.get_messages_calls == []
    assert msg.calls == []


def test_send_media_live_photo_failure_falls_back_to_video(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """实况发送失败时回退常规视频发送，而不是整条失败。"""
    photo = _make_jpeg(tmp_path / "p.jpg")
    video = _make_video(tmp_path / "v.mp4")

    async def failing_send_live_photos(*args: Any, **kwargs: Any) -> list[int]:
        raise RuntimeError("400 VIDEO_INVALID")

    monkeypatch.setattr("plugins.parse.sender_live.send_live_photos", failing_send_live_photos)
    msg = FakeMessage()
    sender = _sender(msg, FakeCli())

    entry = asyncio.run(
        send_media(sender, _live_result(), [_processed(_live_file(photo, video), [photo])], "cap", _t=None)
    )

    assert entry is not None
    assert [c["kind"] for c in msg.calls] == ["video"]
    assert msg.calls[0]["payload"] == str(video)
    assert entry.media[0].type == CacheMediaType.VIDEO


def test_send_media_single_image(tmp_path: Path) -> None:
    photo = _make_jpeg(tmp_path / "p.jpg")
    result = ImageParseResult(title="T", photo=[ImageRef(url="https://x/p.jpg", width=1080, height=1920)], content="C")
    msg = FakeMessage()
    sender = _sender(msg, FakeCli())

    entry = asyncio.run(send_media(sender, result, [_processed(_image_file(photo), [photo])], "cap", _t=None))

    assert entry is not None
    assert [c["kind"] for c in msg.calls] == ["photo"]
    assert entry.media[0].type == CacheMediaType.PHOTO


def test_send_media_single_video_prefetches_cover(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """video_cover 开启时，视频走预下载的本地封面；关闭时不预下载、thumb 为 None。"""
    video = _make_video(tmp_path / "v.mp4")
    cover = _make_jpeg(tmp_path / "cover.jpg", 540, 960)
    ref = VideoRef(url="https://x/v.mp4", thumb_url="https://x/c.jpg", width=320, height=240, duration=2)
    result = VideoParseResult(title="T", video=ref, content="C")
    processed = _processed(VideoFile(path=str(video), width=320, height=240, duration=2), [video])

    prefetch_calls: list = []

    async def fake_prefetch(media_refs: Any, processed_list: Any, tmpdir: Any) -> dict:
        prefetch_calls.append(True)
        return {0: str(cover)}

    monkeypatch.setattr("plugins.parse.sender_media._prefetch_covers", fake_prefetch)
    msg = FakeMessage()
    sender = _sender(msg, FakeCli(), video_cover=True)

    entry = asyncio.run(send_media(sender, result, [processed], "cap", _t=None))

    assert entry is not None
    assert prefetch_calls == [True]
    assert msg.calls[0]["kind"] == "video"
    # 按处理后实际尺寸（320x240）重裁封面比例
    from PIL import Image

    with Image.open(msg.calls[0]["thumb"]) as img:
        assert img.size[0] / img.size[1] == 320 / 240


def test_send_media_single_video_no_cover_when_disabled(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    video = _make_video(tmp_path / "v.mp4")
    ref = VideoRef(url="https://x/v.mp4", thumb_url="https://x/c.jpg", width=320, height=240, duration=2)
    result = VideoParseResult(title="T", video=ref, content="C")
    processed = _processed(VideoFile(path=str(video), width=320, height=240, duration=2), [video])

    async def exploding_prefetch(*args: Any, **kwargs: Any) -> dict:
        raise AssertionError("video_cover=False 时不应预下载封面")

    monkeypatch.setattr("plugins.parse.sender_media._prefetch_covers", exploding_prefetch)
    msg = FakeMessage()
    sender = _sender(msg, FakeCli(), video_cover=False)

    entry = asyncio.run(send_media(sender, result, [processed], "cap", _t=None))

    assert entry is not None
    assert msg.calls[0]["thumb"] is None
