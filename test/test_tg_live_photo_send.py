# 对应计划「实况照片」一节的另一半：utils/tg_live_photo.py 的发送路径。
# test_tg_live_photo_audio.py 已覆盖静音 AAC 补轨本身，这里补发送层：
# 时长换算、单张/相册分发、相册 10 条分批、上传参数钳制、临时文件清理。
# 用假客户端隔离 Telegram 网络；不跑真实 ffmpeg。

import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from pyrogram import raw

from utils import tg_live_photo
from utils.tg_live_photo import (
    _batched,
    _build_album_media,
    _build_media,
    _duration_seconds,
    _upload_video,
    send_live_photos,
)


@pytest.fixture(autouse=True)
def _no_network(monkeypatch: pytest.MonkeyPatch) -> None:
    """发送层测试不碰 ffmpeg/网络：音轨检查恒认有音轨，caption 解析直接透传。"""

    async def fake_ensure_audio_track(path: Any) -> Path:
        return Path(path)

    async def fake_parse_text_entities(client: Any, text: str, *args: Any, **kwargs: Any) -> dict:
        return {"message": text, "entities": []}

    monkeypatch.setattr(tg_live_photo, "_ensure_audio_track", fake_ensure_audio_track)
    monkeypatch.setattr(tg_live_photo.utils, "parse_text_entities", fake_parse_text_entities)


class FakeClient:
    """最小的 pyrogram 客户端替身：只实现发送层用到的 4 个入口。"""

    def __init__(self) -> None:
        self.invoke_calls: list = []
        self.saved_files: list[str] = []

    async def resolve_peer(self, chat_id: Any) -> str:
        return f"peer:{chat_id}"

    async def save_file(self, path: str) -> str:
        self.saved_files.append(path)
        return "uploaded-file"

    def rnd_id(self) -> int:
        return 12345

    async def invoke(self, fn: Any, business_connection_id: Any = None) -> SimpleNamespace:
        self.invoke_calls.append(fn)
        self.business_connection_id = business_connection_id
        if isinstance(fn, raw.functions.messages.UploadMedia):
            return SimpleNamespace(
                photo=SimpleNamespace(id=11, access_hash=22, file_reference=b"pref"),
                document=SimpleNamespace(id=33, access_hash=44, file_reference=b"dref"),
            )
        if isinstance(fn, raw.functions.messages.SendMedia):
            return SimpleNamespace(updates=[SimpleNamespace(message=SimpleNamespace(id=101))])
        if isinstance(fn, raw.functions.messages.SendMultiMedia):
            return SimpleNamespace(
                updates=[SimpleNamespace(message=SimpleNamespace(id=300 + i)) for i in range(len(fn.multi_media))]
            )
        raise AssertionError(f"unexpected invoke: {type(fn)}")


def _upload_media_calls(client: FakeClient) -> list:
    return [c for c in client.invoke_calls if isinstance(c, raw.functions.messages.UploadMedia)]


# --- 纯函数 -----------------------------------------------------------------


@pytest.mark.parametrize(
    "duration_ms,expected",
    [(None, 3), (0, 3), (500, 1), (1500, 2), (3000, 3), (9500, 10), (10500, 10), (60000, 10)],
)
def test_duration_seconds(duration_ms: int | None, expected: int) -> None:
    assert _duration_seconds(duration_ms) == expected


def test_batched() -> None:
    assert list(_batched(list(range(25)), 10)) == [list(range(10)), list(range(10, 20)), list(range(20, 25))]
    assert list(_batched([], 10)) == []
    assert list(_batched([1], 10)) == [[1]]


# --- 上传层 -----------------------------------------------------------------


def test_upload_video_clamps_duration_and_passes_dims() -> None:
    """duration 钳制到 1..10 秒；宽高原样传入；mime 与流式标记固定。"""
    client = FakeClient()
    doc = asyncio.run(_upload_video(client, "peer:1", "/tmp/v.mp4", width=1080, height=1920, duration=25))

    assert doc.id == 33 and doc.access_hash == 44
    assert len(_upload_media_calls(client)) == 1
    media = _upload_media_calls(client)[0].media
    assert media.mime_type == "video/mp4"
    attr = media.attributes[0]
    assert attr.duration == 10  # 25 秒钳制到 10
    assert (attr.w, attr.h) == (1080, 1920)
    assert attr.supports_streaming is True


def test_upload_video_zero_duration_defaults_to_3() -> None:
    client = FakeClient()
    asyncio.run(_upload_video(client, "peer:1", "/tmp/v.mp4", duration=0))
    attr = _upload_media_calls(client)[0].media.attributes[0]
    assert attr.duration == 3


def test_upload_video_cleans_up_temp_audio_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """_ensure_audio_track 返回的临时文件（与原路径不同）上传后必须删除。"""
    tmp = tmp_path / "livephoto_audio_x.mp4"
    tmp.write_bytes(b"fake")
    src = tmp_path / "src.mp4"
    src.write_bytes(b"fake")

    async def fake_ensure(path: Any) -> Path:
        return tmp

    monkeypatch.setattr(tg_live_photo, "_ensure_audio_track", fake_ensure)
    client = FakeClient()

    asyncio.run(_upload_video(client, "peer:1", src))

    assert not tmp.exists()
    assert client.saved_files == [str(tmp)]  # 上传的是补轨后的临时文件
    assert src.exists()  # 原文件不动


def test_build_media_single() -> None:
    client = FakeClient()
    media = asyncio.run(_build_media(client, "peer:1", "/tmp/p.jpg", "/tmp/v.mp4", width=1080, height=1920, duration=3))

    assert isinstance(media, raw.types.InputMediaUploadedPhoto)
    assert media.live_photo is True
    assert media.video.id == 33
    assert media.file == "uploaded-file"


def test_build_album_media_with_video() -> None:
    client = FakeClient()
    media = asyncio.run(
        _build_album_media(client, "peer:1", "/tmp/p.jpg", "/tmp/v.mp4", width=1080, height=1920, duration=3)
    )

    assert isinstance(media, raw.types.InputMediaPhoto)
    assert media.live_photo is True
    assert media.video.id == 33
    assert media.id.id == 11  # 照片先 UploadMedia 拿到 InputPhoto 引用


def test_build_album_media_photo_only() -> None:
    """相册里没有动图视频的条目就是普通照片，不带 live_photo。"""
    client = FakeClient()
    media = asyncio.run(_build_album_media(client, "peer:1", "/tmp/p.jpg", None))

    assert isinstance(media, raw.types.InputMediaPhoto)
    assert media.video is None
    assert not media.live_photo


# --- send_live_photos 分发 ---------------------------------------------------


def test_send_live_photos_single() -> None:
    client = FakeClient()
    ids = asyncio.run(
        send_live_photos(client, 1001, [(Path("/tmp/p.jpg"), Path("/tmp/v.mp4"), 1080, 1920, 3000)], caption="cap")
    )

    assert ids == [101]
    sends = [c for c in client.invoke_calls if isinstance(c, raw.functions.messages.SendMedia)]
    assert len(sends) == 1
    assert sends[0].message == "cap"
    assert sends[0].media.live_photo is True


def test_send_live_photos_album_caption_only_first() -> None:
    client = FakeClient()
    items = [
        (Path("/tmp/p1.jpg"), Path("/tmp/v1.mp4"), 1080, 1920, 3000),
        (Path("/tmp/p2.jpg"), None, 1080, 1920, 0),
    ]
    ids = asyncio.run(send_live_photos(client, 1001, items, caption="cap"))

    assert ids == [300, 301]
    multis = [c for c in client.invoke_calls if isinstance(c, raw.functions.messages.SendMultiMedia)]
    assert len(multis) == 1
    assert len(multis[0].multi_media) == 2
    assert multis[0].multi_media[0].message == "cap"
    assert multis[0].multi_media[1].message == ""
    assert multis[0].multi_media[0].media.live_photo is True
    assert multis[0].multi_media[1].media.live_photo is not True


def test_send_live_photos_album_batches_of_10() -> None:
    """SendMultiMedia 单次最多 10 条：11 张分两批发送，id 全部收回。"""
    client = FakeClient()
    items = [(Path(f"/tmp/p{i}.jpg"), Path(f"/tmp/v{i}.mp4"), 1080, 1920, 3000) for i in range(11)]
    ids = asyncio.run(send_live_photos(client, 1001, items, caption="cap"))

    assert len(ids) == 11
    multis = [c for c in client.invoke_calls if isinstance(c, raw.functions.messages.SendMultiMedia)]
    assert [len(m.multi_media) for m in multis] == [10, 1]
