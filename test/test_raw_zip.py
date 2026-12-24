# /raw 多文件一条消息 + /zip 真 zip（用户真机反馈后改）。
import asyncio
from types import SimpleNamespace
from typing import Any, cast

import plugins.parse.sender_modes as sender_modes
from repo.settings import SettingsConfig


class _Reporter:
    async def report(self, text: str) -> None:
        pass

    async def report_error(self, stage: str, error: Exception) -> None:
        raise AssertionError(error)

    async def dismiss(self) -> None:
        pass


def test_send_raw_multi_caption_on_first_doc(monkeypatch, tmp_path):
    monkeypatch.setattr(sender_modes, "build_caption", lambda *a, **k: "CAP")
    files = []
    for name in ("a.jpg", "b.jpg", "c.jpg"):
        f = tmp_path / name
        f.write_bytes(b"x")
        files.append(f)
    result = SimpleNamespace(
        parse_result=SimpleNamespace(media=[]),
        processed_list=[
            SimpleNamespace(output_paths=[f], source=SimpleNamespace(path=f)) for f in files
        ],
        cleanup=lambda: None,
    )
    groups: list = []
    texts: list = []

    class _Sender:
        config = SettingsConfig()

        async def upload_document(self):
            pass

        async def media_group(self, batch):
            groups.append(batch)
            return [SimpleNamespace() for _ in batch]

        async def text_no_preview(self, text):
            texts.append(text)

    ok = asyncio.run(
        sender_modes.send_raw(
            cast(Any, _Sender()), cast(Any, result), cast(Any, _Reporter()),
            _t=cast(Any, lambda s: s),
        )
    )
    assert ok is True
    assert len(groups) == 1 and len(groups[0]) == 3
    assert groups[0][0].caption == "CAP"
    assert all(not d.caption for d in groups[0][1:])
    assert texts == []  # 不再单独发文本消息


# --- /raw 轮播视频转图片组 ---------------------------------------------------


def _raw_pipeline(**overrides):
    from services.pipeline import ParsePipeline

    kwargs = {
        "singleflight": False,
        "skip_media_processing": True,  # raw
        "slideshow_keep_music": False,
        "t": lambda s: s,
    }
    kwargs.update(overrides)
    reporter = SimpleNamespace(
        report=lambda text: asyncio.sleep(0),
        report_error=lambda stage, e: asyncio.sleep(0),
        dismiss=lambda: asyncio.sleep(0),
    )
    return ParsePipeline("https://xhslink.com/o/x", "https://xhslink.com/o/x", reporter, **kwargs)


def test_raw_xhs_slideshow_converts_to_images():
    from parsehub.types import ImageParseResult, VideoRef

    from parsers.fork_xhs import ForkXhsVideoParseResult

    def result():
        return ForkXhsVideoParseResult(
            title="轮播", video=VideoRef(url="https://x/v.mp4"),
            slideshow_image_urls=[f"https://img/{i}.jpg" for i in range(5)],
        )

    # raw（skip_media_processing）仍转 imageList 原图
    converted = _raw_pipeline()._maybe_convert_slideshow(result())
    assert isinstance(converted, ImageParseResult) and len(converted.media) == 5
    # keep_music 开：保留原视频
    kept = _raw_pipeline(slideshow_keep_music=True)._maybe_convert_slideshow(result())
    assert isinstance(kept, ForkXhsVideoParseResult)
    # zip（slideshow_to_images=False）：保留原视频打包
    zipped = _raw_pipeline(slideshow_to_images=False)._maybe_convert_slideshow(result())
    assert isinstance(zipped, ForkXhsVideoParseResult)


def test_process_slideshow_only(monkeypatch, tmp_path):
    from parsehub.types import ImageFile, VideoFile

    import services.media as media

    video = tmp_path / "v.mp4"
    video.write_bytes(b"v")
    normal = tmp_path / "n.mp4"
    normal.write_bytes(b"n")
    image = tmp_path / "a.jpg"
    image.write_bytes(b"a")
    frames = [tmp_path / f"{i}.jpg" for i in range(3)]

    class _FakeProcessor:
        def __init__(self, *a, **k):
            pass

        async def extract_slideshow_frames(self, path):
            return frames if path.name == "v.mp4" else None

    monkeypatch.setattr(media, "VideoProcessor", _FakeProcessor)
    download = SimpleNamespace(
        output_dir=tmp_path,
        media=[VideoFile(path=video, width=720, height=1080, duration=10), VideoFile(path=normal, width=720, height=1080, duration=10), ImageFile(path=image, width=100, height=100)],
    )
    processed = asyncio.run(media.process_slideshow_only(cast(Any, download)))
    assert processed[0].as_photos and processed[0].output_paths == frames
    assert not processed[1].as_photos and processed[1].output_paths == [normal]  # 普通视频原样
    assert not processed[2].as_photos and processed[2].output_paths == [image]


def test_send_raw_slideshow_frames_as_doc_group(monkeypatch, tmp_path):
    monkeypatch.setattr(sender_modes, "build_caption", lambda *a, **k: "CAP")
    frames = []
    for i in range(3):
        f = tmp_path / f"{i}.jpg"
        f.write_bytes(b"x")
        frames.append(f)
    result = SimpleNamespace(
        parse_result=SimpleNamespace(media=[]),
        processed_list=[SimpleNamespace(
            output_paths=frames, as_photos=True,
            source=SimpleNamespace(path=tmp_path / "v.mp4"),
        )],
        cleanup=lambda: None,
    )
    groups: list = []

    class _Sender:
        config = SettingsConfig()

        async def upload_document(self):
            pass

        async def media_group(self, batch):
            groups.append(batch)
            return [SimpleNamespace() for _ in batch]

        async def text_no_preview(self, text):
            raise AssertionError("不应单独发文本")

    ok = asyncio.run(sender_modes.send_raw(
        cast(Any, _Sender()), cast(Any, result), cast(Any, _Reporter()),
        _t=cast(Any, lambda s: s),
    ))
    assert ok is True
    assert len(groups) == 1 and [d.media for d in groups[0]] == [str(f) for f in frames]
    assert groups[0][0].caption == "CAP"


def test_error_text_hides_local_path_and_signed_url() -> None:
    # C23: zip 打包失败等用户可见错误不带本地路径/签名参数
    from plugins.parse.reporters import _error_text

    text = _error_text(
        "打包错误:",
        RuntimeError("不是有效目录: /opt/parse_hub_bot/data/tmp/abc https://cdn.example.com/v?sign=SECRET"),
    )
    assert "/opt/parse_hub_bot" not in text
    assert "SECRET" not in text
    assert "&lt;path&gt;" in text
