# 对应 2026-12-10 抖音实测：一条 8.7MB h264 视频 ffprobe 正常，
# 上游 MediaInfoReader 用 cv2 打开失败，直接抛错导致整个上传 abort。
# 第六批起 resolve_media_info 改走 memo 化 ffprobe（不阻塞事件循环），
# 探不到回退解析结果里的源信息，而不是炸掉；图片不白探。
import asyncio
from pathlib import Path
from types import SimpleNamespace

from parsehub.types import ImageFile, VideoFile

from services.media import ProcessedMedia, resolve_media_info, resolve_media_info_async


def _processed(tmp_path: Path) -> ProcessedMedia:
    source = VideoFile(path=str(tmp_path / "v.mp4"), width=1080, height=1920, duration=42)
    return ProcessedMedia(source, [tmp_path / "v.mp4"])


def test_fallback_to_source_when_probe_empty(tmp_path, monkeypatch):
    async def _empty(_path):
        return SimpleNamespace(video_width=0, video_height=0, duration=None)

    monkeypatch.setattr("services.media.probe_file", _empty)
    result = asyncio.run(resolve_media_info_async(_processed(tmp_path), "/no/such/v.mp4"))
    assert result == (1080, 1920, 42)


def test_probe_success_still_wins(tmp_path, monkeypatch):
    async def _probe(_path):
        return SimpleNamespace(video_width=720, video_height=1280, duration=10.4)

    monkeypatch.setattr("services.media.probe_file", _probe)
    result = asyncio.run(resolve_media_info_async(_processed(tmp_path), "/no/such/v.mp4"))
    assert result == (720, 1280, 10)


def test_image_not_probed(tmp_path, monkeypatch):
    def _boom(_path):  # 同步版图片不得触发任何探测
        raise AssertionError("图片不应探测")

    monkeypatch.setattr("services.media.cached_probe", _boom)
    source = ImageFile(path=str(tmp_path / "a.jpg"), width=800, height=600)
    processed = ProcessedMedia(source, [tmp_path / "a.jpg"])
    assert resolve_media_info(processed, str(tmp_path / "a.jpg")) == (800, 600, 0)
