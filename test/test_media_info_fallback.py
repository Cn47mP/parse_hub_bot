# 对应 2026-12-10 抖音实测：一条 8.7MB h264 视频 ffprobe 正常，
# 上游 MediaInfoReader 用 cv2 打开失败，直接抛错导致整个上传 abort。
# resolve_media_info 应回退到解析结果里的源信息，而不是炸掉。
from pathlib import Path

import pytest
from parsehub.types import VideoFile

from services.media import ProcessedMedia, resolve_media_info


def _processed(tmp_path: Path) -> ProcessedMedia:
    source = VideoFile(path=str(tmp_path / "v.mp4"), width=1080, height=1920, duration=42)
    return ProcessedMedia(source, [tmp_path / "v.mp4"])


def test_fallback_to_source_when_reader_fails(tmp_path, monkeypatch):
    def _boom(_path):
        raise ValueError("无法打开视频文件: x.mp4")

    monkeypatch.setattr("services.media.MediaInfoReader.read", _boom)
    assert resolve_media_info(_processed(tmp_path), "/no/such/v.mp4") == (1080, 1920, 42)


def test_reader_success_still_wins(tmp_path, monkeypatch):
    from parsehub.utils.media_info import MediaInfo

    monkeypatch.setattr(
        "services.media.MediaInfoReader.read",
        lambda _path: MediaInfo(width=720, height=1280, duration=10),
    )
    assert resolve_media_info(_processed(tmp_path), "/no/such/v.mp4") == (720, 1280, 10)
