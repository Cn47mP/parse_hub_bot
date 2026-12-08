"""15.10：实况视频无音轨时补静音 AAC（Telegram 实况照片要求视频段带音轨，
B 站 dyn_video 无音轨会报 400 VIDEO_INVALID）。

只测 utils/tg_live_photo.py 里的三个新函数，不发 Telegram。
"""

import asyncio
import json
import subprocess
from pathlib import Path

import pytest

from utils.tg_live_photo import _ensure_audio_track, _has_audio_stream, _mux_silent_audio


def _make_video(path: Path, *, with_audio: bool) -> None:
    cmd = [
        "ffmpeg",
        "-y",
        "-v",
        "error",
        "-f",
        "lavfi",
        "-i",
        "testsrc=duration=2:size=320x240:rate=30",
    ]
    if with_audio:
        cmd += ["-f", "lavfi", "-i", "sine=frequency=440:duration=2"]
    cmd += ["-c:v", "libx264", "-pix_fmt", "yuv420p"]
    if with_audio:
        cmd += ["-c:a", "aac", "-shortest"]
    cmd += [str(path)]
    subprocess.run(cmd, check=True, timeout=60)


def _probe_streams(path: Path) -> list[dict]:
    out = subprocess.run(
        ["ffprobe", "-v", "error", "-show_entries", "stream=codec_type,codec_name,width,height",
         "-of", "json", str(path)],
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    return json.loads(out.stdout)["streams"]


@pytest.fixture(scope="module")
def silent_video(tmp_path_factory):
    path = tmp_path_factory.mktemp("livephoto") / "silent.mp4"
    _make_video(path, with_audio=False)
    return path


@pytest.fixture(scope="module")
def audio_video(tmp_path_factory):
    path = tmp_path_factory.mktemp("livephoto") / "with_audio.mp4"
    _make_video(path, with_audio=True)
    return path


def test_silent_video_has_no_audio(silent_video):
    assert asyncio.run(_has_audio_stream(silent_video)) is False


def test_video_with_audio_has_audio(audio_video):
    assert asyncio.run(_has_audio_stream(audio_video)) is True


def test_missing_file_fail_open(tmp_path):
    # 探测失败（文件不存在）时 fail-open 视为有音轨，避免误处理。
    assert asyncio.run(_has_audio_stream(tmp_path / "no_such_file.mp4")) is True


def test_mux_silent_audio_adds_aac_without_reencode(silent_video, tmp_path):
    dst = tmp_path / "muxed.mp4"
    assert asyncio.run(_mux_silent_audio(silent_video, dst)) is True
    streams = _probe_streams(dst)
    by_type = {s["codec_type"]: s for s in streams}
    assert by_type["video"]["codec_name"] == "h264"
    assert by_type["video"]["width"] == 320 and by_type["video"]["height"] == 240
    assert by_type["audio"]["codec_name"] == "aac"


def test_ensure_audio_track_silent_returns_temp_file(silent_video):
    out = asyncio.run(_ensure_audio_track(silent_video))
    try:
        assert out != silent_video
        assert out.exists()
        assert asyncio.run(_has_audio_stream(out)) is True
    finally:
        out.unlink(missing_ok=True)


def test_ensure_audio_track_with_audio_returns_original(audio_video):
    assert asyncio.run(_ensure_audio_track(audio_video)) == audio_video
