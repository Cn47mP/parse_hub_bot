"""分割关键帧对齐（2026-12-24）：段界落在关键帧，零缺口零重叠、copy 不重编码。"""

import asyncio
import subprocess
from pathlib import Path

import pytest

from utils.media_probe import get_duration
from utils.media_video import VideoProcessor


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
    durations = [asyncio.run(get_duration(p)) for p in paths]
    # 零缺口零重叠：各段时长和约等于源时长（旧 keep_sec 重叠会多出约 1s/段界）
    assert sum(durations) == pytest.approx(6.0, abs=0.6)
