# 优化清单前三条：ffprobe 探测 memo 化、超时后杀掉 ffmpeg 子进程、硬件编码器探测进程级缓存。
# 对应分析文档 parsers-integration-and-optimizations.md §2 优化清单第 1-3 条。
# 只用 2-3 秒合成视频；超时测试用 sleep 子进程，不跑真实转码。

import asyncio
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

import utils.media_probe as probe
from utils.media_processing_unit import MediaProcessingUnit
from utils.media_transcode_runner import _default_executor
from utils.media_video import VideoProcessor


def _make_video(path: Path, *, duration: int = 2, vcodec: str = "libvpx-vp9") -> Path:
    cmd = [
        "ffmpeg", "-y", "-v", "error",
        "-f", "lavfi", "-i", f"testsrc=duration={duration}:size=320x240:rate=30",
        "-f", "lavfi", "-i", f"sine=frequency=440:duration={duration}",
        "-c:v", vcodec, "-pix_fmt", "yuv420p",
        "-c:a", "libopus", "-shortest", str(path),
    ]
    subprocess.run(cmd, check=True, timeout=120)
    return path


@pytest.fixture(autouse=True)
def _clean_caches() -> None:
    """每个用例开始前清掉两个进程级缓存，互不干扰；用例结束也清掉。"""
    probe.clear_probe_cache()
    probe.reset_hw_encoder_cache()
    yield
    probe.clear_probe_cache()
    probe.reset_hw_encoder_cache()


class _CallCounter:
    """包一层 run_cmd，数 ffprobe / ffmpeg -encoders 各跑了几次。"""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.calls: list[list[str]] = []
        self._real = probe.run_cmd
        monkeypatch.setattr(probe, "run_cmd", self._counting)

    async def _counting(self, *cmd: str, timeout: float = 30) -> str:
        self.calls.append(list(cmd))
        return await self._real(*cmd, timeout=timeout)

    def ffprobe_calls(self) -> list[list[str]]:
        return [c for c in self.calls if "ffprobe" in Path(c[0]).name]

    def encoders_calls(self) -> list[list[str]]:
        return [c for c in self.calls if "-encoders" in c]


# --- 1. ffprobe 探测 memo 化 ---------------------------------------------------


def test_process_video_probes_file_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """一条非 h264 视频走 process_video 只跑 1 次 ffprobe（原来 7 次）。

    实测基线（优化前）：container、vcodec、acodec、duration×2、height、acodec
    共 7 次 ffprobe；优化后合并成一次 -show_format -show_streams。
    """
    video = _make_video(tmp_path / "vp9.webm")
    counter = _CallCounter(monkeypatch)
    mpu = MediaProcessingUnit(tmp_path / "out", logger=lambda *a, **k: None)

    result = asyncio.run(mpu.process_video(video))

    assert result.output_paths[0].name == "vp9_h264.mp4"
    ffprobe = counter.ffprobe_calls()
    # 源文件只探 1 次（memo）；另 1 次是批次 D 转码产物校验探产物文件
    assert len([c for c in ffprobe if c[-1] == str(video)]) == 1
    assert len(ffprobe) == 2
    assert "-show_format" in ffprobe[0] and "-show_streams" in ffprobe[0]
    # 探测值本身没变：容器/vcodec/acodec/时长都从同一次探测里读出来
    assert asyncio.run(probe.get_video_codec(video)) == "vp9"
    assert asyncio.run(probe.get_audio_codec(video)) == "opus"
    assert asyncio.run(probe.get_duration(video)) == pytest.approx(2.0, abs=0.1)
    assert len(counter.ffprobe_calls()) == 2  # 访问器读 memo，不再起子进程


def test_probe_memo_survives_second_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """换一个全新的 processor 处理同一文件，第二次 0 次 ffprobe。"""
    video = _make_video(tmp_path / "vp9.webm")
    counter = _CallCounter(monkeypatch)
    mpu_a = MediaProcessingUnit(tmp_path / "out", logger=lambda *a, **k: None)
    asyncio.run(mpu_a.process_video(video))
    assert len([c for c in counter.ffprobe_calls() if c[-1] == str(video)]) == 1

    counter.calls.clear()
    mpu_b = MediaProcessingUnit(tmp_path / "out", logger=lambda *a, **k: None)
    asyncio.run(mpu_b.process_video(video))
    # 源文件走 memo 0 次；只有新产物校验探 1 次
    assert [c for c in counter.ffprobe_calls() if c[-1] == str(video)] == []
    assert len(counter.ffprobe_calls()) == 1


def test_probe_memo_invalidates_on_overwrite(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """同一路径的文件被覆写（mtime/size 变了）后，memo 失效，重新探测且读到新值。"""
    video = _make_video(tmp_path / "v.webm", duration=2)
    counter = _CallCounter(monkeypatch)
    assert asyncio.run(probe.get_duration(video)) == pytest.approx(2.0, abs=0.1)
    assert len(counter.ffprobe_calls()) == 1

    _make_video(tmp_path / "other.webm", duration=3)
    (tmp_path / "other.webm").replace(video)  # 同一路径，内容换成 3 秒视频
    assert asyncio.run(probe.get_duration(video)) == pytest.approx(3.0, abs=0.1)
    assert len(counter.ffprobe_calls()) == 2


# --- 2. 超时后杀掉 ffmpeg 子进程 ----------------------------------------------


def test_default_executor_kills_timed_out_process(tmp_path: Path) -> None:
    """_default_executor 超时后子进程必须被杀掉并回收，不能留在后台占 CPU。"""
    pid_file = tmp_path / "sleeper.pid"
    cmd = [
        sys.executable, "-c",
        f"import os, time; open({str(pid_file)!r}, 'w').write(str(os.getpid())); time.sleep(30)",
    ]
    started = time.monotonic()
    rc, _ = asyncio.run(_default_executor(cmd, timeout=2.0))
    elapsed = time.monotonic() - started

    assert rc == -1
    assert elapsed < 10  # 超时后立刻返回，不是等子进程自己跑完
    pid = int(pid_file.read_text())
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)  # 进程已死且已回收（不是僵尸进程）


# --- 3. 硬件编码器探测进程级缓存 ----------------------------------------------


def test_hw_encoder_detected_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """底层探测只跑一次：两次 detect_hw_encoder + 两个全新 VideoProcessor 实例都复用。"""
    calls: list[str] = []

    async def fake_detect() -> str | None:
        calls.append("detect")
        return "h264_nvenc"

    monkeypatch.setattr(probe, "_detect_hw_encoder_uncached", fake_detect)
    assert asyncio.run(probe.detect_hw_encoder()) == "h264_nvenc"
    assert asyncio.run(probe.detect_hw_encoder()) == "h264_nvenc"
    assert asyncio.run(VideoProcessor(Path("/tmp")).get_hw_encoder()) == "h264_nvenc"
    assert asyncio.run(VideoProcessor(Path("/tmp")).get_hw_encoder()) == "h264_nvenc"
    assert calls == ["detect"]

    probe.reset_hw_encoder_cache()
    assert asyncio.run(probe.detect_hw_encoder()) == "h264_nvenc"
    assert calls == ["detect", "detect"]


def test_hw_encoder_none_is_cached_too(monkeypatch: pytest.MonkeyPatch) -> None:
    """探测结果是 None（本机无硬件编码器）也要缓存，否则每次请求都重跑一遍探测。"""
    calls: list[str] = []

    async def fake_detect() -> str | None:
        calls.append("detect")
        return None

    monkeypatch.setattr(probe, "_detect_hw_encoder_uncached", fake_detect)
    assert asyncio.run(probe.detect_hw_encoder()) is None
    assert asyncio.run(probe.detect_hw_encoder()) is None
    assert calls == ["detect"]


def test_hw_encoder_concurrent_first_calls_detect_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """并发首次调用也只探测一次（锁 + 二次检查），不会重复跑 trial 编码。"""
    calls: list[str] = []

    async def fake_detect() -> str | None:
        calls.append("detect")
        await asyncio.sleep(0.05)
        return None

    monkeypatch.setattr(probe, "_detect_hw_encoder_uncached", fake_detect)

    async def scenario() -> list[str | None]:
        return list(await asyncio.gather(*[probe.detect_hw_encoder() for _ in range(5)]))

    assert asyncio.run(scenario()) == [None] * 5
    assert calls == ["detect"]
