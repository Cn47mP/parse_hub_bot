# 步骤 3：转码并发隔离。只测槽位限流与进度可见性，不跑真实长转码；
# 需要 ffmpeg 的小用例一律用 2 秒以内的合成视频，转码本身用假执行器代替。

import asyncio
import subprocess
from pathlib import Path

import pytest

from utils.media_processing_unit import (
    MediaProcessingUnit,
    TranscodeLimiter,
    get_default_limiter,
    transcode_status,
)
from utils.media_transcode_runner import run_transcode


class _Tracker:
    """假执行器：记录同时在跑的转码数峰值，可选延迟，可选失败。"""

    def __init__(self, delay: float = 0.05, rc: int = 0) -> None:
        self.delay = delay
        self.rc = rc
        self.current = 0
        self.peak = 0
        self.calls: list[list[str]] = []

    async def __call__(self, cmd: list[str], timeout: float) -> tuple[int, str]:
        self.calls.append(cmd)
        self.current += 1
        self.peak = max(self.peak, self.current)
        try:
            await asyncio.sleep(self.delay)
            return self.rc, ("fake error" if self.rc else "")
        finally:
            self.current -= 1


def _fake_cmd(name: str = "x.mp4") -> list[str]:
    return ["ffmpeg", "-i", "/tmp/in.mp4", "-c:v", "libx264", "-y", f"/tmp/{name}"]


async def _run_two(limiter: TranscodeLimiter, tracker: _Tracker) -> tuple[bool, bool]:
    return await asyncio.gather(
        run_transcode(_fake_cmd("a.mp4"), 10, logger=lambda *a: None, limiter=limiter, job_name="a.mp4", executor=tracker),
        run_transcode(_fake_cmd("b.mp4"), 10, logger=lambda *a: None, limiter=limiter, job_name="b.mp4", executor=tracker),
    )


def test_one_slot_serializes_transcodes() -> None:
    """1 个槽位：两个并发转码必须串行，峰值并发为 1。"""
    limiter = TranscodeLimiter(max_slots=1)
    tracker = _Tracker(delay=0.05)

    results = asyncio.run(_run_two(limiter, tracker))

    assert results == [True, True]
    assert tracker.peak == 1
    assert limiter.active_count == 0
    assert limiter.waiting_count == 0


def test_two_slots_allow_two_parallel() -> None:
    """2 个槽位：两个并发转码可以并行，峰值并发为 2。"""
    limiter = TranscodeLimiter(max_slots=2)
    tracker = _Tracker(delay=0.05)

    results = asyncio.run(_run_two(limiter, tracker))

    assert results == [True, True]
    assert tracker.peak == 2


def test_limiter_status_reports_active_and_waiting() -> None:
    """进度可见性：status() 在转码进行中报出占用数、在跑任务名与排队数。"""
    limiter = TranscodeLimiter(max_slots=1)
    started = asyncio.Event()
    release = asyncio.Event()

    async def slow(cmd: list[str], timeout: float) -> tuple[int, str]:
        started.set()
        await release.wait()
        return 0, ""

    async def scenario() -> dict:
        first = asyncio.create_task(
            run_transcode(_fake_cmd("a.mp4"), 120, logger=lambda *a: None,
                          limiter=limiter, job_name="long.mp4", executor=slow)
        )
        await started.wait()
        second = asyncio.create_task(
            run_transcode(_fake_cmd("b.mp4"), 120, logger=lambda *a: None,
                          limiter=limiter, job_name="queued.mp4", executor=slow)
        )
        await asyncio.sleep(0.05)  # 让第二个任务进入排队
        snap = limiter.status()
        release.set()
        await asyncio.gather(first, second)
        return snap

    snap = asyncio.run(scenario())

    assert snap["max_slots"] == 1
    assert snap["active"] == 1
    assert snap["waiting"] == 1
    assert snap["jobs"][0]["name"] == "long.mp4"
    assert snap["jobs"][0]["duration"] == 120
    assert limiter.active_count == 0


def test_run_transcode_failure_and_timeout_return_false() -> None:
    """转码失败（非 0 返回码）与超时（执行器返回 -1）都视为失败，不抛异常。"""
    limiter = TranscodeLimiter(max_slots=2)

    failing = _Tracker(rc=1)
    assert asyncio.run(run_transcode(
        _fake_cmd(), 10, logger=lambda *a: None, limiter=limiter, executor=failing)) is False

    async def timeout_exec(cmd: list[str], timeout: float) -> tuple[int, str]:
        return -1, ""

    assert asyncio.run(run_transcode(
        _fake_cmd(), 10, logger=lambda *a: None, limiter=limiter, executor=timeout_exec)) is False


def test_limiter_rejects_zero_slots() -> None:
    with pytest.raises(ValueError, match="max_slots"):
        TranscodeLimiter(max_slots=0)


def test_mpu_instances_share_default_limiter() -> None:
    """所有 MediaProcessingUnit 实例默认共用同一个 limiter，否则限流失效。"""
    a = MediaProcessingUnit("/tmp", logger=lambda *a: None)
    b = MediaProcessingUnit("/tmp", logger=lambda *a: None)

    assert a.transcode_limiter is b.transcode_limiter
    assert a.transcode_limiter is get_default_limiter()
    assert a.transcode_status() == get_default_limiter().status()
    assert transcode_status()["max_slots"] == get_default_limiter().max_slots


def test_services_media_limiter_reserves_one_worker() -> None:
    """生产调用方：转码槽位固定 1（§15.12 分道后视频道并发 2、转码 1）；
    且它就是默认共享 limiter，/admin 面板读到的是同一个。"""
    from services.media import TRANSCODE_LIMITER

    assert TRANSCODE_LIMITER.max_slots == 1
    assert TRANSCODE_LIMITER is get_default_limiter()
    assert transcode_status()["max_slots"] == TRANSCODE_LIMITER.max_slots


# --- 端到端：ensure_h264 走 limiter（2 秒合成视频 + 假转码执行器） ---------


def _make_video(path: Path, *, vcodec: str = "libvpx-vp9") -> Path:
    subprocess.run(
        ["ffmpeg", "-y", "-v", "error", "-f", "lavfi",
         "-i", "testsrc=duration=2:size=320x240:rate=30",
         "-c:v", vcodec, "-pix_fmt", "yuv420p", str(path)],
        check=True, timeout=60,
    )
    return path


def test_ensure_h264_shares_one_slot_across_instances(tmp_path: Path) -> None:
    """两个 MPU 实例并发转码时，共享 limiter 仍把并发压到 1（槽位隔离生效）。"""
    limiter = TranscodeLimiter(max_slots=1)
    tracker = _Tracker(delay=0.05)

    async def fake_transcode(cmd: list[str], timeout: float) -> tuple[int, str]:
        # 模拟一次成功的转码：把输入拷成输出（不跑真实 ffmpeg）。
        src = cmd[cmd.index("-i") + 1]
        out = cmd[cmd.index("-y") + 1]
        subprocess.run(
            ["ffmpeg", "-y", "-v", "error", "-i", src, "-c:v", "libx264",
             "-pix_fmt", "yuv420p", "-movflags", "+faststart", out],
            check=True, timeout=60,
        )
        tracker.current += 1
        tracker.peak = max(tracker.peak, tracker.current)
        try:
            await asyncio.sleep(tracker.delay)
            return 0, ""
        finally:
            tracker.current -= 1

    src_a = _make_video(tmp_path / "a.webm")
    src_b = _make_video(tmp_path / "b.webm")

    async def scenario() -> tuple[Path, Path]:
        mpu_a = MediaProcessingUnit(tmp_path / "out", logger=lambda *a: None,
                                    transcode_limiter=limiter, transcode_executor=fake_transcode)
        mpu_b = MediaProcessingUnit(tmp_path / "out", logger=lambda *a: None,
                                    transcode_limiter=limiter, transcode_executor=fake_transcode)
        return await asyncio.gather(mpu_a.ensure_h264(src_a), mpu_b.ensure_h264(src_b))

    out_a, out_b = asyncio.run(scenario())

    assert tracker.peak == 1
    assert out_a.name.endswith("_h264.mp4") and out_a.exists()
    assert out_b.name.endswith("_h264.mp4") and out_b.exists()


# --- facade 保留全部原有 import 路径 -----------------------------------------


def test_facade_reexports_everything() -> None:
    """步骤 3 拆分后，utils.media_processing_unit 仍导出全部旧名字。"""
    import utils.media_processing_unit as mpu_mod

    for name in ("FFMPEG", "FFPROBE", "_safe_float", "MediaProcessResult",
                 "MediaProcessingUnit", "TranscodeLimiter", "get_default_limiter",
                 "transcode_status"):
        assert hasattr(mpu_mod, name), name
    for name in ("TG_MAX_VIDEO_SIZE", "get_video_codec", "get_audio_codec",
                 "is_faststart", "get_container", "get_duration",
                 "get_media_type_by_mime", "detect_hw_encoder",
                 "has_hw_encoder", "process", "process_image", "process_video",
                 "remux_to_mp4", "ensure_h264", "split_video",
                 "_build_sw_transcode_cmd", "_build_hw_transcode_cmd",
                 "_run_transcode", "_finalize_video", "_exceeds_skip_threshold"):
        assert hasattr(MediaProcessingUnit, name), name
