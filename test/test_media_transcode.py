# 对应计划「媒体处理臃肿且堵队列」一节：utils/media_processing_unit.py 的
# 转码决策与命令构造。只测决策和命令构造，不跑真实长转码；
# 需要 ffmpeg 的小用例一律用 2 秒以内的合成视频。
# 步骤 3 拆分探测/策略/执行时，这些测试就是策略的行为契约。

import asyncio
import json
import subprocess
from pathlib import Path

import pytest
from PIL import Image

from utils.media_processing_unit import MediaProcessingUnit, _safe_float


def _ffmpeg(*args: str, timeout: int = 60) -> None:
    subprocess.run(["ffmpeg", "-y", "-v", "error", *args], check=True, timeout=timeout)


def _make_video(
    path: Path,
    *,
    duration: int = 2,
    vcodec: str = "libx264",
    acodec: str | None = "aac",
    faststart: bool = False,
    size: str = "320x240",
    container: str = "mp4",
) -> Path:
    cmd = [
        "-f", "lavfi", "-i", f"testsrc=duration={duration}:size={size}:rate=30",
    ]
    if acodec:
        cmd += ["-f", "lavfi", "-i", f"sine=frequency=440:duration={duration}"]
    cmd += ["-c:v", vcodec, "-pix_fmt", "yuv420p"]
    if acodec:
        cmd += ["-c:a", acodec, "-shortest"]
    if faststart:
        cmd += ["-movflags", "+faststart"]
    cmd += [str(path)]
    _ffmpeg(*cmd)
    return path


def _probe(path: Path, *entries: str) -> dict:
    out = subprocess.run(
        ["ffprobe", "-v", "error", "-show_entries", ",".join(entries), "-of", "json", str(path)],
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    return json.loads(out.stdout)


def _mpu(tmp_path: Path, **kwargs) -> MediaProcessingUnit:
    return MediaProcessingUnit(tmp_path / "out", **kwargs)


# --- 纯决策：转码命令构造 ---------------------------------------------------


@pytest.mark.parametrize(
    "duration,height,has_audio,preset,crf,scale",
    [
        (10, 1080, True, "fast", "18", False),  # <=30s：preset 封顶 fast，CRF 18
        (30, 1080, True, "fast", "18", False),  # 边界 30s 仍 CRF 18 档
        (31, 1080, True, "fast", "20", False),  # medium 档同样封顶 fast
        (60, 1080, False, "fast", "20", False),
        (61, 1080, True, "fast", "23", False),
        (600, 1080, True, "fast", "23", False),  # 边界 600s 仍 fast
        (601, 1080, True, "veryfast", "26", False),
        (1800, 1080, True, "veryfast", "26", False),  # 边界 1800s 仍 veryfast
        (1801, 1080, True, "ultrafast", "28", True),  # >1800s 且 >720p：降到 720p
        (1801, 480, True, "ultrafast", "28", False),  # 已是低分辨率：不缩放
        (10, 2160, True, "fast", "18", False),  # >1080 高同样封顶
        (45, 1920, True, "fast", "20", False),
        (10, 720, True, "fast", "18", False),  # 720 高封顶（实测同意）
        (10, 480, True, "slow", "18", False),  # 720 以下没测过，保持 slow
        (45, 480, True, "medium", "20", False),
    ],
)
def test_sw_transcode_tiers(duration, height, has_audio, preset, crf, scale) -> None:
    """duration 分层选 preset/CRF：短片保画质、长片保速度；超长才降分辨率。"""
    mpu = MediaProcessingUnit("/tmp", logger=lambda *a, **k: None)
    cmd = mpu._build_sw_transcode_cmd(Path("/tmp/in.mp4"), Path("/tmp/out.mp4"), duration, height, has_audio)

    assert cmd[cmd.index("-preset") + 1] == preset
    assert cmd[cmd.index("-crf") + 1] == crf
    assert cmd[cmd.index("-c:v") + 1] == "libx264"
    assert "-movflags" in cmd and cmd[cmd.index("-movflags") + 1] == "+faststart"
    assert "-pix_fmt" in cmd and cmd[cmd.index("-pix_fmt") + 1] == "yuv420p"
    if scale:
        assert cmd[cmd.index("-vf") + 1] == "scale=-2:720"
    else:
        # 不降分辨率时仍偶数化（奇数尺寸 yuv420p 转码必失败）
        assert cmd[cmd.index("-vf") + 1] == "scale=trunc(iw/2)*2:trunc(ih/2)*2"
    if has_audio:
        assert "-c:a" in cmd and cmd[cmd.index("-c:a") + 1] == "aac"
    else:
        assert "-c:a" not in cmd


@pytest.mark.parametrize(
    "duration,encoder,expected_args,forbidden",
    [
        # nvenc: -preset p5/p4 -rc vbr -cq 23/26（无 -crf）
        (100, "h264_nvenc", {"-preset": "p5", "-rc": "vbr", "-cq": "23"}, ["-crf"]),
        (601, "h264_nvenc", {"-preset": "p4", "-rc": "vbr", "-cq": "26"}, ["-crf"]),
        # qsv: -preset fast -global_quality 23/26（无 p5/crf）
        (100, "h264_qsv", {"-preset": "fast", "-global_quality": "23"}, ["-crf", "-cq"]),
        (601, "h264_qsv", {"-preset": "fast", "-global_quality": "26"}, ["-crf", "-cq"]),
        # videotoolbox: -q:v 55/45（越大越好；无 preset/crf）
        (100, "h264_videotoolbox", {"-q:v": "55"}, ["-preset", "-crf", "-cq"]),
        (601, "h264_videotoolbox", {"-q:v": "45"}, ["-preset", "-crf", "-cq"]),
    ],
)
def test_hw_transcode_cmd(duration, encoder, expected_args, forbidden) -> None:
    mpu = MediaProcessingUnit("/tmp", logger=lambda *a, **k: None)
    cmd = mpu._build_hw_transcode_cmd(Path("/tmp/in.mp4"), Path("/tmp/out.mp4"), duration, 1080, encoder, True)

    assert cmd[cmd.index("-c:v") + 1] == encoder
    for flag, value in expected_args.items():
        assert cmd[cmd.index(flag) + 1] == value
    for flag in forbidden:
        assert flag not in cmd


@pytest.mark.parametrize(
    "value,expected",
    [(None, None), ("", None), ("N/A", None), ("12.5", 12.5), (" 3 ", 3.0), ("0", 0.0)],
)
def test_safe_float(value, expected) -> None:
    """ffprobe 的 'N/A' 等非数值不能崩掉整条处理链。"""
    result = _safe_float(value)
    if expected is None:
        assert result is None
    else:
        assert result == expected


# --- 探测 -------------------------------------------------------------------


def test_is_faststart(tmp_path: Path) -> None:
    fast = _make_video(tmp_path / "fast.mp4", faststart=True)
    slow = _make_video(tmp_path / "slow.mp4", faststart=False)
    text = tmp_path / "x.txt"
    text.write_text("not a video")

    assert MediaProcessingUnit.is_faststart(fast) is True
    assert MediaProcessingUnit.is_faststart(slow) is False
    assert MediaProcessingUnit.is_faststart(text) is False
    assert MediaProcessingUnit.is_faststart(tmp_path / "missing.mp4") is False


def test_probe_codecs_and_duration(tmp_path: Path) -> None:
    video = _make_video(tmp_path / "v.mp4", faststart=True)

    assert asyncio.run(MediaProcessingUnit.get_video_codec(video)) == "h264"
    assert asyncio.run(MediaProcessingUnit.get_audio_codec(video)) == "aac"
    assert asyncio.run(MediaProcessingUnit.get_container(video)) == "mov,mp4,m4a,3gp,3g2,mj2"
    assert asyncio.run(MediaProcessingUnit.get_duration(video)) == pytest.approx(2.0, abs=0.1)


def test_get_duration_na_falls_back_to_zero(tmp_path: Path) -> None:
    """单帧 JPEG 伪装成 .mov：容器与流时长都是 'N/A'，回退到 0.0 而不是抛异常。"""
    fake_mov = tmp_path / "still.mov"
    Image.new("RGB", (640, 480), "red").save(fake_mov, "JPEG")

    assert asyncio.run(MediaProcessingUnit.get_duration(fake_mov)) == 0.0


def test_get_media_type_by_mime(tmp_path: Path) -> None:
    video = _make_video(tmp_path / "v.mp4")
    unknown_video = tmp_path / "v.unknown_video"
    unknown_video.write_bytes(video.read_bytes())
    garbage = tmp_path / "g.unknown_video"
    garbage.write_bytes(b"not a video at all")

    async def check() -> tuple:
        return (
            await MediaProcessingUnit.get_media_type_by_mime(tmp_path / "a.jpg"),
            await MediaProcessingUnit.get_media_type_by_mime(video),
            await MediaProcessingUnit.get_media_type_by_mime(tmp_path / "a.mp3"),
            await MediaProcessingUnit.get_media_type_by_mime(unknown_video),
            await MediaProcessingUnit.get_media_type_by_mime(garbage),
        )

    assert asyncio.run(check()) == ("image", "video", "audio", "video", "unknown")


# --- process() 入口决策 -------------------------------------------------------


def test_process_jpeg_disguised_as_mov(tmp_path: Path) -> None:
    """e16fafa 修复：扩展名是 .mov 但内容是单帧 JPEG（微博实况静态部分），
    ffprobe 报 jpeg_pipe，按图片处理并改名 .jpg，否则 Telegram 报 PHOTO_EXT_INVALID。"""
    fake_mov = tmp_path / "still.mov"
    Image.new("RGB", (640, 480), "red").save(fake_mov, "JPEG")

    assert asyncio.run(MediaProcessingUnit.get_container(fake_mov)) == "jpeg_pipe"
    result = asyncio.run(_mpu(tmp_path).process(fake_mov))

    assert len(result.output_paths) == 1
    assert result.output_paths[0].suffix == ".jpg"
    assert result.output_paths[0].exists()


def test_process_audio_passthrough(tmp_path: Path) -> None:
    audio = tmp_path / "a.m4a"
    audio.touch()
    result = asyncio.run(_mpu(tmp_path).process(audio))
    assert result.output_paths == [audio]


def test_process_image_gif_passthrough(tmp_path: Path) -> None:
    gif = tmp_path / "a.gif"
    Image.new("RGB", (100, 100), "green").save(gif, "GIF")
    result = asyncio.run(_mpu(tmp_path).process(gif))
    assert result.output_paths == [gif]


def test_process_image_rgba_converts_to_jpg(tmp_path: Path) -> None:
    rgba = tmp_path / "a.png"
    Image.new("RGBA", (100, 100), (255, 0, 0, 128)).save(rgba, "PNG")
    result = asyncio.run(_mpu(tmp_path).process(rgba))

    assert len(result.output_paths) == 1
    assert result.output_paths[0].suffix == ".jpg"


def test_process_image_long_vertical_splits(tmp_path: Path) -> None:
    """竖长图（宽高比 >5）按段切分，每段有 overlap；Telegram 单图比例上限 20:1。"""
    tall = tmp_path / "tall.jpg"
    Image.new("RGB", (300, 2000), "blue").save(tall, "JPEG")
    mpu = MediaProcessingUnit(tmp_path / "out", segment_height=500, logger=lambda *a, **k: None)
    result = asyncio.run(mpu.process(tall))

    assert len(result.output_paths) == 4
    assert all(p.exists() for p in result.output_paths)


def test_process_image_normal_ratio_unchanged(tmp_path: Path) -> None:
    img = tmp_path / "n.jpg"
    Image.new("RGB", (800, 600), "blue").save(img, "JPEG")
    result = asyncio.run(_mpu(tmp_path).process(img))
    assert result.output_paths == [img]


# --- process_video 决策 -------------------------------------------------------


def test_process_video_faststart_h264_passthrough(tmp_path: Path) -> None:
    """h264+AAC+mp4+faststart 全满足：原样直通，不产生新文件。"""
    video = _make_video(tmp_path / "v.mp4", faststart=True)
    result = asyncio.run(_mpu(tmp_path).process_video(video))
    assert result.output_paths == [video]


def test_process_video_no_faststart_remuxes(tmp_path: Path) -> None:
    """已是 h264 但非 faststart：remux 换壳（视频 copy），产物带 faststart。"""
    video = _make_video(tmp_path / "v.mp4", faststart=False)
    result = asyncio.run(_mpu(tmp_path).process_video(video))

    assert len(result.output_paths) == 1
    out = result.output_paths[0]
    assert out.name.endswith("_remux.mp4")
    assert MediaProcessingUnit.is_faststart(out) is True
    assert asyncio.run(MediaProcessingUnit.get_video_codec(out)) == "h264"


def test_process_video_incompatible_audio_remuxes_to_aac(tmp_path: Path) -> None:
    """h264 但音频是 opus（mp4 不兼容）：remux 时音频转 aac，视频仍 copy。"""
    src = tmp_path / "v.mkv"
    _make_video(src, acodec="libopus", container="mkv")
    result = asyncio.run(_mpu(tmp_path).process_video(src))

    assert len(result.output_paths) == 1
    out = result.output_paths[0]
    assert out.suffix == ".mp4"
    assert asyncio.run(MediaProcessingUnit.get_video_codec(out)) == "h264"
    assert asyncio.run(MediaProcessingUnit.get_audio_codec(out)) == "aac"


def test_process_video_non_h264_transcodes(tmp_path: Path) -> None:
    """非 H.264（vp9）：走软件转码，产物为 h264+faststart mp4。"""
    src = tmp_path / "v.webm"
    _make_video(src, vcodec="libvpx-vp9", acodec=None, container="webm")
    result = asyncio.run(_mpu(tmp_path).process_video(src))

    assert len(result.output_paths) == 1
    out = result.output_paths[0]
    assert out.name.endswith("_h264.mp4")
    assert asyncio.run(MediaProcessingUnit.get_video_codec(out)) == "h264"
    assert MediaProcessingUnit.is_faststart(out) is True


def test_process_video_unknown_codec_raises(tmp_path: Path) -> None:
    """未知编码（ByteVC2/bvc2）：抛错走重试，不静默发送只有音频的原文件。"""
    src = _make_video(tmp_path / "v.mp4")
    # 把 avc1 codec tag 改成 bvc2，模拟抖音 ByteVC2 流：
    # ffprobe 无 codec_name、tag=bvc2，ffmpeg 无解码器。
    patched = tmp_path / "bvc2.mp4"
    patched.write_bytes(src.read_bytes().replace(b"avc1", b"bvc2"))
    with pytest.raises(ValueError, match="无法解码"):
        asyncio.run(_mpu(tmp_path).process_video(patched))


def test_process_video_transcode_skipped_when_off(tmp_path: Path) -> None:
    """autoplay_safe_transcode=False：退回旧行为，只 remux 换壳，不转码。"""
    video = _make_video(tmp_path / "v.mp4", faststart=False)
    mpu = _mpu(tmp_path, autoplay_safe_transcode=False)
    result = asyncio.run(mpu.process_video(video))

    # mp4 容器：旧行为下直接返回原文件，不 remux 也不转码。
    assert result.output_paths == [video]


def test_process_video_skip_threshold_without_hw(tmp_path: Path) -> None:
    """无硬件编码且超阈值（时长/体积）：跳过转码直发原文件，避免堵死队列。"""
    src = tmp_path / "v.webm"
    _make_video(src, vcodec="libvpx-vp9", acodec=None, container="webm")
    mpu = _mpu(tmp_path, skip_max_duration=1, skip_max_size=1024)

    assert asyncio.run(mpu.has_hw_encoder()) is False  # 本机无可用硬件编码器
    result = asyncio.run(mpu.process_video(src))
    assert result.output_paths == [src]


def test_remux_failure_raises(tmp_path: Path) -> None:
    """remux 失败（损坏文件）抛异常，不静默产出坏文件。"""
    broken = tmp_path / "broken.mp4"
    broken.write_bytes(b"not a video at all")
    with pytest.raises(RuntimeError, match="remux to mp4 failed"):
        asyncio.run(_mpu(tmp_path).remux_to_mp4(broken))


def test_exceeds_skip_threshold(tmp_path: Path) -> None:
    video = _make_video(tmp_path / "v.mp4")
    mpu = _mpu(tmp_path, skip_max_duration=1, skip_max_size=1024)

    assert asyncio.run(mpu._exceeds_skip_threshold(video)) is True  # 时长 2s > 1s
    mpu2 = _mpu(tmp_path, skip_max_duration=600, skip_max_size=10**9)
    assert asyncio.run(mpu2._exceeds_skip_threshold(video)) is False


def test_finalize_video_splits_over_limit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """超过 TG 2000MB 上限的视频会被分割；用缩小的上限触发同一分支。"""
    # 带周期关键帧的视频：单 GOP 时 -c copy 每段都从 0 号 keyframe 开始，
    # 产物必然超限（真实视频 GOP 2-10s）。
    video = tmp_path / "v.mp4"
    _ffmpeg(
        "-f", "lavfi", "-i", "testsrc=duration=6:size=320x240:rate=30",
        "-f", "lavfi", "-i", "sine=frequency=440:duration=6",
        "-c:v", "libx264", "-pix_fmt", "yuv420p", "-g", "30",
        "-c:a", "aac", "-shortest", "-movflags", "+faststart", str(video),
    )
    # 上限须现实：1000 字节连 moov+首 keyframe 都装不下，产物校验会抛错；
    # 用源文件一半触发真分割。
    limit = video.stat().st_size // 2
    monkeypatch.setattr(MediaProcessingUnit, "TG_MAX_VIDEO_SIZE", limit)
    result = asyncio.run(_mpu(tmp_path)._finalize_video(video))

    assert len(result.output_paths) >= 1
    assert all(p.exists() and p.stat().st_size <= limit for p in result.output_paths)
    assert result.temp_dir is not None


class _HangingProc:
    """wait() 永远不返回的假 ffmpeg 子进程（模拟挂住），kill() 后才放行。"""

    def __init__(self) -> None:
        self.killed = False
        self.returncode = None
        self.stdout = None
        self.stderr = None
        self._killed = asyncio.Event()

    async def wait(self) -> int:
        await self._killed.wait()
        self.returncode = -9
        return -9

    async def communicate(self):
        await self.wait()
        return b"", b""

    def kill(self) -> None:
        self.killed = True
        self._killed.set()


def test_split_video_timeout_kills_hanging_ffmpeg(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """ffmpeg 挂住时 split_video 在 segment_timeout 后杀掉子进程并抛异常，不挂死 worker。

    只拦截分割的 ffmpeg 命令（带 -fs）；ffprobe 探测仍走真实子进程。
    外层 wait_for(10s) 保证：即使超时逻辑失效，测试本身也不会挂死。
    """
    video = _make_video(tmp_path / "v.mp4", duration=2, faststart=True)
    proc = _HangingProc()
    real_create = asyncio.create_subprocess_exec

    async def _fake_create(*args: str, **kwargs):
        if "-fs" in args:
            return proc
        return await real_create(*args, **kwargs)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", _fake_create)

    async def _run() -> None:
        with pytest.raises(RuntimeError, match="split video timed out"):
            await _mpu(tmp_path).split_video(video, tmp_path / "out", segment_timeout=0.2)

    asyncio.run(asyncio.wait_for(_run(), timeout=10))
    assert proc.killed is True


def test_split_video_normal_still_works(tmp_path: Path) -> None:
    """正常分割不受超时包装影响：直接调 split_video，产物存在且时长与源一致。"""
    video = _make_video(tmp_path / "v.mp4", duration=6, faststart=True)
    paths, split_dir = asyncio.run(_mpu(tmp_path).split_video(video, tmp_path / "out"))

    assert len(paths) >= 1
    assert all(p.exists() and p.stat().st_size > 0 for p in paths)
    # split_dir 唯一化（uuid 后缀，批次 D #1/#6）
    assert split_dir.parent == tmp_path / "out"
    assert split_dir.name.startswith("v_split_")
    assert asyncio.run(MediaProcessingUnit.get_duration(paths[0])) == pytest.approx(6.0, abs=0.2)
