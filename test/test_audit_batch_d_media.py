# 批次 D【媒体核心簇】审计修复测试：split/唯一命名/HW 参数/产物校验/
# 直通判定/stderr 参数/图片/拆帧/faststart/内容嗅探/填充公式/limiter/probe memo。

import asyncio
import json
import shutil
import struct
import subprocess
from pathlib import Path

import pytest
from PIL import Image

import utils.media_image as media_image
import utils.media_probe as probe
import utils.media_transcode_runner as runner
import utils.media_video as media_video
from utils.media_image import ImageProcessor
from utils.media_probe import ProbeResult, _parse_probe_json, _safe_float, audio_can_copy
from utils.media_processing_unit import MediaProcessingUnit
from utils.media_transcode_runner import TranscodeLimiter, reserve_unique_output, run_transcode
from utils.media_transcode_strategy import build_hw_transcode_cmd, build_sw_transcode_cmd
from utils.media_video import VideoProcessor


def _ffmpeg(*args: str, timeout: int = 60) -> None:
    subprocess.run(["ffmpeg", "-y", "-v", "error", *args], check=True, timeout=timeout)


def _make_video(path: Path, *, duration: float = 2, vcodec: str = "libx264",
                acodec: str | None = "aac", faststart: bool = True,
                size: str = "320x240", rate: int = 30, extra: list[str] | None = None) -> Path:
    cmd = ["-f", "lavfi", "-i", f"testsrc=duration={duration}:size={size}:rate={rate}"]
    if acodec:
        cmd += ["-f", "lavfi", "-i", f"sine=frequency=440:duration={duration}"]
    cmd += ["-c:v", vcodec, "-pix_fmt", "yuv420p", *(extra or [])]
    if acodec:
        cmd += ["-c:a", acodec, "-shortest"]
    if faststart:
        cmd += ["-movflags", "+faststart"]
    cmd += [str(path)]
    _ffmpeg(*cmd)
    return path


@pytest.fixture(autouse=True)
def _clean_probe_cache():
    probe.clear_probe_cache()
    yield
    probe.clear_probe_cache()


# --- #8 _safe_float / probe 解析 -------------------------------------------


@pytest.mark.parametrize("value", ["inf", "-inf", "nan", "-1", "-0.5", "N/A", "", None])
def test_safe_float_rejects_non_finite_and_negative(value) -> None:
    assert _safe_float(value) is None


def test_probe_parse_attached_pic_and_fallbacks() -> None:
    raw = json.dumps({
        "format": {"format_name": "mp3", "duration": "N/A"},
        "streams": [
            {"codec_type": "video", "codec_name": "mjpeg", "width": 500, "height": 500,
             "disposition": {"attached_pic": 1}},
            {"codec_type": "audio", "codec_name": "mp3", "channels": 2, "duration": "12.5"},
        ],
    })
    result = _parse_probe_json(raw)
    assert result.has_video is False  # 封面不当主视频
    assert result.audio_codec == "mp3"
    assert result.duration == 12.5  # 时长回退音频流
    assert result.raw == ""  # 不存原文


def test_probe_parse_video_fields_and_fps_fallback() -> None:
    raw = json.dumps({
        "format": {"format_name": "mov,mp4", "duration": "10"},
        "streams": [
            {"codec_type": "video", "codec_name": "h264", "profile": "High 10",
             "pix_fmt": "yuv420p10le", "width": 1920, "height": 1080,
             "avg_frame_rate": "0/0", "r_frame_rate": "30000/1001",
             "nb_frames": "300", "start_time": "-0.5", "duration": "10",
             "disposition": {"attached_pic": 0}},
        ],
    })
    result = _parse_probe_json(raw)
    assert result.video_profile == "High 10"
    assert result.video_pix_fmt == "yuv420p10le"
    assert result.video_nb_frames == 300
    assert result.video_start_time == -0.5
    assert result.video_fps == pytest.approx(29.97, abs=0.01)  # avg=0 回退 r_frame_rate


# --- #9 audio_can_copy 白名单 -----------------------------------------------


@pytest.mark.parametrize(
    "codec,profile,channels,expected",
    [
        ("aac", "LC", 2, True),
        ("mp3", "", 2, True),  # 2026-12-25 用户改定：只按自己客户端
        ("mp3", "", 1, True),
        ("mp3", "", 6, False),
        ("aac", "HE-AAC", 2, False),
        ("opus", "", 2, False),
    ],
)
def test_audio_can_copy_whitelist(codec, profile, channels, expected) -> None:
    assert audio_can_copy(ProbeResult(audio_codec=codec, audio_profile=profile,
                                      audio_channels=channels)) is expected


@pytest.mark.parametrize(
    "channels,bit_rate,expected",
    [
        (2, 320_000, ["-c:a", "aac", "-ac", "2", "-b:a", "256k"]),
        (2, 128_000, ["-c:a", "aac", "-ac", "2", "-b:a", "128k"]),
        (2, 32_000, ["-c:a", "aac", "-ac", "2", "-b:a", "64k"]),
        (2, 0, ["-c:a", "aac", "-ac", "2", "-b:a", "192k"]),
        (1, 64_000, ["-c:a", "aac", "-ac", "1", "-b:a", "64k"]),
        (1, 0, ["-c:a", "aac", "-ac", "1", "-b:a", "96k"]),
        (6, 640_000, ["-c:a", "aac", "-ac", "2", "-b:a", "256k"]),
    ],
)
def test_audio_reencode_args_adaptive(channels, bit_rate, expected) -> None:
    from utils.media_probe import audio_reencode_args

    probe_result = ProbeResult(audio_codec="opus", audio_channels=channels, audio_bit_rate=bit_rate)
    assert audio_reencode_args(probe_result) == expected


# --- #7/#9/#10 命令构造 ------------------------------------------------------


def test_transcode_cmds_map_nostdin_audio_reencode() -> None:
    sw = build_sw_transcode_cmd(Path("in.mkv"), Path("out.mp4"), 10, 720, True)
    assert "-nostdin" in sw and "-nostats" in sw
    assert sw[sw.index("-map") + 1] == "0:V:0"
    assert "0:a:0?" in sw
    assert sw[sw.index("-c:a"):sw.index("-c:a") + 6] == ["-c:a", "aac", "-ac", "2", "-b:a", "192k"]
    hw = build_hw_transcode_cmd(Path("in.mkv"), Path("out.mp4"), 10, 720, "h264_qsv", True,
                                audio_copy=True)
    assert "-nostdin" in hw and "-nostats" in hw
    assert hw[hw.index("-c:a") + 1] == "copy"
    assert "-crf" not in hw and "p5" not in hw


@pytest.mark.skipif(shutil.which("ffmpeg") is None, reason="需要 ffmpeg")
def test_transcode_skips_attached_pic_cover_track(tmp_path) -> None:
    # C5: 封面轨在前时 0:v:0 会选静态图，0:V:0 选真视频轨
    cover = tmp_path / "cover.jpg"
    Image.new("RGB", (500, 500), "red").save(cover)
    src = tmp_path / "in.mp4"
    _ffmpeg(
        "-i", str(cover),
        "-f", "lavfi", "-i", "testsrc=duration=2:size=320x240:rate=30",
        "-f", "lavfi", "-i", "sine=frequency=440:duration=2",
        "-map", "0:v", "-map", "1:v", "-map", "2:a",
        "-c:v:0", "mjpeg", "-disposition:v:0", "attached_pic",
        "-c:v:1", "libx264", "-pix_fmt", "yuv420p", "-c:a", "aac",
        str(src),
    )
    out = tmp_path / "out.mp4"
    subprocess.run(build_sw_transcode_cmd(src, out, 2, 240, True),
                   check=True, capture_output=True, timeout=120)
    result = asyncio.run(probe.probe_file(out))
    assert result.has_video
    assert (result.video_width, result.video_height) == (320, 240)
    assert result.duration > 1


def test_encoder_trial_uses_real_quality_args(monkeypatch) -> None:
    captured: list[list[str]] = []

    async def fake_run(cmd, timeout=None, stdout=None, stderr=None):
        captured.append(list(cmd))
        return 0, b"", b""

    monkeypatch.setattr(probe, "run_subprocess", fake_run)

    async def main():
        for enc in ("h264_nvenc", "h264_qsv", "h264_videotoolbox"):
            assert await probe._encoder_really_works(enc) is True

    asyncio.run(main())
    nvenc, qsv, vt = captured
    assert nvenc[nvenc.index("-preset") + 1] == "p5"
    assert nvenc[nvenc.index("-cq") + 1] == "23" and "-crf" not in nvenc
    assert qsv[qsv.index("-global_quality") + 1] == "23" and "-crf" not in qsv
    assert vt[vt.index("-q:v") + 1] == "55" and "-preset" not in vt
    assert all("-nostdin" in c and "-nostats" in c for c in captured)


# --- #13 is_faststart largesize ---------------------------------------------


def _box(box_type: bytes, payload: bytes = b"", *, largesize: bool = False,
         size_override: int | None = None) -> bytes:
    if largesize:
        return struct.pack(">I", 1) + box_type + struct.pack(">Q", 16 + len(payload)) + payload
    size = size_override if size_override is not None else 8 + len(payload)
    return struct.pack(">I", size) + box_type + payload


def test_is_faststart_largesize_and_size0(tmp_path: Path) -> None:
    ftyp = _box(b"ftyp", b"isom" + b"\x00" * 8)
    fast = tmp_path / "fast.mp4"
    fast.write_bytes(ftyp + _box(b"moov", b"\x00" * 16, largesize=True) + _box(b"mdat", b"\x00" * 32))
    assert probe.is_faststart(fast) is True

    slow = tmp_path / "slow.mp4"
    slow.write_bytes(ftyp + _box(b"mdat", b"\x00" * 32, largesize=True) + _box(b"moov", b"\x00" * 16))
    assert probe.is_faststart(slow) is False

    size0_moov = tmp_path / "size0.mp4"
    size0_moov.write_bytes(ftyp + struct.pack(">I", 0) + b"moov" + b"\x00" * 16)
    assert probe.is_faststart(size0_moov) is True

    bad = tmp_path / "bad.mp4"
    bad.write_bytes(ftyp + _box(b"free", b"", size_override=4) + _box(b"moov"))
    assert probe.is_faststart(bad) is False  # size<header 不判 moov


# --- #14 内容嗅探 -------------------------------------------------------------


def test_media_type_by_content_not_extension(tmp_path: Path) -> None:
    video = _make_video(tmp_path / "v.mp4")
    jpg_video = tmp_path / "fake.jpg"
    shutil.copyfile(video, jpg_video)
    mp3_video = tmp_path / "fake.mp3"
    shutil.copyfile(video, mp3_video)
    png_noext = tmp_path / "image_noext"
    Image.new("RGB", (50, 50), "red").save(png_noext, "PNG")
    mov_jpeg = tmp_path / "still.mov"
    Image.new("RGB", (50, 50), "red").save(mov_jpeg, "JPEG")
    garbage_mp3 = tmp_path / "g.mp3"
    garbage_mp3.write_bytes(b"not media at all")

    async def main():
        return (
            await probe.get_media_type_by_mime(jpg_video),
            await probe.get_media_type_by_mime(mp3_video),
            await probe.get_media_type_by_mime(png_noext),
            await probe.get_media_type_by_mime(mov_jpeg),
            await probe.get_media_type_by_mime(garbage_mp3),  # probe 空回退 mime
        )

    assert asyncio.run(main()) == ("video", "video", "image", "image", "audio")


def test_media_type_mp3_with_cover_is_audio(tmp_path: Path) -> None:
    cover = tmp_path / "cover.jpg"
    Image.new("RGB", (100, 100), "blue").save(cover, "JPEG")
    mp3 = tmp_path / "song.mp3"
    _ffmpeg("-f", "lavfi", "-i", "sine=frequency=440:duration=1", "-i", str(cover),
            "-map", "0:a", "-map", "1:v", "-c:a", "libmp3lame", "-c:v", "mjpeg",
            "-disposition:v", "attached_pic", str(mp3))
    result = asyncio.run(probe.probe_file(mp3))
    assert result.has_video is False
    assert asyncio.run(probe.get_media_type_by_mime(mp3)) == "audio"


def test_process_canonicalizes_static_image_extension(tmp_path: Path) -> None:
    # PNG 内容装 .jpg：复制成 .png 再处理（按 codec 规范扩展名）
    fake_jpg = tmp_path / "img.jpg"
    Image.new("RGB", (80, 60), "green").save(fake_jpg, "PNG")
    mpu = MediaProcessingUnit(tmp_path / "out", logger=lambda *a, **k: None)
    result = asyncio.run(mpu.process(fake_jpg))
    assert result.output_paths[0].suffix == ".png"
    assert result.output_paths[0].exists()


# --- #19 probe memo -----------------------------------------------------------


def test_probe_memo_concurrent_single_probe_and_copy(tmp_path: Path, monkeypatch) -> None:
    f = tmp_path / "v.mp4"
    f.write_bytes(b"x" * 100)
    calls = 0

    async def fake_run_cmd(*cmd, timeout=30):
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.05)
        return json.dumps({"format": {"format_name": "mov,mp4", "duration": "2"},
                           "streams": []})

    monkeypatch.setattr(probe, "run_cmd", fake_run_cmd)

    async def main():
        results = await asyncio.gather(*[probe.probe_file(f) for _ in range(5)])
        results[0].format_name = "mutated"
        again = await probe.probe_file(f)
        return again

    again = asyncio.run(main())
    assert calls == 1  # per-key 锁防并发重复探
    assert again.format_name == "mov,mp4"  # 返回拷贝，改动不毒化 memo


def test_probe_memo_not_cached_when_file_changes_during_probe(tmp_path: Path, monkeypatch) -> None:
    f = tmp_path / "v.mp4"
    f.write_bytes(b"x" * 100)
    calls = 0

    async def fake_run_cmd(*cmd, timeout=30):
        nonlocal calls
        calls += 1
        if calls == 1:
            f.write_bytes(b"y" * 200)  # 探测期间文件被改写（半成品）
        return json.dumps({"format": {"format_name": "mov,mp4", "duration": "2"},
                           "streams": []})

    monkeypatch.setattr(probe, "run_cmd", fake_run_cmd)

    async def main():
        await probe.probe_file(f)
        await probe.probe_file(f)

    asyncio.run(main())
    assert calls == 2  # 复查 size/mtime 变了不缓存，第二次重探


def test_get_container_error_has_no_raw(tmp_path: Path, monkeypatch) -> None:
    async def fake_probe(path):
        return ProbeResult(raw="SECRET_RAW_FFPROBE_OUTPUT")

    monkeypatch.setattr(probe, "probe_file", fake_probe)
    with pytest.raises(ValueError) as excinfo:
        asyncio.run(probe.get_container(tmp_path / "v.mp4"))
    assert "SECRET_RAW" not in str(excinfo.value)


# --- #6 唯一命名 ---------------------------------------------------------------


def test_reserve_unique_output_same_stem(tmp_path: Path) -> None:
    a = reserve_unique_output(tmp_path, "v", "_h264", ".mp4")
    b = reserve_unique_output(tmp_path, "v", "_h264", ".mp4")
    assert a.name == "v_h264.mp4"
    assert b.name != a.name and b.name.endswith("_h264.mp4")
    assert a.exists() and b.exists()


def test_img2jpg_unique_names(tmp_path: Path) -> None:
    src = tmp_path / "a.webp"
    Image.new("RGB", (60, 40), "red").save(src, "WEBP")
    proc = ImageProcessor(tmp_path / "out", logger=lambda *a: None)
    (tmp_path / "out").mkdir()

    async def main():
        return await proc._img2jpg(src), await proc._img2jpg(src)

    first, second = asyncio.run(main())
    assert first != second
    assert first.name.endswith("_img2jpg.jpg") and second.name.endswith("_img2jpg.jpg")


def test_img2jpg_ffmpeg_fallback_checks_rc_and_deletes_stale(tmp_path: Path, monkeypatch) -> None:
    src = tmp_path / "a.jpg"
    Image.new("RGB", (60, 40), "red").save(src, "JPEG")
    proc = ImageProcessor(tmp_path / "out", logger=lambda *a: None)
    (tmp_path / "out").mkdir()

    def broken_sync(file_path, output, max_side=None):
        output.write_bytes(b"stale garbage")
        raise OSError("PIL boom")

    monkeypatch.setattr(proc, "_img2jpg_sync", broken_sync)
    out = asyncio.run(proc._img2jpg(src))
    with Image.open(out) as img:
        img.load()  # ffmpeg 兜底产物可 load，旧垃圾已被覆盖/删除
        assert img.format == "JPEG"

    garbage = tmp_path / "g.jpg"
    garbage.write_bytes(b"not an image")
    with pytest.raises(RuntimeError):
        asyncio.run(proc._img2jpg(garbage))
    # 失败不留产物（只有上面成功的那一个）
    assert len(list((tmp_path / "out").glob("*_img2jpg.jpg"))) == 1


# --- #1 split -----------------------------------------------------------------


def test_split_zero_duration_raises(tmp_path: Path) -> None:
    broken = tmp_path / "broken.mp4"
    broken.write_bytes(b"not a video")
    proc = VideoProcessor(tmp_path / "out", logger=lambda *a: None)
    (tmp_path / "out").mkdir()
    with pytest.raises(RuntimeError):
        asyncio.run(proc.split_video(broken, tmp_path / "out"))


def test_split_parts_within_limit_and_faststart(tmp_path: Path) -> None:
    video = tmp_path / "v.mp4"
    _ffmpeg("-f", "lavfi", "-i", "testsrc=duration=6:size=320x240:rate=30",
            "-f", "lavfi", "-i", "sine=frequency=440:duration=6",
            "-c:v", "libx264", "-pix_fmt", "yuv420p", "-g", "30",
            "-c:a", "aac", "-shortest", "-movflags", "+faststart", str(video))
    limit = video.stat().st_size // 2
    proc = VideoProcessor(tmp_path / "out", logger=lambda *a: None)
    (tmp_path / "out").mkdir()
    paths, split_dir = asyncio.run(proc.split_video(video, tmp_path / "out", size_limit=limit))
    assert len(paths) >= 2
    assert all(p.stat().st_size <= limit for p in paths)
    assert all(probe.is_faststart(p) for p in paths)
    assert split_dir.name.startswith("v_split_")


# --- #8 转码产物校验 / source_size 超时 ---------------------------------------


def test_ensure_h264_invalid_output_falls_back(tmp_path: Path, monkeypatch) -> None:
    src = _make_video(tmp_path / "v.webm", vcodec="libvpx-vp9", acodec=None)
    proc = VideoProcessor(tmp_path / "out", logger=lambda *a: None)
    (tmp_path / "out").mkdir()

    async def no_hw():
        return None

    monkeypatch.setattr(proc, "get_hw_encoder", no_hw)

    async def empty_executor(cmd, timeout):
        return 0, ""  # rc=0 但产物为空（占位）

    proc.transcode_executor = empty_executor
    assert asyncio.run(proc.ensure_h264(src)) == src
    assert list((tmp_path / "out").glob("*_h264.mp4")) == []  # 不合格产物已删


def test_ensure_h264_truncated_output_falls_back(tmp_path: Path, monkeypatch) -> None:
    src = _make_video(tmp_path / "v.webm", duration=4, vcodec="libvpx-vp9", acodec=None)
    short = _make_video(tmp_path / "short.mp4", duration=0.5)
    proc = VideoProcessor(tmp_path / "out", logger=lambda *a: None)
    (tmp_path / "out").mkdir()

    async def no_hw():
        return None

    monkeypatch.setattr(proc, "get_hw_encoder", no_hw)

    async def truncated_executor(cmd, timeout):
        out = Path(cmd[cmd.index("-y") + 1])
        shutil.copyfile(short, out)
        return 0, ""

    proc.transcode_executor = truncated_executor
    assert asyncio.run(proc.ensure_h264(src)) == src


def test_run_transcode_source_size_timeout() -> None:
    captured: list[float] = []

    async def executor(cmd, timeout):
        captured.append(timeout)
        return 0, ""

    async def main():
        await run_transcode(["ffmpeg", "-y", "o.mp4"], 0, logger=lambda *a: None,
                            limiter=TranscodeLimiter(1), executor=executor,
                            source_size=500 * 1024 * 1024)
        await run_transcode(["ffmpeg", "-y", "o.mp4"], 0, logger=lambda *a: None,
                            limiter=TranscodeLimiter(1), executor=executor)

    asyncio.run(main())
    assert captured[0] == 1000  # 500MiB * 2s/MiB，未知时长按大小放宽
    assert captured[1] == 600


# --- #9 直通/降混 --------------------------------------------------------------


def test_process_video_mov_h264_remuxes(tmp_path: Path) -> None:
    # .mov 的 format_name 含 mp4，但后缀非 .mp4 必须 remux 换壳
    mov = _make_video(tmp_path / "v.mov", faststart=True)
    mpu = MediaProcessingUnit(tmp_path / "out", logger=lambda *a, **k: None)
    result = asyncio.run(mpu.process_video(mov))
    assert result.output_paths[0].name.endswith("_remux.mp4")


def test_process_video_hi10p_forces_transcode(tmp_path: Path) -> None:
    src = tmp_path / "hi10.mp4"
    _ffmpeg("-f", "lavfi", "-i", "testsrc=duration=2:size=320x240:rate=30",
            "-c:v", "libx264", "-profile:v", "high10", "-pix_fmt", "yuv420p10le",
            "-movflags", "+faststart", str(src))
    result_probe = asyncio.run(probe.probe_file(src))
    assert result_probe.video_pix_fmt == "yuv420p10le"
    mpu = MediaProcessingUnit(tmp_path / "out", logger=lambda *a, **k: None)
    result = asyncio.run(mpu.process_video(src))
    out = result.output_paths[0]
    assert out.name.endswith("_h264.mp4")
    assert asyncio.run(probe.probe_file(out)).video_pix_fmt == "yuv420p"


def test_remux_opus_audio_reencoded_adaptive(tmp_path: Path) -> None:
    src = tmp_path / "v.mkv"
    _ffmpeg("-f", "lavfi", "-i", "testsrc=duration=2:size=320x240:rate=30",
            "-f", "lavfi", "-i", "sine=frequency=440:duration=2",
            "-c:v", "libx264", "-pix_fmt", "yuv420p", "-c:a", "libopus", "-shortest", str(src))
    mpu = MediaProcessingUnit(tmp_path / "out", logger=lambda *a, **k: None)
    out = asyncio.run(mpu.remux_to_mp4(src))
    result = asyncio.run(probe.probe_file(out))
    assert result.audio_codec == "aac" and result.audio_channels == 1  # 单声道源不 upmix


# --- 轻量名额占用（remux/merge/split/frames 不占转码槽） ------------------------


def test_remux_merge_occupy_light_limiter(tmp_path: Path, monkeypatch) -> None:
    limiter = TranscodeLimiter(1)
    seen: list[int] = []

    async def fake_probe(path):
        return ProbeResult(format_name="mov,mp4", duration=2, has_video=True,
                           video_codec="h264", audio_codec="opus", audio_channels=2)

    async def fake_run(cmd, timeout=None, stdout=None, stderr=None):
        seen.append(limiter.active_count)
        assert "-nostdin" in cmd and "-nostats" in cmd
        out = Path(cmd[cmd.index("-y") + 1])
        out.write_bytes(b"x" * 10)
        return 0, b"", b""

    monkeypatch.setattr(runner, "probe_file", fake_probe)
    monkeypatch.setattr(runner, "run_subprocess", fake_run)

    async def main():
        await runner.remux_to_mp4(tmp_path / "v.mkv", tmp_path, logger=lambda *a: None,
                                  limiter=limiter)
        merged = await runner.merge_av_tracks(tmp_path / "v.mp4", tmp_path / "a.m4a",
                                              tmp_path, logger=lambda *a: None, limiter=limiter)
        return merged

    merged = asyncio.run(main())
    assert seen == [1, 1]  # remux/merge 都占轻量名额
    assert merged.name.endswith("_merged.mp4")


def test_split_and_frames_occupy_light_limiter(tmp_path: Path, monkeypatch) -> None:
    limiter = TranscodeLimiter(1)
    transcode_limiter = TranscodeLimiter(1)
    proc = VideoProcessor(tmp_path / "out", logger=lambda *a: None,
                          transcode_limiter=transcode_limiter, light_limiter=limiter)
    (tmp_path / "out").mkdir()
    src = _make_video(tmp_path / "v.mp4", duration=2)
    seen: list[int] = []
    real_run = media_video.run_subprocess

    async def spy_run(cmd, timeout=None, stdout=None, stderr=None):
        seen.append(limiter.active_count)
        return await real_run(cmd, timeout=timeout, stdout=stdout, stderr=stderr)

    monkeypatch.setattr(media_video, "run_subprocess", spy_run)
    paths, _ = asyncio.run(proc.split_video(src, tmp_path / "out"))
    assert paths and seen and all(n == 1 for n in seen)

    slideshow = _make_video(tmp_path / "s.mp4", duration=3, rate=2, acodec=None)
    seen.clear()
    frames = asyncio.run(proc._extract_frames(slideshow))
    assert frames and seen and all(n == 1 for n in seen)
    assert transcode_limiter.active_count == 0  # 全程没占转码槽
    # frames 唯一目录
    assert "_frames_" in str(frames[0].parent.name)


# --- #12 拆帧帧数上限 -----------------------------------------------------------


def test_extract_frames_over_300_falls_back(tmp_path: Path, monkeypatch) -> None:
    proc = VideoProcessor(tmp_path / "out", logger=lambda *a: None)
    (tmp_path / "out").mkdir()

    async def fake_probe(path):
        return ProbeResult(format_name="mov,mp4", duration=200, has_video=True,
                           video_codec="h264", video_fps=2, video_nb_frames=400)

    monkeypatch.setattr(media_video, "probe_file", fake_probe)
    assert asyncio.run(proc._extract_frames(tmp_path / "s.mp4")) == []
    assert asyncio.run(proc.extract_slideshow_frames(tmp_path / "s.mp4")) is None


# --- #11/#15 图片 ----------------------------------------------------------------


@pytest.mark.parametrize("w,h", [(2100, 100), (4000, 100), (10000, 499), (100, 2100), (50, 5000)])
def test_padding_formula_minimal(w, h) -> None:
    if w >= h:
        _, pad, _, _ = ImageProcessor._calc_padding_horizontal(w, h)
        assert w / (h + 2 * pad) <= 20
        assert pad == 0 or w / (h + 2 * (pad - 1)) > 20  # 不过量
    else:
        pad, _, _, _ = ImageProcessor._calc_padding_vertical(w, h)
        assert h / (w + 2 * pad) <= 20
        assert pad == 0 or h / (w + 2 * (pad - 1)) > 20


def test_detect_truncated_image_broken(tmp_path: Path) -> None:
    img = tmp_path / "t.png"
    Image.effect_noise((200, 200), 50).convert("RGB").save(img, "PNG")
    data = img.read_bytes()
    img.write_bytes(data[: len(data) // 2])
    info = asyncio.run(ImageProcessor._detect_image_info(img))
    assert info.broken is True


def test_detect_pixel_bomb_broken(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(media_image, "MAX_IMAGE_PIXELS", 1000)
    img = tmp_path / "big.png"
    Image.new("RGB", (100, 100), "red").save(img, "PNG")
    info = asyncio.run(ImageProcessor._detect_image_info(img))
    assert info.broken is True


def test_animated_webp_and_apng_to_gif(tmp_path: Path) -> None:
    f1 = Image.new("RGB", (40, 40), "red")
    f2 = Image.new("RGB", (40, 40), "blue")
    webp = tmp_path / "a.webp"
    f1.save(webp, save_all=True, append_images=[f2], duration=100, loop=0)
    apng = tmp_path / "a.png"
    f1.save(apng, save_all=True, append_images=[f2], duration=100, loop=0)
    proc = ImageProcessor(tmp_path / "out", logger=lambda *a: None)
    (tmp_path / "out").mkdir()
    for src in (webp, apng):
        result = asyncio.run(proc.process_image(src))
        out = result.output_paths[0]
        assert out.suffix == ".gif"
        with Image.open(out) as gif:
            assert gif.n_frames == 2  # 动画保留


def test_exif_transpose_detect_and_convert(tmp_path: Path) -> None:
    src = tmp_path / "exif.jpg"
    img = Image.new("RGB", (200, 100), "red")
    exif = Image.Exif()
    exif[274] = 6  # 需旋转 90°：显示尺寸 100x200
    img.save(src, "JPEG", exif=exif)
    info = asyncio.run(ImageProcessor._detect_image_info(src))
    assert info.size == (100, 200)


@pytest.mark.parametrize("mode,fmt,ext", [("CMYK", "JPEG", ".jpg"), ("P", "PNG", ".png"),
                                          ("LA", "PNG", ".png"), ("RGBA", "PNG", ".png")])
def test_image_modes_convert_to_rgb_jpg(tmp_path: Path, mode, fmt, ext) -> None:
    src = tmp_path / f"m{ext}"
    color = {"RGBA": (255, 0, 0, 128), "LA": (200, 128), "CMYK": (0, 128, 255, 0)}.get(mode, 1)
    Image.new(mode, (60, 40), color).save(src, fmt)
    proc = ImageProcessor(tmp_path / "out", logger=lambda *a: None)
    (tmp_path / "out").mkdir()
    result = asyncio.run(proc.process_image(src))
    out = result.output_paths[0]
    assert out.suffix == ".jpg"
    with Image.open(out) as converted:
        assert converted.mode == "RGB"


def test_pad_over_10mb_becomes_jpg(tmp_path: Path) -> None:
    # 宽高比超限的噪声图：pad 后 PNG 必超 10MB，应转 JPG100 且 <=10MB
    src = tmp_path / "wide.png"
    Image.effect_noise((12000, 400), 100).convert("RGB").save(src, "PNG")
    proc = ImageProcessor(tmp_path / "out", logger=lambda *a: None)
    (tmp_path / "out").mkdir()
    result = asyncio.run(proc.process_image(src))
    out = result.output_paths[0]
    assert out.suffix == ".jpg"
    assert out.stat().st_size <= 10 * 1000 * 1000
    with Image.open(out) as padded:
        assert padded.width / padded.height <= 20


def test_dominant_color_fallback(tmp_path: Path) -> None:
    garbage = tmp_path / "g.jpg"
    garbage.write_bytes(b"not an image")
    assert ImageProcessor._get_dominant_color(garbage) == (255, 255, 255)
