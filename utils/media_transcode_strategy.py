"""转码策略 — 纯决策：按时长/分辨率选 preset/CRF、是否降分辨率。

从 utils/media_processing_unit.py 纯搬移而来，行为契约由
test/test_media_transcode.py::test_sw_transcode_tiers / test_hw_transcode_cmd 锁定：

- 软件五档：<=30s slow/18；<=60s medium/20；<=600s fast/23；
  <=1800s veryfast/26；>1800s ultrafast/28。
- height >= 720 时 preset 封顶 fast（CRF 不变）：>1080 高同 CRF
  画质差 0.007dB、快约 1.4 倍；1080p/720p 实测 PSNR 差约
  0.4dB、体积 +5~6%、快 1.6~2 倍，用户看样本后同意
  （2026-12-19）。720 以下没测过，保持 slow/medium 不动。
- 只有 >1800s 且 height > 720 时才降到 720p（scale=-2:720）；4K 输出保留。
- 奇数宽高偶数化（trunc/2*2）：yuv420p 要求偶数尺寸，奇数源必转码失败。
- 硬件两档：<=600s p5/23；>600s p4/26（nvenc/qsv/videotoolbox 同表）。
"""

from pathlib import Path

from utils.media_probe import FFMPEG


def build_sw_transcode_cmd(
    file_path: Path,
    out: Path,
    duration: float,
    height: int,
    has_audio: bool,
    audio_copy: bool = False,
) -> list[str]:
    if duration <= 30:
        preset, crf = "slow", "18"
    elif duration <= 60:
        preset, crf = "medium", "20"
    elif duration <= 600:
        preset, crf = "fast", "23"
    elif duration <= 1800:
        preset, crf = "veryfast", "26"
    else:
        preset, crf = "ultrafast", "28"

    if height >= 720 and preset in ("slow", "medium"):
        preset = "fast"

    scale = [
        "-vf",
        "scale=-2:720" if duration > 1800 and height > 720 else "scale=trunc(iw/2)*2:trunc(ih/2)*2",
    ]

    cmd = [
        FFMPEG,
        "-i",
        str(file_path),
        "-c:v",
        "libx264",
        "-preset",
        preset,
        "-crf",
        crf,
        *scale,
        "-pix_fmt",
        "yuv420p",
        "-movflags",
        "+faststart",
    ]
    if has_audio:
        # AAC-LC 立体声直接 copy 不重编码（判定见 media_probe.audio_can_copy，
        # HE-AAC/多声道回退重编码）；省 CPU 且避免音质二次损失
        cmd += ["-c:a", "copy" if audio_copy else "aac"]
    cmd += ["-y", str(out)]
    return cmd


def build_hw_transcode_cmd(
    file_path: Path,
    out: Path,
    duration: float,
    height: int,
    encoder: str,
    has_audio: bool,
    audio_copy: bool = False,
) -> list[str]:
    """硬件编码命令（映射到等效 crf 档位）；失败回退 libx264 由调用方处理"""
    crf_map = {
        "h264_nvenc": {"short": "23", "long": "26"},
        "h264_qsv": {"short": "23", "long": "26"},
        "h264_videotoolbox": {"short": "23", "long": "26"},
    }
    crf = crf_map.get(encoder, {"short": "23", "long": "26"})["long" if duration > 600 else "short"]
    cmd = [
        FFMPEG,
        "-i",
        str(file_path),
        "-c:v",
        encoder,
        "-preset",
        "p5" if duration <= 600 else "p4",
        "-crf",
        crf,
        "-vf",
        "scale=trunc(iw/2)*2:trunc(ih/2)*2",
        "-pix_fmt",
        "yuv420p",
        "-movflags",
        "+faststart",
    ]
    if has_audio:
        # AAC-LC 立体声直接 copy 不重编码（判定见 media_probe.audio_can_copy，
        # HE-AAC/多声道回退重编码）；省 CPU 且避免音质二次损失
        cmd += ["-c:a", "copy" if audio_copy else "aac"]
    cmd += ["-y", str(out)]
    return cmd
