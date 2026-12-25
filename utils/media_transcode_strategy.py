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
- 硬件两档（<=600s / >600s）按编码器分参数（批次 D #7，参数表在
  media_probe.hw_encoder_quality_args，与探测试跑共享）：
  nvenc p5/p4 + -rc vbr -cq 23/26；qsv -preset fast
  -global_quality 23/26；videotoolbox -q:v 55/45（越大越好）。

命令统一：-nostdin -nostats（不读 stdin、不刷进度到 stderr，
批次 D #10）；-map 0:V:0 与 -map 0:a:0? 显式选主视频/第一音轨，
与探测层跳过 attached_pic 的判定统一（批次 D #9）；音频重编码
统一 -c:a aac -ac 2 -b:a 192k（降混成立体声，不让多声道/高码率
原样进 mp4）。
"""

from pathlib import Path

from utils.media_probe import FFMPEG, hw_encoder_quality_args

# 音频重编码统一参数：AAC 立体声 192k（SW/HW/pad/remux/merge 共用语义）。
AUDIO_REENCODE_ARGS = ["-c:a", "aac", "-ac", "2", "-b:a", "192k"]


def audio_args(
    has_audio: bool, audio_copy: bool, reencode_args: list[str] | None = None
) -> list[str]:
    """按判定生成音频参数：无音轨不加；可 copy 直接 copy；否则自适应重编码。"""
    if not has_audio:
        return []
    # AAC-LC/MP3 ≤2 声道直接 copy（判定见 media_probe.audio_can_copy），
    # 其余按源码率/声道自适应重编码（media_probe.audio_reencode_args）
    if audio_copy:
        return ["-c:a", "copy"]
    return list(reencode_args) if reencode_args else list(AUDIO_REENCODE_ARGS)


def build_sw_transcode_cmd(
    file_path: Path,
    out: Path,
    duration: float,
    height: int,
    has_audio: bool,
    audio_copy: bool = False,
    reencode_args: list[str] | None = None,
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
        "-nostdin",
        "-nostats",
        "-i",
        str(file_path),
        "-map",
        "0:V:0",
        *(["-map", "0:a:0?"] if has_audio else []),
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
        *audio_args(has_audio, audio_copy, reencode_args),
        "-y",
        str(out),
    ]
    return cmd


def build_hw_transcode_cmd(
    file_path: Path,
    out: Path,
    duration: float,
    height: int,
    encoder: str,
    has_audio: bool,
    audio_copy: bool = False,
    reencode_args: list[str] | None = None,
) -> list[str]:
    """硬件编码命令（按编码器分 preset/质量参数）；失败回退 libx264 由调用方处理。

    height 只为与 SW 签名对齐：硬件路径不降分辨率（全分辨率保留），
    仅偶数化。
    """
    cmd = [
        FFMPEG,
        "-nostdin",
        "-nostats",
        "-i",
        str(file_path),
        "-map",
        "0:V:0",
        *(["-map", "0:a:0?"] if has_audio else []),
        "-c:v",
        encoder,
        *hw_encoder_quality_args(encoder, duration),
        "-vf",
        "scale=trunc(iw/2)*2:trunc(ih/2)*2",
        "-pix_fmt",
        "yuv420p",
        "-movflags",
        "+faststart",
        *audio_args(has_audio, audio_copy, reencode_args),
        "-y",
        str(out),
    ]
    return cmd
