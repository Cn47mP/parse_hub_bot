"""媒体探测 — ffprobe 封装：容器 / 编解码 / 时长 / 尺寸 / 硬件编码器。

从 utils/media_processing_unit.py 纯搬移而来，行为不变。
注意：同一文件会被多次探测（见 process_video/ensure_h264/remux_to_mp4），
目前每次调用都是一次独立的 ffprobe 子进程；若要合并成一次探测，
见本模块末尾的 TODO（后续步骤做探测结果缓存）。
"""

import asyncio
import json
import mimetypes
import os
import shutil
import sys
from pathlib import Path

from loguru import logger

from utils.helpers import run_cmd

# ffmpeg/ffprobe 可执行文件路径。
# Windows 的 winloop 不解析 PATH 中的命令名（子进程报 WinError 3），必须给完整路径；
# Linux 的 uvloop 同样不解析 PATH，因此统一用 shutil.which 解析成绝对路径。
if sys.platform == "win32":
    FFMPEG = r"C:\ffmpeg\bin\ffmpeg.exe"
    FFPROBE = r"C:\ffmpeg\bin\ffprobe.exe"
else:
    FFMPEG = shutil.which("ffmpeg") or "ffmpeg"
    FFPROBE = shutil.which("ffprobe") or "ffprobe"


def _safe_float(value: str | None) -> float | None:
    """把 ffprobe 输出解析成 float；空串、'N/A' 等非数值返回 None 而不是抛异常。

    ffprobe 对部分输入（如扩展名是 .mov 但实为单帧 JPEG 的 jpeg_pipe、部分流式源）
    会把 format/stream 的 duration 输出成 'N/A'，直接 float() 会崩掉整条媒体处理链。
    """
    if not value:
        return None
    try:
        return float(value.strip())
    except (TypeError, ValueError):
        return None


async def get_video_codec(file_path: Path) -> str:
    out = await run_cmd(
        FFPROBE,
        "-v",
        "error",
        "-select_streams",
        "v:0",
        "-show_entries",
        "stream=codec_name",
        "-of",
        "default=noprint_wrappers=1:nokey=1",
        str(file_path),
    )
    return out.strip().lower() if out else ""


async def get_audio_codec(file_path: Path) -> str:
    """探测音频编码名；无音轨返回空字符串"""
    out = await run_cmd(
        FFPROBE,
        "-v",
        "error",
        "-select_streams",
        "a:0",
        "-show_entries",
        "stream=codec_name",
        "-of",
        "default=noprint_wrappers=1:nokey=1",
        str(file_path),
    )
    return out.strip().lower() if out else ""


def is_faststart(file_path: Path) -> bool:
    """扫描 mp4 顶层 box，判断 moov 是否出现在 mdat 之前。

    解析 8 字节 box header（size+type）；size==1 时读 64 位扩展 size，
    size==0 表示该 box 延伸到文件尾。非 mp4/无法解析时返回 False。
    """
    try:
        with open(file_path, "rb") as f:
            seen_mdat = False
            while True:
                header = f.read(8)
                if len(header) < 8:
                    break
                size = int.from_bytes(header[:4], "big")
                box_type = header[4:8]
                if size == 1:
                    ext = f.read(8)
                    if len(ext) < 8:
                        return False
                    size = int.from_bytes(ext, "big")
                elif size == 0:
                    size = os.path.getsize(file_path) - f.tell() + 8
                if box_type == b"mdat":
                    seen_mdat = True
                elif box_type == b"moov":
                    return not seen_mdat
                if size < 8:
                    return False
                f.seek(size - 8, 1)
    except Exception:
        return False
    return False


async def get_container(file_path: Path) -> str:
    result = await run_cmd(
        FFPROBE, "-v", "error", "-show_entries", "format=format_name", "-of", "json", str(file_path)
    )
    r: dict[str, dict[str, str]] = json.loads(result)
    if not (f := r.get("format", {})):
        raise ValueError(f"ffprobe failed to get container: {result}")
    return f["format_name"]


async def get_duration(file_path: Path) -> float:
    # 优先取容器 format 级时长
    out = await run_cmd(
        FFPROBE,
        "-v",
        "error",
        "-show_entries",
        "format=duration",
        "-of",
        "default=noprint_wrappers=1:nokey=1",
        str(file_path),
    )
    duration = _safe_float(out)
    if duration is not None:
        return duration
    # 容器未提供时长（jpeg_pipe 单帧图 / 部分流式源会输出 'N/A'）→ 回退到视频流时长
    out = await run_cmd(
        FFPROBE,
        "-v",
        "error",
        "-select_streams",
        "v:0",
        "-show_entries",
        "stream=duration",
        "-of",
        "default=noprint_wrappers=1:nokey=1",
        str(file_path),
    )
    duration = _safe_float(out)
    return duration if duration is not None else 0.0


async def get_video_height(file_path: Path) -> int:
    out = await run_cmd(
        FFPROBE,
        "-v",
        "error",
        "-select_streams",
        "v:0",
        "-show_entries",
        "stream=height",
        "-of",
        "default=noprint_wrappers=1:nokey=1",
        str(file_path),
    )
    return int(out.strip()) if out and out.strip().isdigit() else 0


async def get_media_type_by_mime(file_path: str | Path) -> str:
    mime, _ = mimetypes.guess_type(str(file_path))
    if mime:
        if mime.startswith("image/"):
            return "image"
        if mime.startswith("video/"):
            return "video"
        if mime.startswith("audio/"):
            return "audio"
    # 扩展名未知（如 B 站 .unknown_video），用 ffprobe 内容嗅探兜底
    try:
        out = await run_cmd(
            FFPROBE,
            "-v",
            "error",
            "-select_streams",
            "v:0",
            "-show_entries",
            "stream=codec_type",
            "-of",
            "csv=p=0",
            str(file_path),
        )
        if "video" in (out or ""):
            return "video"
    except Exception:
        pass
    return "unknown"


async def _encoder_really_works(encoder: str) -> bool:
    """实际试跑一次极小编码，确认编码器在本机真的可用。

    `ffmpeg -encoders` 只说明这个 ffmpeg 构建**编进了**该编码器，不代表
    机器上有对应硬件。例如没有 NVIDIA 显卡的机器同样会列出 h264_nvenc,
    真跑时报 "Error while opening encoder" 失败。因此必须实测。
    """
    cmd = [
        FFMPEG,
        "-hide_banner",
        "-loglevel",
        "error",
        "-f",
        "lavfi",
        "-i",
        "testsrc=duration=0.1:size=64x64:rate=10",
        "-frames:v",
        "1",
        "-c:v",
        encoder,
        "-pix_fmt",
        "yuv420p",
        "-f",
        "null",
        "-",
    ]
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
        )
        _, stderr = await asyncio.wait_for(proc.communicate(), timeout=30)
    except Exception:
        return False
    if proc.returncode != 0:
        logger.debug(
            f"硬件编码器 {encoder} 实测不可用(rc={proc.returncode}): "
            f"{stderr.decode(errors='replace')[-200:]}"
        )
        return False
    return True


async def detect_hw_encoder() -> str | None:
    """探测本机**实际可用**的硬件 H.264 编码器，返回编码器名或 None。

    先确认 ffmpeg 编进了该编码器，再实际试跑一次确认硬件真的可用。
    优先级：nvenc > qsv > videotoolbox。
    """
    try:
        out = await run_cmd(FFMPEG, "-hide_banner", "-encoders", timeout=15)
    except Exception:
        return None

    candidates = ["h264_nvenc", "h264_qsv", "h264_videotoolbox"]
    for enc in candidates:
        if enc not in out:
            continue
        if await _encoder_really_works(enc):
            return enc
        logger.info(f"硬件编码器 {enc} 在 ffmpeg 中存在但本机不可用, 跳过")
    return None
