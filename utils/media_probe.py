"""媒体探测 — ffprobe 封装：容器 / 编解码 / 时长 / 尺寸 / 硬件编码器。

从 utils/media_processing_unit.py 纯搬移而来，行为不变。
同一文件在一次视频处理里会被多次探测（process_video/ensure_h264/remux_to_mp4），
因此探测结果按文件 memo 化：probe_file() 一次 `-show_format -show_streams`
拿回全部字段，get_* 访问器都读这份结果，不再每次各起一个 ffprobe 子进程。
memo 的 key 是（解析后路径，mtime_ns，size），文件被覆写后 key 变化，旧结果失效。
"""

import asyncio
import json
import mimetypes
import os
import shutil
import sys
from dataclasses import dataclass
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


def _safe_int(value: object) -> int:
    """把 ffprobe 输出解析成 int；缺失/非数值返回 0（与旧的 isdigit 判断一致）。"""
    try:
        return int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return 0


@dataclass
class ProbeResult:
    """一次 `-show_format -show_streams` 探测的全部结果。

    字段含义与原来各次单独探测一致：format_name 对应 get_container，
    duration（容器时长，取不到时回退到视频流时长）对应 get_duration，
    video_codec/video_height 对应 get_video_codec/_get_video_height，
    audio_codec 对应 get_audio_codec（无音轨为空字符串）。
    """

    format_name: str = ""
    duration: float | None = None
    video_codec: str = ""
    video_height: int = 0
    video_fps: float = 0.0
    audio_codec: str = ""
    audio_profile: str = ""
    audio_channels: int = 0
    has_video: bool = False
    raw: str = ""


# 探测结果 memo：key =（解析后路径，mtime_ns，size）。
# 文件被覆写后 mtime/size 变化，key 失效，不会读到旧结果。
# 上限 512 条，超了整表清空（粗粒度淘汰；bot 处理的文件都是临时文件，
# 长期驻留的条目没有意义）。
_PROBE_CACHE_MAX = 512
_probe_cache: dict[tuple[str, int, int], ProbeResult] = {}


def _probe_cache_key(file_path: Path) -> tuple[str, int, int] | None:
    """memo key；文件不存在或 stat 失败返回 None（调用方不缓存，本次直接探测）。"""
    try:
        resolved = Path(file_path).resolve()
        st = resolved.stat()
    except OSError:
        return None
    return (str(resolved), st.st_mtime_ns, st.st_size)


def clear_probe_cache() -> None:
    """清掉探测结果 memo（测试用；生产不调）。"""
    _probe_cache.clear()


def probe_cache_size() -> int:
    """当前 memo 条目数（测试/排障用）。"""
    return len(_probe_cache)


def _parse_probe_json(raw: str) -> ProbeResult:
    """解析一次 combined ffprobe 的 JSON 输出；解析失败返回空结果（不抛异常）。

    空结果的语义与原来一致：get_video_codec/get_audio_codec 返回 ""，
    get_duration 回退到 0.0，get_container 由调用方按 format_name 缺失抛错。
    """
    result = ProbeResult(raw=raw)
    try:
        data = json.loads(raw)
    except (ValueError, TypeError):
        return result
    if not isinstance(data, dict):
        return result
    fmt = data.get("format") or {}
    if isinstance(fmt, dict):
        result.format_name = str(fmt.get("format_name") or "")
        result.duration = _safe_float(fmt.get("duration"))
    streams = data.get("streams") or []
    for stream in streams:
        if not isinstance(stream, dict):
            continue
        if stream.get("codec_type") == "video" and not result.has_video:
            result.has_video = True
            result.video_codec = str(stream.get("codec_name") or "").lower()
            result.video_height = _safe_int(stream.get("height"))
            num, _, den = str(stream.get("avg_frame_rate") or "0/1").partition("/")
            try:
                result.video_fps = int(num) / int(den) if int(den) else 0.0
            except ValueError:
                result.video_fps = 0.0
            if result.duration is None:
                result.duration = _safe_float(stream.get("duration"))
        elif stream.get("codec_type") == "audio" and not result.audio_codec:
            result.audio_codec = str(stream.get("codec_name") or "").lower()
            result.audio_profile = str(stream.get("profile") or "")
            result.audio_channels = _safe_int(stream.get("channels"))
    return result


async def probe_file(file_path: Path) -> ProbeResult:
    """一次 ffprobe 拿回容器的全部探测信息（memo 化）。

    同一文件在一次视频处理里会被 get_container/get_video_codec/
    get_audio_codec/get_duration/get_video_height 各探测一次（实测 7 次），
    这里合并成一次 `-show_format -show_streams`，后续调用读 memo。
    """
    key = _probe_cache_key(file_path)
    if key is not None and key in _probe_cache:
        return _probe_cache[key]
    out = await run_cmd(
        FFPROBE, "-v", "error", "-show_format", "-show_streams", "-of", "json", str(file_path)
    )
    result = _parse_probe_json(out)
    if key is not None:
        if len(_probe_cache) >= _PROBE_CACHE_MAX:
            _probe_cache.clear()
        _probe_cache[key] = result
    return result


async def get_video_codec(file_path: Path) -> str:
    return (await probe_file(file_path)).video_codec


async def get_audio_codec(file_path: Path) -> str:
    """探测音频编码名；无音轨返回空字符串"""
    return (await probe_file(file_path)).audio_codec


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
    result = await probe_file(file_path)
    if not result.format_name:
        raise ValueError(f"ffprobe failed to get container: {result.raw}")
    return result.format_name


async def get_duration(file_path: Path) -> float:
    # 优先取容器 format 级时长；容器未提供（jpeg_pipe 单帧图 / 部分流式源
    # 会输出 'N/A'）→ 回退到视频流时长；都没有 → 0.0。
    # 以前是两次独立 ffprobe，现在同一份 combined 探测结果里都有。
    result = await probe_file(file_path)
    return result.duration if result.duration is not None else 0.0


async def get_video_height(file_path: Path) -> int:
    return (await probe_file(file_path)).video_height


async def get_video_fps(file_path: Path) -> float:
    return (await probe_file(file_path)).video_fps


async def get_media_type_by_mime(file_path: str | Path) -> str:
    mime, _ = mimetypes.guess_type(str(file_path))
    if mime:
        if mime.startswith("image/"):
            return "image"
        if mime.startswith("video/"):
            return "video"
        if mime.startswith("audio/"):
            return "audio"
    # 扩展名未知（如 B 站 .unknown_video），用 ffprobe 内容嗅探兜底。
    # 以前是单独一次 codec_type 探测，现在读同一份 combined 探测结果。
    try:
        if (await probe_file(Path(file_path))).has_video:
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
        # 超时也要杀掉试跑子进程再返回：否则超时的 ffmpeg 会在后台继续占 CPU。
        # proc 可能还没建出来（create_subprocess_exec 本身抛错），先取一下。
        proc = locals().get("proc")
        if proc is not None:
            try:
                proc.kill()
                await proc.wait()
            except Exception:
                pass
        return False
    if proc.returncode != 0:
        logger.debug(
            f"硬件编码器 {encoder} 实测不可用(rc={proc.returncode}): "
            f"{stderr.decode(errors='replace')[-200:]}"
        )
        return False
    return True


# 硬件编码器探测结果的进程级缓存：VideoProcessor 每次请求新建实例，
# 挂在实例上的缓存等于没缓存（每次请求都要重跑 ffmpeg -encoders +
# 最多 3 次 trial 编码）。这里只缓存探测结果本身，不改探测逻辑与回退。
_hw_encoder_cache: str | None = None
_hw_encoder_detected = False
_hw_encoder_lock = asyncio.Lock()


def reset_hw_encoder_cache() -> None:
    """清掉进程级硬件编码器缓存（测试用；生产不调）。"""
    global _hw_encoder_cache, _hw_encoder_detected
    _hw_encoder_cache = None
    _hw_encoder_detected = False


async def detect_hw_encoder() -> str | None:
    """探测本机**实际可用**的硬件 H.264 编码器，返回编码器名或 None。

    进程内只探测一次（首次调用），之后直接返回缓存结果。
    优先级：nvenc > qsv > videotoolbox。
    """
    global _hw_encoder_cache, _hw_encoder_detected
    if _hw_encoder_detected:
        return _hw_encoder_cache
    async with _hw_encoder_lock:
        if _hw_encoder_detected:
            return _hw_encoder_cache
        result = await _detect_hw_encoder_uncached()
        _hw_encoder_cache = result
        _hw_encoder_detected = True
        return result


async def _detect_hw_encoder_uncached() -> str | None:
    """真正跑一次探测：先确认 ffmpeg 编进了该编码器，再实际试跑一次确认硬件真的可用。"""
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


def audio_can_copy(result: ProbeResult) -> bool:
    """音轨能否 -c:a copy 进自动播放 mp4（不重编码）。

    只放行 AAC-LC 且声道数 ≤2：HE-AAC/HE-AACv2（SBR/PS）在部分
    Telegram 客户端上无声或不自动播放，必须重编码成 AAC-LC；
    多声道 AAC 同理回退重编码（ffmpeg 默认降混成立体声）。
    profile 探不到（空）时保守重编码，不赌。
    """
    return (
        result.audio_codec == "aac"
        and result.audio_profile == "LC"
        and 0 < result.audio_channels <= 2
    )
