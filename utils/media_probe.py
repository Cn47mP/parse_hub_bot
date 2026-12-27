"""媒体探测 — ffprobe 封装：容器 / 编解码 / 时长 / 尺寸 / 硬件编码器。

从 utils/media_processing_unit.py 纯搬移而来。
同一文件在一次视频处理里会被多次探测（process_video/ensure_h264/remux_to_mp4），
因此探测结果按文件 memo 化：probe_file() 一次 `-show_format -show_streams`
拿回全部字段，get_* 访问器都读这份结果，不再每次各起一个 ffprobe 子进程。
memo 的 key 是（解析后路径，mtime_ns，size），文件被覆写后 key 变化，旧结果失效。

批次 D 审计修复要点：
- attached_pic（封面图）video 流不算主视频，纯音频+封面判 audio；
- 时长回退链 format → 视频流 → 音频流；_safe_float 拒绝 inf/nan/负数；
- fps 的 avg_frame_rate 为 0 时回退 r_frame_rate；
- memo per-key 锁防并发重复探测，探完复查 size/mtime 未变才缓存
  （防半成品毒化），返回拷贝防调用方改共享对象，不存 ffprobe 原文；
- 内容嗅探以 probe 为准，扩展名只在 probe 为空时兜底。
"""

import asyncio
import dataclasses
import json
import math
import mimetypes
import shutil
import sys
from dataclasses import dataclass
from pathlib import Path

from loguru import logger

from utils.helpers import run_cmd, run_subprocess

# ffmpeg/ffprobe 可执行文件路径。
# Windows 的 winloop 不解析 PATH 中的命令名（子进程报 WinError 3），必须给完整路径；
# Linux 的 uvloop 同样不解析 PATH，因此统一用 shutil.which 解析成绝对路径。
if sys.platform == "win32":
    FFMPEG = r"C:\ffmpeg\bin\ffmpeg.exe"
    FFPROBE = r"C:\ffmpeg\bin\ffprobe.exe"
else:
    FFMPEG = shutil.which("ffmpeg") or "ffmpeg"
    FFPROBE = shutil.which("ffprobe") or "ffprobe"


def _safe_float(value: object) -> float | None:
    """把 ffprobe 输出解析成 float；空串、'N/A' 等非数值返回 None 而不是抛异常。

    ffprobe 对部分输入（如扩展名是 .mov 但实为单帧 JPEG 的 jpeg_pipe、部分流式源）
    会把 format/stream 的 duration 输出成 'N/A'，直接 float() 会崩掉整条媒体处理链。
    inf/nan/负数同样拒绝：时长为 inf 会让超时/分割计算失控，负时长无意义。
    """
    if value is None or value == "":
        return None
    try:
        result = float(str(value).strip())
    except (TypeError, ValueError):
        return None
    if not math.isfinite(result) or result < 0:
        return None
    return result


def _safe_start_time(value: object) -> float | None:
    """start_time 专用解析：允许负数（copy seek 产物的 keyframe
    pre-roll 以负 start_time 呈现，分割推进要靠它估算覆盖终点），
    但拒绝 inf/nan。"""
    if value is None or value == "":
        return None
    try:
        result = float(str(value).strip())
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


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
    duration（容器时长，取不到时回退到视频流、再回退到音频流时长）
    对应 get_duration，video_codec/video_height 对应
    get_video_codec/_get_video_height，audio_codec 对应 get_audio_codec
    （无音轨为空字符串）。

    video_profile/video_pix_fmt 用于 Hi10P 与非 yuv420p 的强制转码判定；
    video_nb_frames/video_start_time 用于轮播帧数预估与分割推进。
    raw 字段保留兼容旧构造，但不再存 ffprobe 原文（批次 D #19：
    原文可能很长且会被拼进错误信息）。
    """

    format_name: str = ""
    duration: float | None = None
    video_codec: str = ""
    # codec_tag_string（如 avc1/hvc1/bvc2）：未知编码 ffprobe 不给
    # codec_name，靠 tag 才能认出 ByteVC2 这类解不了的流。
    video_codec_tag: str = ""
    video_profile: str = ""
    video_pix_fmt: str = ""
    video_height: int = 0
    video_width: int = 0
    video_fps: float = 0.0
    video_nb_frames: int = 0
    video_start_time: float | None = None
    # 色彩元数据：HDR 判定用（PQ/HLG 传递函数、BT.2020 原色、杜比视界 side data）
    video_color_primaries: str = ""
    video_color_transfer: str = ""
    video_color_space: str = ""
    video_dolby_vision: bool = False
    audio_codec: str = ""
    audio_profile: str = ""
    audio_channels: int = 0
    audio_bit_rate: int = 0
    has_video: bool = False
    raw: str = ""


# 探测结果 memo：key =（解析后路径，mtime_ns，size）。
# 文件被覆写后 mtime/size 变化，key 失效，不会读到旧结果。
# 上限 512 条，超了整表清空（粗粒度淘汰；bot 处理的文件都是临时文件，
# 长期驻留的条目没有意义）。
_PROBE_CACHE_MAX = 512
_probe_cache: dict[tuple[str, int, int], ProbeResult] = {}
# per-key 探测锁（带引用计数，用完即删，避免跨事件循环复用锁对象）：
# 同一文件并发探测只跑一次 ffprobe，其余等结果读 memo。
_probe_locks: dict[tuple[str, int, int], list] = {}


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


def _parse_frame_rate(stream: dict) -> float:
    """avg_frame_rate 为 0/缺失时回退 r_frame_rate（部分容器只填后者）。"""
    for field in ("avg_frame_rate", "r_frame_rate"):
        num, _, den = str(stream.get(field) or "0/1").partition("/")
        try:
            fps = int(num) / int(den) if int(den) else 0.0
        except ValueError:
            fps = 0.0
        if fps > 0 and math.isfinite(fps):
            return fps
    return 0.0


def _parse_probe_json(raw: str) -> ProbeResult:
    """解析一次 combined ffprobe 的 JSON 输出；解析失败返回空结果（不抛异常）。

    空结果的语义与原来一致：get_video_codec/get_audio_codec 返回 ""，
    get_duration 回退到 0.0，get_container 由调用方按 format_name 缺失抛错。
    不存 raw 原文。
    """
    result = ProbeResult()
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
    video_duration: float | None = None
    audio_duration: float | None = None
    streams = data.get("streams") or []
    for stream in streams:
        if not isinstance(stream, dict):
            continue
        disposition = stream.get("disposition") or {}
        is_attached_pic = isinstance(disposition, dict) and _safe_int(
            disposition.get("attached_pic")
        ) == 1
        if stream.get("codec_type") == "video" and not is_attached_pic and not result.has_video:
            # attached_pic 是封面图不是主视频：跳过，否则纯音频+封面会被判成视频，
            # 命令层统一 -map 0:V:0 排除封面轨（审查复核 C5），探测层同口径。
            result.has_video = True
            result.video_codec = str(stream.get("codec_name") or "").lower()
            result.video_codec_tag = str(stream.get("codec_tag_string") or "").lower()
            result.video_profile = str(stream.get("profile") or "")
            result.video_pix_fmt = str(stream.get("pix_fmt") or "").lower()
            result.video_height = _safe_int(stream.get("height"))
            result.video_width = _safe_int(stream.get("width"))
            result.video_fps = _parse_frame_rate(stream)
            result.video_nb_frames = _safe_int(stream.get("nb_frames"))
            result.video_start_time = _safe_start_time(stream.get("start_time"))
            result.video_color_primaries = str(stream.get("color_primaries") or "").lower()
            result.video_color_transfer = str(stream.get("color_transfer") or "").lower()
            result.video_color_space = str(stream.get("color_space") or "").lower()
            side_data = stream.get("side_data_list") or []
            result.video_dolby_vision = any(
                isinstance(sd, dict)
                and ("dolby" in str(sd.get("side_data_type") or "").lower()
                     or "dovi" in str(sd.get("side_data_type") or "").lower())
                for sd in side_data
            )
            video_duration = _safe_float(stream.get("duration"))
        elif stream.get("codec_type") == "audio" and not result.audio_codec:
            result.audio_codec = str(stream.get("codec_name") or "").lower()
            result.audio_profile = str(stream.get("profile") or "")
            result.audio_channels = _safe_int(stream.get("channels"))
            result.audio_bit_rate = _safe_int(stream.get("bit_rate"))
            audio_duration = _safe_float(stream.get("duration"))
    if result.duration is None:
        # 回退链：视频流 → 音频流（纯音频文件容器时长缺失时靠音频流）。
        result.duration = video_duration if video_duration is not None else audio_duration
    return result


async def _probe_uncached(file_path: Path) -> ProbeResult:
    out = await run_cmd(
        FFPROBE, "-v", "error", "-show_format", "-show_streams", "-of", "json", str(file_path)
    )
    return _parse_probe_json(out)


async def probe_file(file_path: Path) -> ProbeResult:
    """一次 ffprobe 拿回容器的全部探测信息（memo 化）。

    同一文件在一次视频处理里会被 get_container/get_video_codec/
    get_audio_codec/get_duration/get_video_height 各探测一次（实测 7 次），
    这里合并成一次 `-show_format -show_streams`，后续调用读 memo。

    并发同文件只探一次（per-key 锁）；探完复查 size/mtime，未变才缓存，
    防止探测期间文件还在写（半成品）毒化 memo。返回拷贝，调用方
    改字段不影响共享 memo。
    """
    key = _probe_cache_key(file_path)
    if key is None:
        return await _probe_uncached(file_path)
    cached = _probe_cache.get(key)
    if cached is not None:
        return dataclasses.replace(cached)

    entry = _probe_locks.get(key)
    if entry is None:
        entry = [asyncio.Lock(), 0]
        _probe_locks[key] = entry
    entry[1] += 1
    try:
        async with entry[0]:
            cached = _probe_cache.get(key)
            if cached is not None:
                return dataclasses.replace(cached)
            result = await _probe_uncached(file_path)
            # 空结果（ffprobe 失败/文件未写完）不进 memo：否则同路径文件补完后
            # 仍读到毒化的空探测（审计第五批小项）。
            # 探完复查 key：文件在探测期间被改写则结果对应旧内容，不缓存。
            if (result.format_name or result.has_video or result.audio_codec) and (
                _probe_cache_key(file_path) == key
            ):
                if len(_probe_cache) >= _PROBE_CACHE_MAX:
                    _probe_cache.clear()
                _probe_cache[key] = dataclasses.replace(result)
            return result
    finally:
        entry[1] -= 1
        if entry[1] <= 0 and _probe_locks.get(key) is entry:
            del _probe_locks[key]


def cached_probe(file_path: Path) -> ProbeResult | None:
    """同步读探测 memo（不触发 ffprobe）；未命中返回 None。返回拷贝。"""
    key = _probe_cache_key(file_path)
    cached = _probe_cache.get(key) if key is not None else None
    return dataclasses.replace(cached) if cached is not None else None


async def get_video_codec(file_path: Path) -> str:
    return (await probe_file(file_path)).video_codec


async def get_audio_codec(file_path: Path) -> str:
    """探测音频编码名；无音轨返回空字符串"""
    return (await probe_file(file_path)).audio_codec


def is_faststart(file_path: Path) -> bool:
    """扫描 mp4 顶层 box，判断 moov 是否出现在 mdat 之前。

    记录每个 box 的起始偏移，按 start+size 跳到下一个 box：
    size==1 时读 64 位 largesize（header 16 字节），size==0 表示
    该 box 延伸到文件尾。先校验 size>=header 长度再判 moov/mdat，
    否则畸形 size 会让 seek 倒退/原地打转。非 mp4/无法解析返回 False。
    """
    try:
        file_size = Path(file_path).stat().st_size
        with open(file_path, "rb") as f:
            seen_mdat = False
            offset = 0
            while offset + 8 <= file_size:
                f.seek(offset)
                header = f.read(8)
                if len(header) < 8:
                    break
                size = int.from_bytes(header[:4], "big")
                box_type = header[4:8]
                header_len = 8
                if size == 1:
                    ext = f.read(8)
                    if len(ext) < 8:
                        return False
                    size = int.from_bytes(ext, "big")
                    header_len = 16
                elif size == 0:
                    size = file_size - offset
                if size < header_len:
                    return False
                if box_type == b"moov":
                    return not seen_mdat
                if box_type == b"mdat":
                    seen_mdat = True
                offset += size
    except Exception:
        return False
    return False


async def get_container(file_path: Path) -> str:
    result = await probe_file(file_path)
    if not result.format_name:
        # 不带 ffprobe 原文（可能很长）；路径足够定位问题。
        raise ValueError(f"ffprobe failed to get container: {file_path}")
    return result.format_name


async def get_duration(file_path: Path) -> float:
    # 优先取容器 format 级时长；容器未提供（jpeg_pipe 单帧图 / 部分流式源
    # 会输出 'N/A'）→ 回退到视频流时长 → 音频流时长；都没有 → 0.0。
    result = await probe_file(file_path)
    return result.duration if result.duration is not None else 0.0


async def get_video_height(file_path: Path) -> int:
    return (await probe_file(file_path)).video_height


async def get_video_fps(file_path: Path) -> float:
    return (await probe_file(file_path)).video_fps


# 静态图 codec：出现在 *_pipe/image2 容器或单帧时是图片不是视频。
IMAGE_CODECS = {
    "mjpeg",
    "jpeg",
    "png",
    "apng",
    "webp",
    "bmp",
    "tiff",
    "gif",
    "avif",
    "heic",
    "heif",
    "jpeg2000",
    "ppm",
    "pgm",
    "pbm",
    "pam",
}

# 静态图 codec → 规范扩展名（发送照片时后缀必须合法且与内容一致）。
IMAGE_CODEC_EXTENSIONS = {
    "mjpeg": ".jpg",
    "jpeg": ".jpg",
    "png": ".png",
    "apng": ".png",
    "webp": ".webp",
    "bmp": ".bmp",
    "tiff": ".tiff",
    "gif": ".gif",
    "avif": ".avif",
    "heic": ".heic",
    "heif": ".heif",
}


def is_static_image_probe(result: ProbeResult) -> bool:
    """探测结果是否为静态图（jpeg_pipe/png_pipe 等 *_pipe、image2、
    或 image codec 的单帧）。动图 WebP/APNG/GIF 也算图片类。"""
    fmt = result.format_name.lower()
    if fmt.endswith("_pipe") or fmt in {"image2", "gif", "webp", "apng"}:
        return True
    if result.has_video and result.video_codec in IMAGE_CODECS:
        # 真 Motion-JPEG 视频（多帧 + 有时长）不算静态图。
        if (result.duration or 0) > 0.5 and result.video_nb_frames > 1:
            return False
        return True
    return False


def probe_media_kind(result: ProbeResult) -> str | None:
    """按探测内容判定 image/video/audio；探不到（空结果）返回 None。"""
    if not result.format_name and not result.has_video and not result.audio_codec:
        return None
    if is_static_image_probe(result):
        return "image"
    if result.has_video:
        return "video"
    if result.audio_codec:
        return "audio"
    return None


async def get_media_type_by_mime(file_path: str | Path) -> str:
    """判定媒体类型：以 ffprobe 内容为准，扩展名只在 probe 为空时兜底。

    扩展名误导必须纠正：.jpg 装视频 → video，.mp3 装视频 → video，
    无扩展名 PNG → image，.mov 装 JPEG → image，纯音频+封面
    （attached_pic）→ audio。文件不存在时不跑 ffprobe，直接按扩展名
    （调用方拿不存在路径问类型时保持旧语义）。
    """
    path = Path(file_path)
    if path.exists():
        try:
            kind = probe_media_kind(await probe_file(path))
        except Exception:
            kind = None
        if kind is not None:
            return kind
    mime, _ = mimetypes.guess_type(str(file_path))
    if mime:
        if mime.startswith("image/"):
            return "image"
        if mime.startswith("video/"):
            return "video"
        if mime.startswith("audio/"):
            return "audio"
    return "unknown"


def hw_encoder_quality_args(encoder: str, duration: float) -> list[str]:
    """硬件编码器的 preset/质量参数（按编码器分表，批次 D #7）。

    放在 probe 层小表：strategy import probe（FFMPEG），probe 的
    _encoder_really_works 试跑必须带与真实转码一致的参数（否则试跑
    通过、真转码因参数不支持失败），共享这一份避免循环 import。

    两档与旧表一致：<=600s 高质量档，>600s 省时档。
    - nvenc：-preset p5/p4 -rc vbr -cq 23/26（-crf 不是 nvenc 参数）；
    - qsv：-preset fast -global_quality 23/26（无 p5/crf，数值越小越好）；
    - videotoolbox：-q:v 55/45。注意 q:v 方向与 crf 相反——越大越好
      （约 1~100），55/45 是与 cq23/26 粗略对应的映射；无 preset/crf。
    """
    long = duration > 600
    if encoder == "h264_nvenc":
        return ["-preset", "p4" if long else "p5", "-rc", "vbr", "-cq", "26" if long else "23"]
    if encoder == "h264_qsv":
        return ["-preset", "fast", "-global_quality", "26" if long else "23"]
    if encoder == "h264_videotoolbox":
        return ["-q:v", "45" if long else "55"]
    # 未知硬件编码器：保守只给 crf（探测候选只有上面三个，正常走不到）。
    return ["-crf", "26" if long else "23"]


async def _encoder_really_works(encoder: str) -> bool:
    """实际试跑一次极小编码，确认编码器在本机真的可用。

    `ffmpeg -encoders` 只说明这个 ffmpeg 构建**编进了**该编码器，不代表
    机器上有对应硬件。例如没有 NVIDIA 显卡的机器同样会列出 h264_nvenc,
    真跑时报 "Error while opening encoder" 失败。因此必须实测。
    试跑带与真实转码一致的质量/preset 参数（hw_encoder_quality_args
    短档），参数本身不被本机驱动支持时也在探测期就排除。
    """
    cmd = [
        FFMPEG,
        "-nostdin",
        "-nostats",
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
        *hw_encoder_quality_args(encoder, 0),
        "-pix_fmt",
        "yuv420p",
        "-f",
        "null",
        "-",
    ]
    try:
        rc, _, stderr = await run_subprocess(cmd, timeout=30, stdout=asyncio.subprocess.DEVNULL)
    except Exception:
        return False
    if rc != 0:
        logger.debug(
            f"硬件编码器 {encoder} 实测不可用(rc={rc}): "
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

    白名单：AAC（LC/HE-AAC/HE-AACv2）≤2 声道、MP3 ≤2 声道
    （用户 2026-12-25 改定：只按自己客户端为准，MP3 与 HE-AACv2
    样本均实测自动播放有声，不管其他客户端）。
    多声道/杜比/Opus 等重编码；AAC profile 探不到保守重编码。
    """
    if not (0 < result.audio_channels <= 2):
        return False
    if result.audio_codec == "mp3":
        return True
    return result.audio_codec == "aac" and result.audio_profile in ("LC", "HE-AAC", "HE-AACv2")


def audio_reencode_args(result: ProbeResult) -> list[str]:
    """重编码目标按源码率/声道自适应（审查复核音频专项）。

    此前统一 AAC 双声道 192k：高码率源降质、低码率源体积变大音质
    不升、单声道上混浪费、5.1 降混丢环绕。现在：声道 min(2, 源)
    （单声道不 upmix，多声道降混立体声）；码率按源 clamp——立体声
    64–256k、单声道 48–128k，源码率探不到用 192k/96k；多声道源
    降混给 256k 保留更多信息。
    """
    channels = 1 if result.audio_channels == 1 else 2
    src_kbps = result.audio_bit_rate // 1000 if result.audio_bit_rate > 0 else 0
    if channels == 1:
        kbps = min(max(src_kbps, 48), 128) if src_kbps else 96
    elif result.audio_channels > 2:
        kbps = 256
    else:
        kbps = min(max(src_kbps, 64), 256) if src_kbps else 192
    return ["-c:a", "aac", "-ac", str(channels), "-b:a", f"{kbps}k"]
