from __future__ import annotations

import asyncio
import io
from dataclasses import dataclass
from pathlib import Path

import httpx
from easy_ai18n import PreLocaleSelector
from parsehub.types import AnyMediaFile, DownloadResult, LivePhotoFile, ProgressUnit, VideoFile
from PIL import Image

from core import bs
from log import logger
from utils.helpers import gather_cancel_others, sniff_media_format, to_list
from utils.media_probe import cached_probe, probe_file
from utils.media_processing_unit import MediaProcessingUnit
from utils.media_transcode_runner import TranscodeLimiter, set_default_limiter
from utils.media_video import VideoProcessor
from utils.url_safety import host_matches_suffixes, stream_public_get

# 转码槽位与分道队列分开限流：固定 1 槽（§15.12，视频道并发 2、转码 1，
# 图片道与转码完全独立）。进程内所有 MediaProcessingUnit 共用这一个 limiter，
# 并设为默认 limiter，/admin 面板的转码状态读的就是它。
TRANSCODE_LIMITER = set_default_limiter(TranscodeLimiter(max_slots=1))

# thumb 下载上限（审计第三批 #21）：封面原图再大也用不上，20MB 足够。
MAX_THUMB_BYTES = 20 * 1024 * 1024


@dataclass
class ProcessedMedia:
    source: AnyMediaFile
    output_paths: list[Path] | None = None
    output_dir: Path | None = None
    as_photos: bool = False


def crop_to_aspect(img: Image.Image, target_ratio: float) -> Image.Image:
    """按目标长宽比中心裁切(不缩放), 避免 TG 把封面拉伸铺满视频框。

    target_ratio = width / height。偏差小于 2% 视为一致, 原样返回。
    """
    if target_ratio <= 0:
        return img
    cur = img.width / img.height
    if abs(cur - target_ratio) / target_ratio < 0.02:
        return img
    if cur > target_ratio:
        # 太宽 -> 裁左右
        new_w = int(round(img.height * target_ratio))
        if new_w >= img.width:
            return img
        left = (img.width - new_w) // 2
        return img.crop((left, 0, left + new_w, img.height))
    # 太高 -> 裁上下
    new_h = int(round(img.width / target_ratio))
    if new_h >= img.height:
        return img
    top = (img.height - new_h) // 2
    return img.crop((0, top, img.width, top + new_h))


def make_thumb(
    src: bytes | str | Path,
    out_path: str | Path,
    *,
    aspect: float | None = None,
) -> str | None:
    """压到 TG thumb 规格(≤320px JPEG), 失败返回 None。

    aspect 给定时(w/h), 先按该比例中心裁切再缩放, 使封面与视频同比例。
    """
    try:
        img = Image.open(io.BytesIO(src) if isinstance(src, bytes) else src).convert("RGB")
        if aspect:
            img = crop_to_aspect(img, aspect)
        img.thumbnail((320, 320))
        img.save(out_path, "JPEG", quality=85)
        return str(out_path)
    except Exception as e:
        logger.debug(f"缩略图处理失败: {e}")
        return None


def is_twimg_url(url: str) -> bool:
    """X/Twitter 媒体 CDN：无 AAAA，生产机直连走 NAT64 滴速/超时，
    缩略图与封面同样默认走 WARP（与平台代理默认一致）。"""
    return host_matches_suffixes(url, ("twimg.com",))


async def fetch_thumb(
    url: str,
    out_path: str | Path,
    *,
    aspect: float | None = None,
    client: httpx.AsyncClient | None = None,
) -> str | None:
    """下载缩略图并压到 TG thumb 规格, 失败返回 None。aspect 同 make_thumb。

    client 给定时复用连接（多封面并行预下载共享一个客户端）；
    PIL 处理放线程池不堵事件循环。
    """
    try:
        # thumb 只需 ≤320px，响应超过上限必是异常/非图片，流式读并截断
        content = b""
        if client is not None:
            async with stream_public_get(client, url) as resp:
                resp.raise_for_status()
                async for chunk in resp.aiter_bytes(64 * 1024):
                    content += chunk
                    if len(content) > MAX_THUMB_BYTES:
                        raise ValueError("thumb 响应超过大小上限")
        else:
            proxy = (bs.pixiv_proxy or None) if is_twimg_url(url) else None
            async with httpx.AsyncClient(
                timeout=15, follow_redirects=False, trust_env=False, proxy=proxy
            ) as own_client:
                async with stream_public_get(own_client, url) as resp:
                    resp.raise_for_status()
                    async for chunk in resp.aiter_bytes(64 * 1024):
                        content += chunk
                        if len(content) > MAX_THUMB_BYTES:
                            raise ValueError("thumb 响应超过大小上限")
        return await asyncio.to_thread(make_thumb, content, out_path, aspect=aspect)
    except Exception as e:
        logger.warning(f"缩略图获取失败, 跳过({url}): {e}")
        return None


def _source_info(processed: ProcessedMedia) -> tuple[int, int, int]:
    return processed.source.width, processed.source.height, getattr(processed.source, "duration", 0)


def resolve_media_info(processed: ProcessedMedia, file_path: str) -> tuple[int, int, int]:
    """获取媒体的宽、高、时长（同步版）。

    只有视频/实况的宽高时长会被发送层用到；图片/动图/音乐直接用源
    信息，不再白探一遍文件（第六批）。视频优先读 ffprobe memo
    （处理阶段已探过，零成本）；未命中回退源信息，不再同步 cv2
    阻塞事件循环。需要现探时用 resolve_media_info_async。
    """
    if not isinstance(processed.source, VideoFile | LivePhotoFile):
        return _source_info(processed)
    if processed.output_paths:
        probe = cached_probe(Path(file_path))
        if probe is not None and probe.video_width and probe.video_height:
            return probe.video_width, probe.video_height, int(probe.duration or 0)
    return _source_info(processed)


async def resolve_media_info_async(processed: ProcessedMedia, file_path: str) -> tuple[int, int, int]:
    """resolve_media_info 的异步版：视频现探走 memo 化 ffprobe 子进程，
    不阻塞事件循环；探不到/失败回退源信息（旧 cv2 同步读已退役：
    个别文件 cv2 打不开会抛错 abort 上传，ffprobe 无此问题）。"""
    if not isinstance(processed.source, VideoFile | LivePhotoFile) or not processed.output_paths:
        return _source_info(processed)
    try:
        probe = await probe_file(Path(file_path))
    except Exception as e:
        logger.warning(f"ffprobe 读取失败，回退源信息({file_path}): {e}")
        return _source_info(processed)
    if probe.video_width and probe.video_height:
        return probe.video_width, probe.video_height, int(probe.duration or 0)
    return _source_info(processed)


def progress(current: int, total: int, unit: ProgressUnit, _t: PreLocaleSelector) -> str | None:
    if unit == "bytes":
        if total <= 0:
            return None

        text = _t(f"下 载 中... | {current * 100 / total:.0f}%")
        if round(current * 100 / total, 1) % 25 == 0:
            return str(text)
    else:
        text = _t(f"下 载 中... | {current}/{total}")
        if (current + 1) % 3 == 0 or (current + 1) == total:
            return str(text)
    return None


# 下载到的是错误页/JSON 而非媒体的判定上限：≤1KB 且内容非媒体
# （magic 未知且 ffprobe 探不到 format/stream）的，是上游回退层
# 把死链的错误响应（实测 38 字节 {"code":-404,...}）当媒体下载
# 下来的假成功，重下多少次都是同一份错误响应（批次 D #14：
# 不再只认 Unsupported 文案——改名 .mp3 的 JSON 会被音频分支
# 直通、PIL 报错文案也各异，都靠内容判定）。
_TINY_NON_MEDIA_MAX_BYTES = 1024


def _tiny_head(path: Path) -> tuple[int, bytes] | None:
    """(大小, 头部字节)；非 ≤1KB 小文件或读失败返回 None。"""
    try:
        size = path.stat().st_size
        if size > _TINY_NON_MEDIA_MAX_BYTES:
            return None
        with path.open("rb") as f:
            return size, f.read(1024)
    except OSError:
        return None


def _is_tiny_non_media(path: Path, err: BaseException | None = None) -> bool:
    """同步版（magic 判定）：≤1KB 且 magic 未知即非媒体。

    err 参数保留兼容旧调用，但不再只认 Unsupported 文案。
    合法小 mp3（ID3/帧同步）/小图 magic 已知，不误判；magic
    未知但 ffprobe 能探到流的 exotic 小文件由异步版放行。
    """
    del err
    info = _tiny_head(path)
    if info is None:
        return False
    return sniff_media_format(info[1]) is None


async def is_tiny_non_media(path: Path) -> bool:
    """异步版：magic 未知时再 ffprobe 确认探不到 format/stream。

    只对 ≤1KB 文件调用，探一次的成本可忽略；处理阶段已探过的
    文件读 memo（cached_probe）不重复探。probe 基础设施本身
    失败时不判永久（False），避免 ffprobe 故障误杀。
    """
    info = _tiny_head(path)
    if info is None:
        return False
    if sniff_media_format(info[1]) is not None:
        return False
    probe = cached_probe(path)
    if probe is None:
        try:
            probe = await probe_file(path)
        except Exception as e:
            logger.warning(f"tiny 文件 ffprobe 失败，不判永久({path}): {e}")
            return False
    # ffprobe 会按扩展名硬凑 demuxer：JSON 改名 .jpg 也能探出
    # format=image2 / mjpeg 流但宽高为 0，那不是真媒体。要求
    # 音频编码或有真实尺寸的视频流才算探到媒体。
    if probe.audio_codec:
        return False
    if probe.has_video and probe.video_width > 0 and probe.video_height > 0:
        return False
    return True


# 旧名别名：pipeline raw/zip 路径与本模块共用同一判定
_is_tiny_non_media_async = is_tiny_non_media


def _mark_tiny_permanent(path: Path) -> None:
    # gather 子任务里标记，靠 parser 的共享 holder 回传父任务
    # （bool ContextVar 在子任务 set 不回传，批次 B 已修）。
    from services.parser import mark_permanent_failure

    mark_permanent_failure()
    logger.warning(f"下载到非媒体小文件(疑似死链错误响应), 判定永久失败: {path}")


async def process_media_files(
    download_result: DownloadResult,
    *,
    slideshow_keep_music: bool = False,
    hdr_passthrough: bool = False,
) -> list[ProcessedMedia]:
    """对下载结果中的媒体文件进行处理，返回 ProcessedMedia 列表"""
    processed_dir = download_result.output_dir.joinpath("processed")
    processor = MediaProcessingUnit(
        processed_dir,
        segment_height=1920,
        logger=logger.bind(name="MediaProcessor").info,
        autoplay_safe_transcode=bs.autoplay_safe_transcode,
        skip_max_duration=bs.autoplay_skip_transcode_max_duration,
        skip_max_size=bs.autoplay_skip_transcode_max_size,
        transcode_limiter=TRANSCODE_LIMITER,
        slideshow_keep_music=slideshow_keep_music,
        hdr_passthrough=hdr_passthrough,
    )
    media_files = to_list(download_result.media)
    logger.debug(f"开始媒体处理: 文件数={len(media_files)}, output_dir={processed_dir}")
    # 图片与视频分开信号量（批次 D #17）：旧版共用 3 路，3 个视频
    # 占满后图片全堵在等转码槽的视频后面（转码槽只有 1 个，其余
    # 视频纯等）。图片 3 路、视频 2 路（1 转码 + 1 探/预处理），
    # 转码仍由 TranscodeLimiter 串行；gather 保序与取消语义不变。
    # 实况照片处理的是静态图、动图/音乐走图片侧，都不占视频路。
    image_semaphore = asyncio.Semaphore(3)
    video_semaphore = asyncio.Semaphore(2)

    async def process_one(media_file: AnyMediaFile) -> ProcessedMedia:
        # 起 ffmpeg 的实况/动图走视频路，不与转码抢图片名额（C19）
        semaphore = (
            video_semaphore
            if type(media_file).__name__ in {"VideoFile", "LivePhotoFile", "AniFile"}
            else image_semaphore
        )
        async with semaphore:
            logger.debug(f"处理文件: {media_file.path}")
            path = Path(media_file.path)
            # tiny 非媒体预检：改名 .mp3 的 JSON 等会被处理器直通
            # 假成功，必须在处理前按内容拦下并标永久。
            if await is_tiny_non_media(path):
                _mark_tiny_permanent(path)
                err = ValueError(f"Unsupported media type: {path}")
                err.non_retryable = True  # type: ignore[attr-defined]
                raise err
            try:
                result = await processor.process(media_file.path)
            except ValueError as e:
                # 预检时 probe 基础设施失败放行、处理器又报
                # Unsupported 且 magic 未知：仍是死链错误响应。
                if str(e).startswith("Unsupported media type") and _is_tiny_non_media(path, e):
                    _mark_tiny_permanent(path)
                raise
            logger.debug(f"处理结果: output_paths={result.output_paths}")
            return ProcessedMedia(media_file, result.output_paths, result.temp_dir, result.as_photos)

    # 任一失败取消其余：不再与其余转码/目录清理竞态（审计第五批 #4）
    processed_list = await gather_cancel_others(*(process_one(m) for m in media_files))
    logger.debug(f"媒体处理完成: 处理数={len(processed_list)}")
    return processed_list


async def process_slideshow_only(download_result: DownloadResult) -> list[ProcessedMedia]:
    """raw 模式的最小处理：只做轮播判定与拆帧，其余原样直通。

    轮播视频（≤5fps）拆成帧图 as_photos，发送层以 document 组发；
    普通视频/图片/实况不转码不转换，保留原文件。keep_music 时
    调用方不走这里（保留原视频文件）。
    """
    processed_dir = download_result.output_dir.joinpath("processed")
    processed_dir.mkdir(parents=True, exist_ok=True)
    processor = VideoProcessor(
        processed_dir,
        logger=logger.bind(name="MediaProcessor").info,
        transcode_limiter=TRANSCODE_LIMITER,
    )
    result: list[ProcessedMedia] = []
    for media_file in to_list(download_result.media):
        frames = None
        if isinstance(media_file, VideoFile):
            frames = await processor.extract_slideshow_frames(Path(media_file.path))
        if frames:
            result.append(ProcessedMedia(media_file, frames, None, True))
        else:
            result.append(ProcessedMedia(media_file, [Path(media_file.path)]))
    return result
