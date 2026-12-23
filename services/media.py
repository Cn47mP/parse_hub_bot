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
from utils.helpers import gather_cancel_others, to_list
from utils.media_probe import cached_probe, probe_file
from utils.media_processing_unit import MediaProcessingUnit
from utils.media_transcode_runner import TranscodeLimiter, set_default_limiter
from utils.media_video import VideoProcessor

# 转码槽位与分道队列分开限流：固定 1 槽（§15.12，视频道并发 2、转码 1，
# 图片道与转码完全独立）。进程内所有 MediaProcessingUnit 共用这一个 limiter，
# 并设为默认 limiter，/queuestatus 的转码状态读的就是它。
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
            async with client.stream("GET", url) as resp:
                resp.raise_for_status()
                async for chunk in resp.aiter_bytes(64 * 1024):
                    content += chunk
                    if len(content) > MAX_THUMB_BYTES:
                        raise ValueError("thumb 响应超过大小上限")
        else:
            async with httpx.AsyncClient(timeout=15, follow_redirects=True, trust_env=False) as own_client:
                async with own_client.stream("GET", url) as resp:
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


# 下载到的是错误页/JSON 而非媒体的判定上限：真实媒体（哪怕小图）走图片/
# 视频/音频分支，不会落到 Unsupported；落到 Unsupported 且不超过 1KB 的，
# 是上游回退层把死链的错误响应（实测 38 字节 {"code":-404,...}）当媒体
# 下载下来的假成功，重下多少次都是同一份错误响应。
_TINY_NON_MEDIA_MAX_BYTES = 1024


def _is_tiny_non_media(path: Path, err: BaseException) -> bool:
    if not (isinstance(err, ValueError) and str(err).startswith("Unsupported media type")):
        return False
    try:
        return path.stat().st_size <= _TINY_NON_MEDIA_MAX_BYTES
    except OSError:
        return False


async def process_media_files(
    download_result: DownloadResult, *, slideshow_keep_music: bool = False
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
    )
    media_files = to_list(download_result.media)
    logger.debug(f"开始媒体处理: 文件数={len(media_files)}, output_dir={processed_dir}")
    # 图集内并行处理（限 3 路防与转码抢 CPU），gather 保序；
    # 视频转码仍由 TranscodeLimiter 串行，不受影响。
    semaphore = asyncio.Semaphore(3)

    async def process_one(media_file: AnyMediaFile) -> ProcessedMedia:
        async with semaphore:
            logger.debug(f"处理文件: {media_file.path}")
            try:
                result = await processor.process(media_file.path)
            except ValueError as e:
                if _is_tiny_non_media(Path(media_file.path), e):
                    # 死链假成功下载的错误响应：永久失败，队列不要 1/5/15min 重试。
                    # 这里在 gather 子任务里标记，靠 parser 的共享 holder
                    # 回传父任务（bool ContextVar 在子任务 set 不回传）。
                    from services.parser import mark_permanent_failure

                    mark_permanent_failure()
                    logger.warning(f"下载到非媒体小文件(疑似死链错误响应), 判定永久失败: {media_file.path}")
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
