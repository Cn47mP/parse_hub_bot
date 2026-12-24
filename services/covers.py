"""视频封面预下载：解析出结果后即可与下载/处理并行，不等发送前。

原在 plugins/parse/sender_cover.py；第六批移到 services 层，
pipeline 解析步完成后立即启动封面任务，与下载、转码重叠，
发送时直接用现成的本地封面（富媒体模式同样复用，不再重下）。
"""

import asyncio
from collections.abc import Sequence
from pathlib import Path

import httpx
from parsehub.types import AnyMediaRef

from log import logger
from services.media import ProcessedMedia, fetch_thumb, is_twimg_url, make_thumb

logger = logger.bind(name="Covers")

# 封面是可选装饰：并发与总耗时都要有界，慢封面不得拖住发送
# （批次 C #10 顺手修，批次 D 不必再碰 covers 并发）。
COVER_CONCURRENCY = 4
COVER_TOTAL_DEADLINE = 30.0


async def prefetch_covers(
    media_refs: Sequence[AnyMediaRef],
    processed_list: Sequence[ProcessedMedia],
    tmpdir: Path,
    *,
    deadline: float = COVER_TOTAL_DEADLINE,
    only_indices: set[int] | None = None,
) -> dict[int, str]:
    """把视频封面 URL 预下载为本地 JPEG 再上传。

    返回 {媒体下标: 本地路径}。此前按 URL 建键：多段视频共用
    同一 thumb_url 但比例不同（横竖混排分P）时后者覆盖前者，
    前者拿到按后者比例裁切的封面（批次 C #10）。

    Telegram 服务端直接去抓远程 URL 拉封面不可靠: 会触发 WEBPAGE_CURL_FAILED,
    且实测同一视频用 URL 封面发出后客户端不自动播放, 改成本地封面即正常。

    封面比例与视频不一致时一律按视频比例中心裁切对齐, 不再丢弃:
    平台封面常被裁成别的比例(抖音 9:16 竖屏视频封面是 ~4:3 横图,
    偏差约 137%), 以前偏差超 40% 就丢弃改用 TG 抽首帧, 但首帧常是
    黑场/转场, 没封面的视频在聊天里很难看。中心裁切取封面中间一条
    (如 439x330 裁 9:16 得约 186x330), 主体通常居中, 效果可接受。
    只有封面下载失败时才不传封面, 交给 Telegram 自动抽取首帧。

    裁切比例优先取处理后媒体的源宽高（processed_list 对应下标），
    预下载与下载并行时尚无 processed 时取 ref 宽高；发送构建时
    再按实际探得尺寸 recrop_cover 校正（旋转/裁切转码后比例变）。
    """
    jobs: list[tuple[int, str, float | None]] = []
    for idx, ref in enumerate(media_refs):
        if only_indices is not None and idx not in only_indices:
            continue
        url = getattr(ref, "thumb_url", None)
        if not url:
            continue
        video_w = getattr(ref, "width", 0) or 0
        video_h = getattr(ref, "height", 0) or 0
        if idx < len(processed_list):
            src = processed_list[idx].source
            video_w = getattr(src, "width", 0) or video_w
            video_h = getattr(src, "height", 0) or video_h
        aspect = video_w / video_h if video_w and video_h else None
        jobs.append((idx, str(url), aspect))
    if not jobs:
        return {}

    semaphore = asyncio.Semaphore(COVER_CONCURRENCY)

    async with httpx.AsyncClient(timeout=15, follow_redirects=False, trust_env=False) as client:

        async def fetch_one(idx: int, url: str, aspect: float | None) -> str | None:
            async with semaphore:
                # twimg 无 AAAA、直连 NAT64 滴速：不复用直连共享客户端，
                # 让 fetch_thumb 自建走 WARP 的客户端。
                shared = None if is_twimg_url(url) else client
                return await fetch_thumb(url, tmpdir / f"_cover_{idx}.jpg", aspect=aspect, client=shared)

        tasks = [asyncio.create_task(fetch_one(idx, url, aspect)) for idx, url, aspect in jobs]
        done, pending = await asyncio.wait(tasks, timeout=deadline)
        for task in pending:
            task.cancel()
        if pending:
            logger.warning(f"封面预下载超时放弃 {len(pending)}/{len(tasks)} 张，不拖住发送")
            await asyncio.gather(*pending, return_exceptions=True)

    covers: dict[int, str] = {}
    for (idx, url, aspect), task in zip(jobs, tasks, strict=True):
        if task not in done or task.cancelled():
            continue
        local = task.result()
        if not local:
            logger.warning(f"封面下载失败, 该视频改用 TG 自动抽取首帧: {url}")
            continue
        if aspect:
            logger.info(f"封面已按视频比例裁切对齐: {url} aspect={aspect:.3f}")
        covers[idx] = local
    return covers


async def recrop_cover(cover_path: str, width: int, height: int) -> str:
    """发送构建时按处理后实际宽高再校正封面比例。

    预下载时只能按 ref/源尺寸裁；转码旋转/裁切后实际比例变了，
    封面会被 TG 拉伸。偏差 ≤2% 原样返回，否则中心裁切到新文件。
    """
    if not width or not height:
        return cover_path
    aspect = width / height
    try:
        from PIL import Image

        with Image.open(cover_path) as img:
            cur = img.width / img.height if img.height else 0
        if cur and abs(cur - aspect) / aspect <= 0.02:
            return cover_path
    except Exception:
        return cover_path
    out = Path(cover_path).with_name(f"{Path(cover_path).stem}_r{width}x{height}.jpg")
    result = await asyncio.to_thread(make_thumb, cover_path, out, aspect=aspect)
    return result or cover_path


async def fetch_missing_covers(
    media_refs: Sequence[AnyMediaRef],
    processed_list: Sequence[ProcessedMedia],
    cover_map: dict[int, str] | None,
    tmpdir: Path,
) -> dict[int, str]:
    """预下载缺失的封面发送构建时现下回退（审查复核 C15）。

    预下载并发 4+30 秒截止，多分P慢 CDN 会大面积丢封面且此前
    不再现下（上游是发送时现下）。回退再给一轮短截止并行现下，
    仍失败才交 TG 抽帧；已预下载好的不重下。
    """
    covers = dict(cover_map or {})
    missing = {
        idx
        for idx, ref in enumerate(media_refs)
        if idx not in covers and getattr(ref, "thumb_url", None)
    }
    if not missing:
        return covers
    covers.update(
        await prefetch_covers(
            media_refs, processed_list, tmpdir, deadline=10.0, only_indices=missing
        )
    )
    return covers
