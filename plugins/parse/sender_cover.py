"""封面处理：封面预下载与按视频比例裁切对齐。

从 plugins/parse/sender.py 拆出（步骤 2），只搬移不改行为；
2026-12-12 改策略：比例偏差再大也裁切保留，不再丢弃封面。
2026-12-19 性能批：多封面并行预下载、共享 HTTP 客户端、
按视频比例一次裁切到位（不再先下载再裁切重做）。
"""

import asyncio
from collections.abc import Sequence
from pathlib import Path

import httpx
from parsehub.types import AnyMediaRef

from log import logger
from services.media import ProcessedMedia, fetch_thumb

logger = logger.bind(name="ParseSender")


def _aspect_mismatch(cover_w: int, cover_h: int, video_w: int, video_h: int) -> float:
    """返回封面与视频长宽比的相对偏差(0 表示完全一致); 信息不全返回 0。"""
    if not (cover_w and cover_h and video_w and video_h):
        return 0.0
    cover_ratio = cover_w / cover_h
    video_ratio = video_w / video_h
    return abs(cover_ratio - video_ratio) / video_ratio


async def _prefetch_covers(
    media_refs: Sequence[AnyMediaRef],
    processed_list: Sequence[ProcessedMedia],
    tmpdir: Path,
) -> dict[str, str]:
    """把视频封面 URL 预下载为本地 JPEG 再上传。

    Telegram 服务端直接去抓远程 URL 拉封面不可靠: 会触发 WEBPAGE_CURL_FAILED,
    且实测同一视频用 URL 封面发出后客户端不自动播放, 改成本地封面即正常。

    封面比例与视频不一致时一律按视频比例中心裁切对齐, 不再丢弃:
    平台封面常被裁成别的比例(抖音 9:16 竖屏视频封面是 ~4:3 横图,
    偏差约 137%), 以前偏差超 40% 就丢弃改用 TG 抽首帧, 但首帧常是
    黑场/转场, 没封面的视频在聊天里很难看。中心裁切取封面中间一条
    (如 439x330 裁 9:16 得约 186x330), 主体通常居中, 效果可接受。
    只有封面下载失败时才不传封面, 交给 Telegram 自动抽取首帧。

    多封面并行下载（共享客户端复用连接），已知视频尺寸时下载后
    直接按视频比例裁切生成缩略图，一次到位。
    """
    jobs: list[tuple[int, str, float | None]] = []
    for idx, ref in enumerate(media_refs):
        url = getattr(ref, "thumb_url", None)
        if not url:
            continue
        video_w = getattr(ref, "width", 0) or 0
        video_h = getattr(ref, "height", 0) or 0
        aspect = video_w / video_h if video_w and video_h else None
        jobs.append((idx, str(url), aspect))
    if not jobs:
        return {}

    async with httpx.AsyncClient(timeout=15, follow_redirects=True, trust_env=False) as client:
        results = await asyncio.gather(
            *(
                fetch_thumb(url, tmpdir / f"_cover_{idx}.jpg", aspect=aspect, client=client)
                for idx, url, aspect in jobs
            )
        )

    covers: dict[str, str] = {}
    for (_idx, url, aspect), local in zip(jobs, results, strict=True):
        if not local:
            logger.warning(f"封面下载失败, 该视频改用 TG 自动抽取首帧: {url}")
            continue
        if aspect:
            logger.info(f"封面已按视频比例裁切对齐: {url} aspect={aspect:.3f}")
        covers[url] = local
    return covers
