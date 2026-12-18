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
from services.media import ProcessedMedia, fetch_thumb

logger = logger.bind(name="Covers")


async def prefetch_covers(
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
    直接按视频比例裁切生成缩略图，一次到位。processed_list 仅为
    兼容旧签名保留（裁切比例取 ref 的宽高）。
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
