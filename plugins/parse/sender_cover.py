"""封面处理：封面预下载与按视频比例裁切对齐。

从 plugins/parse/sender.py 拆出（步骤 2），只搬移不改行为；
2026-12-12 改策略：比例偏差再大也裁切保留，不再丢弃封面。
"""

from collections.abc import Sequence
from pathlib import Path

from PIL import Image
from parsehub.types import AnyMediaRef

from log import logger
from services.media import ProcessedMedia, fetch_thumb, make_thumb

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
    """
    covers: dict[str, str] = {}
    for idx, ref in enumerate(media_refs):
        url = getattr(ref, "thumb_url", None)
        if not url:
            continue
        video_w = getattr(ref, "width", 0) or 0
        video_h = getattr(ref, "height", 0) or 0
        # 先不带裁切下载一次, 得到封面真实尺寸后再决定裁切
        local = await fetch_thumb(str(url), tmpdir / f"_cover_{idx}.jpg")
        if not local:
            logger.warning(f"封面下载失败, 该视频改用 TG 自动抽取首帧: {url}")
            continue

        try:
            with Image.open(local) as img:
                cover_w, cover_h = img.size
        except Exception:
            covers[str(url)] = local
            continue

        diff = _aspect_mismatch(cover_w, cover_h, video_w, video_h)
        if diff > 0:
            # 按视频比例中心裁切后重新生成, 避免 TG 拉伸铺满
            cropped = make_thumb(local, local, aspect=video_w / video_h)
            if cropped:
                with Image.open(cropped) as img2:
                    logger.info(
                        f"封面已裁切对齐视频比例: {cover_w}x{cover_h} -> "
                        f"{img2.width}x{img2.height} (video {video_w}x{video_h}, 偏差={diff:.1%})"
                    )
                covers[str(url)] = cropped
                continue
            logger.warning(f"封面裁切失败, 原样使用: cover={cover_w}x{cover_h} video={video_w}x{video_h}")

        covers[str(url)] = local
    return covers
