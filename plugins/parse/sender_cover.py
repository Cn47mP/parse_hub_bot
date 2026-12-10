"""封面处理：长宽比校验（0.40 阈值）与封面预下载。

从 plugins/parse/sender.py 拆出（步骤 2），只搬移不改行为。
"""

from collections.abc import Sequence
from pathlib import Path

from PIL import Image
from parsehub.types import AnyMediaRef

from log import logger
from services.media import ProcessedMedia, fetch_thumb, make_thumb

logger = logger.bind(name="ParseSender")


# 封面长宽比与视频长宽比的相对偏差超过该比例就不传封面(改用 TG 抽帧)。
# 抖音封面常被裁成 ~4:3 横图(实测 439x330 / 320x240), 贴到 9:16 竖屏视频上约 136% 偏差,
# 必丢弃。竖图 3:4(33%)、2:3(18%) 与 9:16 接近, 交给 Telegram 裁切即可, 应保留。
# 故阈值取 0.40: 放过竖图各类比例, 拦住横图。
COVER_ASPECT_TOLERANCE = 0.40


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

    下载失败、或封面长宽比与视频长宽比明显不符(平台裁图)时都不传封面,
    交给 Telegram 自动抽取首帧, 避免封面被拉伸变形。
    """
    covers: dict[str, str] = {}
    for idx, ref in enumerate(media_refs):
        url = getattr(ref, "thumb_url", None)
        if not url:
            continue
        video_w = getattr(ref, "width", 0) or 0
        video_h = getattr(ref, "height", 0) or 0
        # 先不带裁切下载一次, 得到封面真实尺寸后再判断偏差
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
        if diff > COVER_ASPECT_TOLERANCE:
            logger.info(
                f"封面比例偏差过大, 改用 TG 抽帧: cover={cover_w}x{cover_h} "
                f"video={video_w}x{video_h} 偏差={diff:.1%}"
            )
            Path(local).unlink(missing_ok=True)
            continue

        # 偏差可接受 -> 按视频比例裁切后重新生成, 避免 TG 拉伸铺满
        if diff > 0:
            cropped = make_thumb(local, local, aspect=video_w / video_h)
            if cropped:
                with Image.open(cropped) as img2:
                    logger.info(
                        f"封面已裁切对齐视频比例: {cover_w}x{cover_h} -> "
                        f"{img2.width}x{img2.height} (video {video_w}x{video_h}, 偏差={diff:.1%})"
                    )
                covers[str(url)] = cropped
                continue

        covers[str(url)] = local
    return covers
