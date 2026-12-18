"""封面处理：封面预下载与按视频比例裁切对齐。

从 plugins/parse/sender.py 拆出（步骤 2），只搬移不改行为；
2026-12-12 改策略：比例偏差再大也裁切保留，不再丢弃封面。
2026-12-19 性能批：多封面并行预下载、共享 HTTP 客户端、
按视频比例一次裁切到位（不再先下载再裁切重做）。
第六批：预下载实现移 services/covers.py（pipeline 解析后与下载
并行启动），这里只保留比例偏差工具与兼容 re-export。
"""

from services.covers import prefetch_covers as _prefetch_covers

__all__ = ["_aspect_mismatch", "_prefetch_covers"]


def _aspect_mismatch(cover_w: int, cover_h: int, video_w: int, video_h: int) -> float:
    """返回封面与视频长宽比的相对偏差(0 表示完全一致); 信息不全返回 0。"""
    if not (cover_w and cover_h and video_w and video_h):
        return 0.0
    cover_ratio = cover_w / cover_h
    video_ratio = video_w / video_h
    return abs(cover_ratio - video_ratio) / video_ratio
