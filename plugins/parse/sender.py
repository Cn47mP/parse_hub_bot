"""发送层 re-export 薄层（步骤 2 拆分后的兼容入口）。

实现已按职责拆到 sender_core / sender_cover / sender_live /
sender_media / sender_modes / sender_cached，调用方继续从这里 import，
无需改 import 路径。
"""

from plugins.parse.context import GIF_ONLY_SKIP_DOWNLOAD_COUNT_THRESHOLD
from plugins.parse.sender_cached import send_cached, send_cached_multi, send_cached_single
from plugins.parse.sender_core import MAX_RETRIES, MessageSender, PathType, ReplyMediaGroupItem
from plugins.parse.sender_cover import COVER_ASPECT_TOLERANCE, _aspect_mismatch, _prefetch_covers
from plugins.parse.sender_live import build_live_photo_items, send_as_live_photos
from plugins.parse.sender_media import (
    build_gif_button,
    build_input_media,
    media_input,
    send_media,
    send_multi,
    send_music,
    send_single,
)
from plugins.parse.sender_modes import send_raw, send_rich_media, send_zip
from services.media import fetch_thumb
from utils.tg_live_photo import send_live_photos

__all__ = [
    "COVER_ASPECT_TOLERANCE",
    "GIF_ONLY_SKIP_DOWNLOAD_COUNT_THRESHOLD",
    "MAX_RETRIES",
    "MessageSender",
    "PathType",
    "ReplyMediaGroupItem",
    "_aspect_mismatch",
    "_prefetch_covers",
    "build_gif_button",
    "build_input_media",
    "build_live_photo_items",
    "fetch_thumb",
    "media_input",
    "send_as_live_photos",
    "send_cached",
    "send_cached_multi",
    "send_cached_single",
    "send_live_photos",
    "send_media",
    "send_multi",
    "send_music",
    "send_raw",
    "send_rich_media",
    "send_single",
    "send_zip",
]
