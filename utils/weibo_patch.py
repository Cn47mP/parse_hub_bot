"""Compatibility for non-media Weibo page cards in parsehub 2.4.2.

A status can contain both pictures and a page_info link card without
object_type/media_info. ParseHub otherwise raises KeyError before it gets
as far as parsing the pictures. Leave actual media cards to the original parser.
"""

from functools import wraps
from typing import Any

from parsehub.parsers.parser.weibo import WeiboParser
from parsehub.provider_api.weibo import MediaType, PageInfo, PicInfo
from parsehub.types import LivePhotoRef

_patched = False


def _patch_live_photo_static_image() -> None:
    """修正微博实况照片的「静态图」来源。

    parsehub 的微博解析器构造 LivePhotoRef 时把 `thumb_url`（约 135x180 的缩略图）
    当成静态图 url，并把 ext 写死为 "mov"。结果下载到的静态图是低清缩略图、还被
    误判成视频源（ffprobe 报 jpeg_pipe / 无时长），并会让实况照片封面糊、处理链跑偏。

    真正的全尺寸静态图在 `PicInfo.largest`，动图视频在 `video`（解析器已用
    `media_url` 作为 video_url，不受影响）。这里只把 LIVE_PHOTO 的 `thumb_url`
    （解析器正是拿它当 url）改为返回 `largest.url`，让静态图恢复全尺寸。
    """
    if getattr(PicInfo, "_ph_thumb_patched", False):
        return
    _orig_thumb = PicInfo.thumb_url.fget

    @property
    @wraps(_orig_thumb)
    def thumb_url(self: PicInfo) -> str | None:  # type: ignore[no-redef]
        try:
            if self.type == MediaType.LIVE_PHOTO and self.largest and self.largest.url:
                return self.largest.url
        except Exception:
            pass
        return _orig_thumb(self)

    PicInfo.thumb_url = thumb_url
    PicInfo._ph_thumb_patched = True  # type: ignore[attr-defined]


def _patch_live_photo_ext() -> None:
    """修正微博实况照片静态图的扩展名。

    解析器把 LivePhotoRef.ext 写死为 "mov"，但静态图 url 其实是 .jpg（见上）。
    下载会按 ext 取名，得到 "xxx.mov"（内容却是 JPEG），发送照片时 Telegram 会报
    400 PHOTO_EXT_INVALID（照片扩展名非法）。这里在解析完成后把「url 指向图片」的
    LivePhotoRef.ext 改回真实图片扩展名（jpg/jpeg/png/webp），让下载得到正确后缀。
    """
    if getattr(WeiboParser, "_ph_ext_patched", False):
        return
    _orig_do_parse = WeiboParser._do_parse

    @wraps(_orig_do_parse)
    async def _do_parse(self: WeiboParser, raw_url: str):  # type: ignore[no-redef]
        result = await _orig_do_parse(self, raw_url)
        for media in getattr(result, "media", None) or []:
            if isinstance(media, LivePhotoRef):
                url = (media.url or "").lower().split("?", 1)[0]
                for suffix in ("jpg", "jpeg", "png", "webp"):
                    if url.endswith("." + suffix):
                        media.ext = suffix
                        break
        return result

    WeiboParser._do_parse = _do_parse
    WeiboParser._ph_ext_patched = True  # type: ignore[attr-defined]


def apply() -> None:
    """Idempotently allow non-media cards without changing media parsing."""
    global _patched
    if _patched:
        return

    _patch_live_photo_static_image()
    _patch_live_photo_ext()

    original_parse = PageInfo.parse.__func__
    known_types = {item.value for item in MediaType}

    @wraps(original_parse)
    def parse(cls: type[PageInfo], data: dict[str, Any]) -> PageInfo:
        if data.get("object_type") not in known_types and not data.get("media_info"):
            return cls(page_pic=data.get("page_pic"), short_url=data.get("short_url"))
        return original_parse(cls, data)

    PageInfo.parse = classmethod(parse)
    _patched = True
