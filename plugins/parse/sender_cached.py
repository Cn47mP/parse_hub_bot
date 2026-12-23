"""缓存发送：从 file_id 缓存直接发送（单条 / 多条）。

从 plugins/parse/sender.py 拆出（步骤 2），只搬移不改行为。
"""

from itertools import batched

from pyrogram.types import InputRichMessage

from log import logger
from plugins.helpers import build_caption_by_str
from plugins.parse.cache import build_cached_media_group, safe_cover_file_id, split_article_text
from plugins.parse.rich import cached_rich_media_blocks, rich_caption_blocks
from plugins.parse.sender_core import MessageSender
from plugins.parse.sender_modes import send_rich_media
from services import CacheEntry, CacheMedia, CacheMediaType
from utils.helpers import PartialSendError

logger = logger.bind(name="ParseSender")


async def send_cached(sender: MessageSender, entry: CacheEntry, url: str, *, custom_content: str = "") -> None:
    """从 file_id 缓存直接发送，跳过解析/下载/转码。"""
    logger.debug(f"缓存发送: media={entry.media}")
    if entry.article_plain:
        # 文章配图+文本形态：与首次发送一致——配图 caption 只有标题，
        # 全文按同一分块补发文本块（批次 B #3）。
        title = (entry.parse_result.title or "").strip()
        caption = f"**{title}**" if title and not sender.config.hide_title else ""
        if entry.media:
            if len(entry.media) == 1:
                await send_cached_single(
                    sender, entry.media[0], caption, video_cover=sender.config.video_cover
                )
            else:
                await send_cached_multi(
                    sender, entry.media, caption, video_cover=sender.config.video_cover
                )
        for chunk in split_article_text(entry.article_text):
            await sender.text_no_preview(chunk)
        if not entry.media and not entry.article_text:
            await sender.text_no_preview(caption or url)
        return
    caption = build_caption_by_str(
        entry.parse_result.title,
        entry.parse_result.content,
        url,
        entry.telegraph_url,
        hide_source=sender.config.hide_source,
        custom_content=custom_content,
        hide_title=sender.config.hide_title,
        hide_desc=sender.config.hide_desc,
        rich=entry.rich,
    )

    if entry.rich:
        await sender.rich_message(rich_message=InputRichMessage(markdown=caption))
        return

    if entry.telegraph_url:
        await sender.text_with_preview_above(caption)
        return

    if not entry.media:
        await sender.text_no_preview(caption)
        return

    if sender.config.rich_media_mode and entry.rich_media:
        try:
            caption_blocks = rich_caption_blocks(
                entry.parse_result.title,
                entry.parse_result.content,
                url,
                sender.config,
                custom_content=custom_content,
            )
            await send_rich_media(
                sender, cached_rich_media_blocks(entry.media), caption_blocks, slideshow=sender.config.rich_slideshow
            )
            return
        except PartialSendError as e:
            logger.warning(f"富文本缓存部分发送后失败（已发 {e.sent_count} 条）, 不退回重发: {e}")
            return
        except Exception as e:
            logger.warning(f"富文本缓存发送失败, 退回常规发送: {e}")

    if len(entry.media) == 1:
        await send_cached_single(sender, entry.media[0], caption, video_cover=sender.config.video_cover)
    else:
        await send_cached_multi(sender, entry.media, caption, video_cover=sender.config.video_cover)


async def send_cached_single(sender: MessageSender, m: CacheMedia, caption: str, *, video_cover: bool) -> None:
    """从缓存发送单个媒体。"""
    match m.type:
        case CacheMediaType.PHOTO:
            await sender.upload_photo()
            await sender.photo(m.file_id, caption=caption)
        case CacheMediaType.VIDEO:
            await sender.upload_video()
            # video_cover= 接受 file_id, 但内部按 FileType.PHOTO 解析; 历史缓存里的 Thumbnail
            # 会让 Tg 报 "Expected PHOTO, got THUMBNAIL", 因此统一经 safe_cover_file_id 校验,
            # 不可用时退回 TG 自动抽帧。
            await sender.streaming_video(
                m.file_id,
                caption=caption,
                video_cover=safe_cover_file_id(m.cover_file_id) if video_cover else None,
                duration=m.duration,
                width=m.width,
                height=m.height,
            )
        case CacheMediaType.ANIMATION:
            await sender.upload_photo()
            await sender.animation(m.file_id, caption=caption)
        case CacheMediaType.AUDIO:
            await sender.upload_audio()
            await sender.audio(m.file_id, caption=caption)
        case CacheMediaType.DOCUMENT:
            await sender.upload_document()
            await sender.force_document(m.file_id, caption=caption)


async def send_cached_multi(sender: MessageSender, media: list[CacheMedia], caption: str, *, video_cover: bool) -> None:
    """从缓存发送多个媒体。"""
    animations = [m for m in media if m.type == CacheMediaType.ANIMATION]
    others = [m for m in media if m.type != CacheMediaType.ANIMATION]

    for ani in animations:
        await sender.upload_photo()
        await sender.animation(ani.file_id, caption=caption if ani == animations[-1] and not others else "")

    media_group = build_cached_media_group(others, video_cover=video_cover)
    for batch in batched(media_group, 10):
        if batch[-1] == media_group[-1]:
            batch[0].caption = caption

        await sender.upload_photo()
        await sender.media_group(list(batch))
