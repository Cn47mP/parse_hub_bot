"""缓存发送：从 file_id 缓存直接发送（单条 / 多条）。

从 plugins/parse/sender.py 拆出（步骤 2），只搬移不改行为。
批次 C：多条部分成功抛 PartialSendError（调用方不删缓存不
整批重发）、caption 超限分离文本、音频单独发送不静默丢弃、
caption 下标判断不重复挂。
"""

from itertools import batched

from pyrogram.types import InputRichMessage

from log import logger
from plugins.helpers import (
    build_caption_by_str,
    escape_caption_title,
    plan_caption,
    split_text_chunks,
)
from plugins.parse.cache import build_cached_media_group, safe_thumb_file_id, split_article_text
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
        title = (entry.parse_result.title or "").strip()
        caption = f"**{escape_caption_title(title)}**" if title and not sender.config.hide_title else ""
        caption, overflow = plan_caption(caption)
        sent = 0
        try:
            if entry.media:
                if len(entry.media) == 1:
                    await send_cached_single(sender, entry.media[0], caption, video_cover=sender.config.video_cover)
                    sent += 1
                else:
                    await send_cached_multi(sender, entry.media, caption, video_cover=sender.config.video_cover)
                    sent += len(entry.media)
            await sender.overflow_text(overflow)
            for chunk in split_article_text(entry.article_text):
                await sender.text_no_preview(chunk)
                sent += 1
            if not entry.media and not entry.article_text:
                await sender.text_no_preview(caption or url)
        except PartialSendError:
            raise
        except Exception as e:
            if sent:
                raise PartialSendError(f"文章缓存部分发送后失败: {e}", sent_count=sent) from e
            raise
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
        for i, chunk in enumerate(split_text_chunks(caption)):
            if i == 0:
                await sender.text_with_preview_above(chunk)
            else:
                await sender.text_no_preview(chunk)
        return
    if not entry.media:
        for chunk in split_text_chunks(caption):
            await sender.text_no_preview(chunk)
        return

    caption, overflow = plan_caption(caption)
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
            await sender.overflow_text(overflow)
            return
        except PartialSendError:
            raise
        except Exception as e:
            logger.warning(f"富文本缓存发送失败, 退回常规发送: {e}")

    if len(entry.media) == 1:
        await send_cached_single(sender, entry.media[0], caption, video_cover=sender.config.video_cover)
    else:
        await send_cached_multi(sender, entry.media, caption, video_cover=sender.config.video_cover)
    await sender.overflow_text(overflow)


async def send_cached_single(sender: MessageSender, m: CacheMedia, caption: str, *, video_cover: bool) -> None:
    """从缓存发送单个媒体。

    video_cover 参数是 /cfg「视频封面」开关（沿用旧参数名）：开时
    视频封面经 thumb= 带首发 Thumbnail file_id，永不传
    video_cover（破坏自动播放，2026-12-24 真机对照）。
    """
    match m.type:
        case CacheMediaType.PHOTO:
            await sender.upload_photo()
            await sender.photo(m.file_id, caption=caption)
        case CacheMediaType.VIDEO:
            await sender.upload_video()
            # 封面走 thumb= 复用首发 Thumbnail file_id；历史 Photo
            # 型条目经 safe_thumb_file_id 拦下，退回 TG 自动抽帧。
            await sender.streaming_video(
                m.file_id,
                caption=caption,
                thumb=safe_thumb_file_id(m.cover_file_id) if video_cover else None,
                duration=int(m.duration or 0),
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
    """从缓存发送多个媒体：动画/音频逐条、其余 media group 分批。

    已发一部分后失败抛 PartialSendError；caption 挂批用下标
    判断（值相等在重复 file_id 时多批重复挂，批次 C #9）；
    音频此前进 media group 构建被静默丢弃，现单独发送。
    """
    animations = [m for m in media if m.type == CacheMediaType.ANIMATION]
    audios = [m for m in media if m.type == CacheMediaType.AUDIO]
    others = [m for m in media if m.type not in (CacheMediaType.ANIMATION, CacheMediaType.AUDIO)]
    sent = 0
    try:
        for ani_idx, ani in enumerate(animations):
            await sender.upload_photo()
            await sender.animation(
                ani.file_id,
                caption=caption if ani_idx == len(animations) - 1 and not others and not audios else "",
            )
            sent += 1
        for audio_idx, audio in enumerate(audios):
            await sender.upload_audio()
            await sender.audio(
                audio.file_id,
                caption=caption if audio_idx == len(audios) - 1 and not others else "",
            )
            sent += 1
        media_group = build_cached_media_group(others, video_cover=video_cover)
        batches = list(batched(media_group, 10))
        for batch_idx, batch in enumerate(batches):
            if batch_idx == len(batches) - 1:
                batch[0].caption = caption
            await sender.upload_photo()
            await sender.media_group(list(batch))
            sent += len(batch)
    except Exception as e:
        if sent:
            raise PartialSendError(f"缓存多媒体部分发送后失败: {e}", sent_count=sent) from e
        raise
