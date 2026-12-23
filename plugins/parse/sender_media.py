"""媒体发送：send_media 入口、InputMedia 构建、单/多媒体、音乐、GIF 按钮。

从 plugins/parse/sender.py 拆出（步骤 2），只搬移不改行为。
"""

import tempfile
from collections.abc import Sequence
from itertools import batched
from pathlib import Path
from typing import BinaryIO, cast

from easy_ai18n import PreLocaleSelector
from parsehub.types import (
    AniFile,
    AniRef,
    AnyMediaRef,
    AnyParseResult,
    ImageFile,
    LivePhotoFile,
    MusicFile,
    VideoFile,
)
from pyrogram.types import (
    InlineKeyboardButton as Ikb,
)
from pyrogram.types import (
    InlineKeyboardMarkup as Ikm,
)
from pyrogram.types import (
    InputMediaAnimation,
    InputMediaDocument,
    InputMediaPhoto,
    InputMediaVideo,
    Message,
)

from log import logger
from plugins.helpers import format_label, plan_caption
from plugins.parse.cache import cache_media_from_message
from plugins.parse.context import GIF_ONLY_SKIP_DOWNLOAD_COUNT_THRESHOLD
from plugins.parse.rich import is_rich_media_result
from plugins.parse.sender_core import MessageSender, PathType, is_flood_or_forbidden
from plugins.parse.sender_cover import _prefetch_covers
from plugins.parse.sender_live import build_live_photo_items, send_as_live_photos
from services import CacheEntry, CacheMedia, CacheMediaType, CacheParseResult
from services.covers import recrop_cover
from services.media import ProcessedMedia, fetch_thumb, resolve_media_info_async
from utils.helpers import PartialSendError, to_list

logger = logger.bind(name="ParseSender")


async def prepare_covers(
    sender: MessageSender,
    parse_result: AnyParseResult,
    processed_list: list[ProcessedMedia],
) -> tuple[dict[int, str], tempfile.TemporaryDirectory | None]:
    """发送锁外预下载封面：封面慢不堵同聊天后续作品的发送。

    返回 (cover_map, 临时目录对象)；调用方发送完成后 cleanup 临时目录。
    非视频封面场景（关开关/纯音乐/实况）返回空，不建临时目录。
    """
    if not sender.config.video_cover:
        return {}, None
    if len(processed_list) == 1 and isinstance(processed_list[0].source, MusicFile):
        return {}, None
    if build_live_photo_items(processed_list):
        return {}, None
    cover_dir = tempfile.TemporaryDirectory(prefix="tgcover_")
    covers = await _prefetch_covers(to_list(parse_result.media), processed_list, Path(cover_dir.name))
    return covers, cover_dir


async def send_media(
    sender: MessageSender,
    parse_result: AnyParseResult,
    processed_list: list[ProcessedMedia],
    caption: str,
    *,
    _t: PreLocaleSelector,
    prepared_covers: dict[int, str] | None = None,
) -> CacheEntry | None:
    """构建、发送媒体，并返回缓存条目。

    prepared_covers 给定时用锁外预下载好的封面（临时目录由调用方
    在发送完成后清理）；未给定时保持原行为，发送时现下封面。
    """
    media_refs = to_list(parse_result.media)
    if not processed_list:
        raise ValueError("无可发送媒体（processed_list 为空）")
    # caption 超 1024 分离为文本，媒体先发、文本收尾 best-effort
    caption, overflow = plan_caption(caption)

    if len(processed_list) == 1 and isinstance(processed_list[0].source, MusicFile):
        media_list = await send_music(sender, media_refs[0], processed_list[0], caption, title=parse_result.title)
        await sender.overflow_text(overflow)
    else:
        live_items = build_live_photo_items(processed_list)
        if live_items:
            try:
                await send_as_live_photos(sender, live_items, caption)
            except PartialSendError:
                # 已发出一部分：上抛由流程层记失败+通知缺失，
                # 不整批回退重发、也不静默记成功（批次 C #4）
                raise
            except Exception as e:
                if is_flood_or_forbidden(e):
                    raise
                logger.warning(f"实况照片发送失败 {e}, 回退为视频")
            else:
                await sender.overflow_text(overflow)
                # 实况照片不写缓存: 缓存里只有静态 file_id, 复述会丢动态
                return None
        with tempfile.TemporaryDirectory(prefix="tgcover_") as _cover_dir:
            if prepared_covers is not None:
                covers = prepared_covers
            else:
                covers = (
                    await _prefetch_covers(media_refs, processed_list, Path(_cover_dir))
                    if sender.config.video_cover
                    else {}
                )
            photos_videos, animations = await build_input_media(
                media_refs, processed_list, video_cover=sender.config.video_cover, cover_map=covers
            )
            all_count = len(photos_videos) + len(animations)
            logger.debug(f"媒体分类完成: animations={len(animations)}, photos_videos={len(photos_videos)}")
            if all_count == 0:
                # 未识别类型被丢光时不得写空媒体缓存报成功（批次 C #6）
                raise ValueError("无可发送媒体（媒体类型未识别或已被过滤）")
            # 发送必须在 with 内: 临时封面目录一旦退出就被删, 上传时会 FileNotFoundError 而退回文件模式
            if all_count == 1:
                logger.debug("单媒体模式发送")
                media_list = await send_single(sender, photos_videos, animations, caption)
            else:
                logger.debug(f"多媒体模式发送: total={all_count}")
                media_list = await send_multi(sender, photos_videos, animations, caption, media_refs, _t=_t)
            await sender.overflow_text(overflow)

    if media_list is None:
        return None
    if not media_list:
        # 发送了但拿不到 file_id（如降级 document）：不写空缓存
        return None
    return CacheEntry(
        parse_result=CacheParseResult(title=parse_result.title, content=parse_result.content),
        media=media_list,
        rich_media=is_rich_media_result(parse_result),
    )


def media_input(media: PathType | BinaryIO | None) -> PathType | BinaryIO:
    return cast(PathType | BinaryIO, media)


async def build_input_media(
    media_refs: Sequence[AnyMediaRef],
    processed_list: list[ProcessedMedia],
    *,
    video_cover: bool,
    cover_map: dict[int, str] | None = None,
) -> tuple[list[InputMediaPhoto | InputMediaVideo | InputMediaDocument], list[InputMediaAnimation]]:
    """根据处理结果和媒体引用构建 Telegram InputMedia 列表。

    未识别的 source 类型（如混排里的 MusicFile、基类 MediaFile）
    降级 document 发送，不静默丢弃（批次 C #6）。封面按媒体
    下标取（同 URL 不同比例不互相覆盖），并按处理后实际宽高
    recrop 校正比例（批次 C #10）。
    """
    photos_videos: list[InputMediaPhoto | InputMediaVideo | InputMediaDocument] = []
    animations: list[InputMediaAnimation] = []

    for idx, (_media_ref, processed) in enumerate(zip(media_refs, processed_list, strict=False)):
        file_paths = processed.output_paths or [processed.source.path]
        for file_path in file_paths:
            file_path_str = str(file_path)
            width, height, duration = await resolve_media_info_async(processed, file_path_str)

            if processed.as_photos:
                photos_videos.append(InputMediaPhoto(media=file_path_str))
                continue
            match processed.source:
                case ImageFile():
                    photos_videos.append(InputMediaPhoto(media=file_path_str))
                case AniFile():
                    animations.append(InputMediaAnimation(media=file_path_str))
                case VideoFile():
                    thumb = (cover_map or {}).get(idx) if video_cover else None
                    if thumb:
                        thumb = await recrop_cover(thumb, width, height)
                    photos_videos.append(
                        InputMediaVideo(
                            media=file_path_str,
                            thumb=thumb,
                            # thumb 落 Thumbnail 型、缓存重发不能当封面；
                            # 同图再走 video_cover 落 Photo 型，缓存提取
                            # v.video_cover.file_id 后重发保留封面
                            # （审查残余 2026-12-23）。
                            video_cover=thumb,
                            duration=duration,
                            width=width,
                            height=height,
                            supports_streaming=True,
                        )
                    )
                case LivePhotoFile():
                    photos_videos.append(
                        InputMediaVideo(
                            media=processed.source.video_path,
                            thumb=file_path_str if video_cover else None,
                            video_cover=file_path_str if video_cover else None,
                            duration=duration,
                            width=width,
                            height=height,
                            supports_streaming=True,
                        )
                    )
                case _:
                    logger.warning(
                        f"未识别媒体类型降级 document 发送: {type(processed.source).__name__}"
                    )
                    photos_videos.append(InputMediaDocument(media=file_path_str))

    return photos_videos, animations


async def send_single(
    sender: MessageSender,
    photos_videos: list[InputMediaPhoto | InputMediaVideo | InputMediaDocument],
    animations: list[InputMediaAnimation],
    caption: str,
) -> list[CacheMedia] | None:
    """发送单个媒体，返回 CacheMedia 列表。上传失败时降级为 document。"""
    media_list: list[CacheMedia] = []
    all_media = animations + photos_videos

    try:
        sent: Message | None = None
        if animations:
            await sender.upload_photo()
            sent = await sender.animation(media_input(animations[0].media), caption=caption)
        else:
            single = photos_videos[0]
            match single:
                case InputMediaPhoto():
                    await sender.upload_photo()
                    sent = await sender.photo(media_input(single.media), caption=caption)
                case InputMediaVideo():
                    await sender.upload_video()
                    sent = await sender.streaming_video_with_cover_fallback(
                        media_input(single.media),
                        caption=caption,
                        thumb=single.thumb,
                        video_cover=single.video_cover,
                        duration=single.duration,
                        width=single.width,
                        height=single.height,
                    )
                case InputMediaDocument():
                    await sender.upload_document()
                    sent = await sender.force_document(media_input(single.media), caption=caption)

        if sent and (cm := cache_media_from_message(sent)):
            media_list.append(cm)
    except Exception as e:
        if is_flood_or_forbidden(e):
            raise
        logger.warning(f"上传失败 {e}, 使用兼容模式上传")
        await sender.upload_document()
        await sender.force_document(media_input(all_media[0].media), caption=caption)
        return None

    return media_list


async def send_music(
    sender: MessageSender,
    media_ref: AnyMediaRef,
    processed: ProcessedMedia,
    caption: str,
    *,
    title: str,
) -> list[CacheMedia] | None:
    """发送音乐文件, 返回 CacheMedia 列表。上传失败时降级为 document。"""
    file_path = (processed.output_paths or [processed.source.path])[0]
    thumb = (
        await fetch_thumb(media_ref.thumb_url, Path(file_path).with_name("_thumb_audio.jpg"))
        if media_ref.thumb_url
        else None
    )

    try:
        await sender.upload_audio()
        sent = await sender.audio(
            file_path,
            caption=caption,
            duration=getattr(processed.source, "duration", 0),
            title=title or None,
            thumb=thumb,
        )
    except Exception as e:
        if is_flood_or_forbidden(e):
            raise
        logger.warning(f"上传失败 {e}, 使用兼容模式上传")
        await sender.upload_document()
        await sender.force_document(file_path, caption=caption)
        return None

    if sent and (cm := cache_media_from_message(sent)):
        return [cm]
    return []


def build_gif_button(media_refs: Sequence[AnyMediaRef]) -> Ikm:
    # TG inline keyboard 按钮总数有上限，极多 AniRef 时截断，
    # 避免整条文本发送失败（批次 C #13）
    buttons = []
    n = 5
    for i, v in enumerate(media_refs):
        if isinstance(v, AniRef):
            buttons.append(Ikb(f"{i + 1}", url=v.url))
            if len(buttons) >= 100:
                break
    ikbs = [list(i) for i in batched(buttons, n)]
    return Ikm(ikbs)


async def send_multi(
    sender: MessageSender,
    photos_videos: list[InputMediaPhoto | InputMediaVideo | InputMediaDocument],
    animations: list[InputMediaAnimation],
    caption: str,
    media_refs: Sequence[AnyMediaRef],
    *,
    _t: PreLocaleSelector,
) -> list[CacheMedia] | None:
    """发送多个媒体（动图逐条、图片视频分批），返回 CacheMedia 列表。

    已发出一部分后失败抛 PartialSendError（sent_count=已发条数），
    流程层据此记失败+通知缺失、不整任务重试（批次 C #4）。
    caption 挂批判断用下标：值相等判断在重复 file_id/文件时
    会多批重复挂 caption（批次 C #9）。
    """
    media_list: list[CacheMedia] = []
    not_cache = False
    sent_total = 0
    if len([i for i in media_refs if isinstance(i, AniRef)]) > GIF_ONLY_SKIP_DOWNLOAD_COUNT_THRESHOLD:
        not_cache = True
        await sender.text(
            format_label(_t("GIF 过多跳过上传, 请自行下载")),
            reply_markup=build_gif_button(media_refs),
        )
        sent_total += 1
    else:
        for ani_idx, ani in enumerate(animations):
            await sender.upload_photo()
            caption_ = caption if ani_idx == len(animations) - 1 and not photos_videos else ""
            try:
                sent = await sender.animation(media_input(ani.media), caption=caption_)
            except Exception as e:
                if is_flood_or_forbidden(e):
                    if sent_total:
                        raise PartialSendError(
                            f"多媒体部分发送后失败: {e}", sent_count=sent_total
                        ) from e
                    raise
                logger.warning(f"上传失败 {e}, 使用兼容模式上传")
                not_cache = True
                try:
                    await sender.upload_document()
                    await sender.force_document(media_input(ani.media), caption=caption_)
                except Exception as e2:
                    if sent_total:
                        raise PartialSendError(
                            f"多媒体部分发送后失败: {e2}", sent_count=sent_total
                        ) from e2
                    raise
            else:
                if sent and sent.document:
                    media_list.append(CacheMedia(type=CacheMediaType.DOCUMENT, file_id=sent.document.file_id))
                elif sent and sent.animation:
                    media_list.append(CacheMedia(type=CacheMediaType.ANIMATION, file_id=sent.animation.file_id))
            sent_total += 1

    sent_count = 0
    batches = list(batched(photos_videos, 10))
    try:
        for batch_idx, batch in enumerate(batches):
            if batch_idx == len(batches) - 1:
                batch[0].caption = caption

            await sender.upload_photo()
            sent_msgs = await sender.media_group(list(batch))
            sent_count += len(batch)
            sent_total += len(batch)
            for m in sent_msgs:
                if cm := cache_media_from_message(m):
                    media_list.append(cm)
    except Exception as e:
        if is_flood_or_forbidden(e):
            if sent_total:
                raise PartialSendError(f"多媒体部分发送后失败: {e}", sent_count=sent_total) from e
            raise
        # 只补发未成功批次，已发出的不重发（审计第三批 #18：整批重发
        # 会让用户收到重复消息）。补发本身失败时进度不得丢失：
        # 抛 PartialSendError，队列不整任务重试（批次 C #4）。
        remaining = photos_videos[sent_count:]
        logger.warning(f"上传失败 {e}, 兼容模式补发剩余 {len(remaining)}/{len(photos_videos)} 个")
        input_documents: list[InputMediaDocument] = [
            InputMediaDocument(media=media_input(item.media)) for item in remaining
        ]
        doc_batches = list(batched(input_documents, 10))
        try:
            for batch_idx, document_batch in enumerate(doc_batches):
                if batch_idx == len(doc_batches) - 1:
                    document_batch[-1].caption = caption

                await sender.upload_document()
                await sender.media_group(list(document_batch))
                sent_total += len(document_batch)
        except Exception as e2:
            if sent_total:
                raise PartialSendError(f"多媒体部分发送后失败: {e2}", sent_count=sent_total) from e2
            raise
        return None

    return None if not_cache else media_list
