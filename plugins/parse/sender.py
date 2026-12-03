import asyncio
import os
import tempfile
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from functools import partial
from itertools import batched
from pathlib import Path
from PIL import Image
from typing import Any, BinaryIO, cast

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
from utils.tg_live_photo import send_live_photos
from pyrogram import Client, enums
from pyrogram.errors import FloodWait, Forbidden, SlowmodeWait, WebpageCurlFailed, WebpageMediaEmpty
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
    InputRichBlock,
    InputRichBlockAnimation,
    InputRichBlockDocument,
    InputRichBlockPhoto,
    InputRichBlockVideo,
    InputRichMessage,
    LinkPreviewOptions,
    Message,
)

from core import bs
from log import logger
from plugins.helpers import build_caption, build_caption_by_str, format_label
from plugins.parse.cache import (
    build_cached_media_group,
    cache_media_from_message,
    safe_cover_file_id,
    cache_media_from_rich_message,
)
from plugins.parse.rich import (
    RICH_MEDIA_LIMIT,
    cached_rich_media_blocks,
    is_rich_media_result,
    rich_caption_blocks,
    rich_media_messages,
)
from repo.settings import SettingsConfig
from services import CacheEntry, CacheMedia, CacheMediaType, CacheParseResult, PipelineResult, StatusReporter
from services.media import ProcessedMedia, fetch_thumb, make_thumb, resolve_media_info
from utils.helpers import pack_dir_to_tar_gz, to_list

logger = logger.bind(name="ParseSender")
MAX_RETRIES = 5
GIF_ONLY_SKIP_DOWNLOAD_COUNT_THRESHOLD = 5


type ReplyMediaGroupItem = InputMediaPhoto | InputMediaVideo | InputMediaDocument
type PathType = str | os.PathLike[str]


@dataclass(frozen=True, slots=True)
class MessageSender:
    cli: Client
    msg: Message
    config: SettingsConfig
    delete_after_seconds: float | None = None

    def delete_after(self, seconds: float | int | None) -> "MessageSender":
        if not seconds:
            return self
        return replace(self, delete_after_seconds=float(seconds))

    def _delete_later(self, sent: Message | Sequence[Message]) -> None:
        if self.delete_after_seconds is None:
            return

        messages = to_list(sent)

        async def fn() -> None:
            await asyncio.sleep(self.delete_after_seconds or 0)
            for message in messages:
                try:
                    await message.delete()
                except Exception as e:
                    logger.debug(
                        f"定时删除消息失败: chat_id={message.chat and message.chat.id}, msg_id={message.id}, error={e}"
                    )

        asyncio.get_running_loop().create_task(fn())

    async def _send_and_schedule_delete[T](self, send_coro_fn: Callable[[], Awaitable[T]]) -> T:
        sent = await self._send(send_coro_fn)
        if isinstance(sent, Message) or isinstance(sent, list):
            self._delete_later(sent)
        return sent

    @staticmethod
    async def _send[T](send_coro_fn: Callable[[], Awaitable[T]]) -> T:
        for attempt in range(MAX_RETRIES):
            try:
                return await send_coro_fn()
            except (FloodWait, SlowmodeWait) as e:
                if attempt < MAX_RETRIES - 1:
                    wait_seconds = e.seconds or 0.5
                    logger.warning(f"{e.ID} 重试 ({attempt + 1}/{MAX_RETRIES})，等待 {wait_seconds}s")
                    await asyncio.sleep(float(wait_seconds))
                else:
                    raise
            except Forbidden as e:
                logger.warning(f"消息发送失败, Bot 无权限: {e}")
                raise
            except Exception as e:
                logger.warning(f"消息发送失败: {e}")
                raise
            await asyncio.sleep(0.5)
        raise RuntimeError("消息发送失败")

    async def chat_action(self, action: enums.ChatAction) -> None:
        await self.msg.reply_chat_action(action)

    async def typing(self) -> None:
        await self.chat_action(enums.ChatAction.TYPING)

    async def upload_document(self) -> None:
        await self.chat_action(enums.ChatAction.UPLOAD_DOCUMENT)

    async def upload_photo(self) -> None:
        await self.chat_action(enums.ChatAction.UPLOAD_PHOTO)

    async def upload_video(self) -> None:
        await self.chat_action(enums.ChatAction.UPLOAD_VIDEO)

    async def upload_audio(self) -> None:
        await self.chat_action(enums.ChatAction.UPLOAD_AUDIO)

    async def text(
        self,
        text: str,
        *,
        link_preview_options: LinkPreviewOptions | None = None,
        reply_markup: Ikm | None = None,
    ) -> Message:
        return cast(
            Message,
            await self._send_and_schedule_delete(
                partial(
                    self.msg.reply if self.config.reply_msg else self.msg.answer,
                    text,
                    link_preview_options=link_preview_options,
                    reply_markup=reply_markup,
                )
            ),
        )

    async def text_no_preview(self, text: str, *, reply_markup: Ikm | None = None) -> Message:
        return await self.text(
            text,
            link_preview_options=LinkPreviewOptions(is_disabled=True),
            reply_markup=reply_markup,
        )

    async def text_with_preview_above(self, text: str, *, reply_markup: Ikm | None = None) -> Message:
        return await self.text(
            text,
            link_preview_options=LinkPreviewOptions(show_above_text=True),
            reply_markup=reply_markup,
        )

    async def document(
        self,
        document: PathType | BinaryIO,
        *,
        caption: str | None = None,
        force_document: bool | None = None,
        use_reply_policy: bool = True,
    ) -> Message:
        return cast(
            Message,
            await self._send_and_schedule_delete(
                partial(
                    (self.msg.reply_document if self.config.reply_msg else self.msg.answer_document)
                    if use_reply_policy
                    else self.msg.reply_document,
                    document,
                    caption=caption or "",
                    force_document=force_document,
                )
            ),
        )

    def reply_to(self, msg: Message) -> "MessageSender":
        return replace(self, msg=msg)

    async def force_document(
        self,
        document: PathType | BinaryIO,
        *,
        caption: str | None = None,
        use_reply_policy: bool = True,
    ) -> Message:
        return await self.document(
            document,
            caption=caption,
            force_document=True,
            use_reply_policy=use_reply_policy,
        )

    async def photo(self, photo: PathType | BinaryIO, *, caption: str | None = None) -> Message:
        return cast(
            Message,
            await self._send_and_schedule_delete(
                partial(
                    self.msg.reply_photo if self.config.reply_msg else self.msg.answer_photo,
                    photo,
                    caption=caption or "",
                )
            ),
        )

    async def video(
        self,
        video: PathType | BinaryIO,
        *,
        caption: str | None = None,
        thumb: PathType | BinaryIO | None = None,
        video_cover: PathType | BinaryIO | str | None = None,
        duration: int | None = None,
        width: int | None = None,
        height: int | None = None,
        supports_streaming: bool | None = None,
    ) -> Message:
        return cast(
            Message,
            await self._send_and_schedule_delete(
                partial(
                    self.msg.reply_video if self.config.reply_msg else self.msg.answer_video,
                    video,
                    caption=caption or "",
                    thumb=thumb,
                    video_cover=video_cover,
                    # Telegram 的 DocumentAttributeVideo.duration 是整数秒;
                    # source.duration 可能是浮点(如 48.644), 必须取整
                    duration=int(duration or 0),
                    width=int(width or 0),
                    height=int(height or 0),
                    supports_streaming=True if supports_streaming is None else supports_streaming,
                )
            ),
        )

    async def streaming_video(
        self,
        video: PathType | BinaryIO,
        *,
        caption: str | None = None,
        thumb: PathType | BinaryIO | None = None,
        video_cover: PathType | BinaryIO | str | None = None,
        duration: int | None = None,
        width: int | None = None,
        height: int | None = None,
    ) -> Message:
        return await self.video(
            video,
            caption=caption,
            thumb=thumb,
            video_cover=video_cover,
            duration=duration,
            width=width,
            height=height,
            supports_streaming=True,
        )

    async def streaming_video_with_cover_fallback(
        self,
        video: PathType | BinaryIO,
        *,
        caption: str | None = None,
        thumb: PathType | BinaryIO | None = None,
        duration: int | None = None,
        width: int | None = None,
        height: int | None = None,
    ) -> Message:
        try:
            return await self.streaming_video(
                video,
                caption=caption,
                thumb=thumb,
                duration=duration,
                width=width,
                height=height,
            )
        except (WebpageCurlFailed, WebpageMediaEmpty):
            logger.warning("Tg 获取封面失败, 移除封面上传")
            return await self.streaming_video(
                video,
                caption=caption,
                duration=duration,
                width=width,
                height=height,
            )

    async def animation(self, animation: PathType | BinaryIO, *, caption: str | None = None) -> Message:
        return cast(
            Message,
            await self._send_and_schedule_delete(
                partial(
                    self.msg.reply_animation if self.config.reply_msg else self.msg.answer_animation,
                    animation,
                    caption=caption or "",
                )
            ),
        )

    async def audio(
        self,
        audio: PathType | BinaryIO,
        *,
        caption: str | None = None,
        duration: int | None = None,
        title: str | None = None,
        thumb: PathType | BinaryIO | None = None,
    ) -> Message:
        return cast(
            Message,
            await self._send_and_schedule_delete(
                partial(
                    self.msg.reply_audio if self.config.reply_msg else self.msg.answer_audio,
                    audio,
                    caption=caption or "",
                    duration=duration or 0,
                    title=title,
                    thumb=thumb,
                )
            ),
        )

    async def media_group(self, media: list[ReplyMediaGroupItem]) -> list[Message]:
        return await self._send_and_schedule_delete(
            partial(
                self.msg.reply_media_group if self.config.reply_msg else self.msg.answer_media_group,
                media=cast(Any, media),
            )
        )

    async def rich_message(
        self,
        rich_message: InputRichMessage,
        *,
        reply_markup: Ikm | None = None,
    ) -> Message:
        return cast(
            Message,
            await self._send_and_schedule_delete(
                partial(
                    self.msg.reply_rich if self.config.reply_msg else self.msg.answer_rich,
                    rich_message=rich_message,
                    reply_markup=reply_markup,
                )
            ),
        )


async def send_raw(
    sender: MessageSender,
    result: PipelineResult,
    reporter: StatusReporter,
    *,
    _t: PreLocaleSelector,
    custom_content: str = "",
) -> None:
    """Raw 模式：将文件以原始文档形式上传。"""
    logger.debug("Raw 模式, 直接上传文件")
    await reporter.report(_t("上 传 中..."))
    try:
        caption = build_caption(result.parse_result, config=sender.config, custom_content=custom_content)
        docs: list[InputMediaDocument] = []
        gifs = []
        livephoto_videos: dict[int, InputMediaDocument] = {}

        for processed in result.processed_list:
            file_paths = processed.output_paths or [processed.source.path]
            file_path = file_paths[0]
            doc = InputMediaDocument(media=str(file_path))
            if isinstance(processed.source, AniFile):
                gifs.append(doc)
            elif isinstance(processed.source, LivePhotoFile):
                docs.append(doc)
                livephoto_videos[len(docs) - 1] = InputMediaDocument(media=str(processed.source.video_path))
            else:
                docs.append(doc)

        if len(docs + gifs) == 1:
            all_docs = docs + gifs
            await sender.upload_document()
            sent_msg = await sender.force_document(media_input(all_docs[0].media), caption=caption)
            if livephoto_videos and sent_msg:
                await sender.reply_to(sent_msg).force_document(
                    media_input(livephoto_videos[0].media),
                    use_reply_policy=False,
                )
        else:
            msgs: list[Message] = []
            for batch in batched(docs, 10):
                await sender.upload_document()
                mg = await sender.media_group(list(batch))
                msgs.extend(mg)
            if livephoto_videos:
                for idx, media_doc in livephoto_videos.items():
                    await sender.upload_document()
                    await sender.reply_to(msgs[idx]).force_document(
                        media_input(media_doc.media),
                        use_reply_policy=False,
                    )
            if gifs:
                await sender.text(
                    format_label(_t("GIF 下载链接")),
                    reply_markup=build_gif_button(to_list(result.parse_result.media)),
                )
            await sender.text_no_preview(caption)

    except Exception as e:
        logger.opt(exception=e).debug("详细堆栈")
        logger.error(f"Raw 模式上传失败: {e}")
        await reporter.report_error(_t("上传"), e)
        return
    else:
        await reporter.dismiss()
    finally:
        result.cleanup()


async def send_zip(
    sender: MessageSender,
    result: PipelineResult,
    reporter: StatusReporter,
    *,
    _t: PreLocaleSelector,
    custom_content: str = "",
) -> None:
    logger.debug("Zip 模式, 开始打包")
    await reporter.report(_t("打 包 中..."))
    try:
        caption = build_caption(result.parse_result, config=sender.config, custom_content=custom_content)
        if result.output_dir is None:
            raise ValueError("缺少打包目录")
        pack_path = await asyncio.to_thread(pack_dir_to_tar_gz, result.output_dir)
    except Exception as e:
        logger.opt(exception=e).debug("详细堆栈")
        logger.error(f"打包失败: {e}")
        await reporter.report_error(_t("打包"), Exception("..."))
        return
    finally:
        result.cleanup()

    await reporter.report(_t("上 传 中..."))
    try:
        await sender.upload_document()
        await sender.document(str(pack_path), caption=caption)
    except Exception as e:
        logger.opt(exception=e).debug("详细堆栈")
        logger.error(f"上传失败: {e}")
        await reporter.report_error(_t("上传"), e)
        return
    else:
        await reporter.dismiss()
    finally:
        if not bs.debug_skip_cleanup:
            logger.debug("清理压缩包")
            os.remove(pack_path)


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



def build_live_photo_items(
    processed_list: Sequence[ProcessedMedia],
) -> list[tuple[Path, Path | None, int, int, int]] | None:
    """构建可发给 Telegram 的「照片 + 实况」混合相册条目。

    每个条目: (静态图路径, 动图视频路径或 None, width, height, duration_ms)。
    - LivePhotoFile -> 静态图 + 动图视频（实况图）；
    - ImageFile     -> 静态图 + None（普通图片）；
    - 其他类型（视频/动图/音乐等）-> 返回 None，交回常规发送流程。

    只有在**至少一张是实况**时才返回列表；全普通图或无实况时返回 None（走常规相册）。
    这样「图片 + 实况」混合的微博也能以实况相册（动态图）发出，而不是整条退化成视频。
    """
    if not processed_list:
        return None
    items: list[tuple[Path, Path | None, int, int, int]] = []
    has_live = False
    for processed in processed_list:
        source = processed.source
        file_paths = processed.output_paths or [source.path]
        photo = Path(str(file_paths[0]))
        if isinstance(source, LivePhotoFile):
            video_path = getattr(source, "video_path", None)
            video = Path(str(video_path)) if video_path else None
            if video:
                has_live = True
            items.append(
                (
                    photo,
                    video,
                    int(source.width or 0),
                    int(source.height or 0),
                    int(round(float(source.duration or 0) * 1000)),
                )
            )
        elif isinstance(source, ImageFile):
            items.append((photo, None, int(source.width or 0), int(source.height or 0), 0))
        else:
            return None
    return items if has_live else None


async def send_as_live_photos(
    sender: MessageSender,
    items: list[tuple[Path, Path, int, int, int]],
    caption: str,
) -> None:
    """以 Telegram 实况照片形式发送（照片+动图一体）。"""
    chat_id = sender.msg.chat.id
    ids = await send_live_photos(sender.cli, chat_id, items, caption=caption)
    sender._delete_later([await sender.cli.get_messages(chat_id, i) for i in ids if i])


async def send_media(
    sender: MessageSender,
    parse_result: AnyParseResult,
    processed_list: list[ProcessedMedia],
    caption: str,
    *,
    _t: PreLocaleSelector,
) -> CacheEntry | None:
    """构建、发送媒体，并返回缓存条目。"""
    media_refs = to_list(parse_result.media)

    if len(processed_list) == 1 and isinstance(processed_list[0].source, MusicFile):
        media_list = await send_music(sender, media_refs[0], processed_list[0], caption, title=parse_result.title)
    else:
        live_items = build_live_photo_items(processed_list)
        if live_items:
            try:
                await send_as_live_photos(sender, live_items, caption)
            except Exception as e:
                logger.warning(f"实况照片发送失败 {e}, 回退为视频")
            else:
                # 实况照片不写缓存: 缓存里只有静态 file_id, 复述会丢动态
                return None
        with tempfile.TemporaryDirectory(prefix="tgcover_") as _cover_dir:
            covers = (
                await _prefetch_covers(media_refs, processed_list, Path(_cover_dir))
                if sender.config.video_cover
                else {}
            )
            photos_videos, animations = build_input_media(
                media_refs, processed_list, video_cover=sender.config.video_cover, cover_map=covers
            )
            all_count = len(photos_videos) + len(animations)
            logger.debug(f"媒体分类完成: animations={len(animations)}, photos_videos={len(photos_videos)}")
            # 发送必须在 with 内: 临时封面目录一旦退出就被删, 上传时会 FileNotFoundError 而退回文件模式
            if all_count == 1:
                logger.debug("单媒体模式发送")
                media_list = await send_single(sender, photos_videos, animations, caption)
            else:
                logger.debug(f"多媒体模式发送: total={all_count}")
                media_list = await send_multi(sender, photos_videos, animations, caption, media_refs, _t=_t)

    if media_list is None:
        return None
    return CacheEntry(
        parse_result=CacheParseResult(title=parse_result.title, content=parse_result.content),
        media=media_list,
        rich_media=is_rich_media_result(parse_result),
    )


async def send_cached(sender: MessageSender, entry: CacheEntry, url: str, *, custom_content: str = "") -> None:
    """从 file_id 缓存直接发送，跳过解析/下载/转码。"""
    logger.debug(f"缓存发送: media={entry.media}")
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
        except Exception as e:
            logger.warning(f"富文本缓存发送失败, 退回常规发送: {e}")

    if len(entry.media) == 1:
        await send_cached_single(sender, entry.media[0], caption, video_cover=sender.config.video_cover)
    else:
        await send_cached_multi(sender, entry.media, caption, video_cover=sender.config.video_cover)


async def send_rich_media(
    sender: MessageSender,
    blocks: list[InputRichBlock],
    caption_blocks: list[InputRichBlock],
    *,
    slideshow: bool,
) -> list[CacheMedia] | None:
    """图文/多媒体以富文本消息发送: 所有媒体进幻灯片/拼图(超出上限自动分条, 文档块除外),
    文档独立块和 caption 块附在最后一条。返回缓存媒体, 与返回块数不符时返回 None。"""
    # 文档块无法进幻灯片/拼图, 拆为独立块
    standalone = [b for b in blocks if isinstance(b, InputRichBlockDocument)]
    slideshow_blocks = [b for b in blocks if not isinstance(b, InputRichBlockDocument)]

    media_list: list[CacheMedia] = []
    for message in rich_media_messages(blocks, caption_blocks, slideshow=slideshow, limit=RICH_MEDIA_LIMIT):
        await sender.upload_photo()
        sent = await sender.rich_message(message)
        if sent:
            media_list.extend(cache_media_from_rich_message(sent))

    # 幻灯片/拼图里的视频会被 Tg 以 animation 块返回, 块类型不可信, 按顺序与输入块配对取输入类型
    media_inputs = slideshow_blocks + standalone
    if len(media_list) != len(media_inputs):
        logger.warning(f"富文本媒体数量不符: sent={len(media_inputs)}, got={len(media_list)}, 不写缓存")
        return None
    type_map: dict[type, CacheMediaType] = {
        InputRichBlockPhoto: CacheMediaType.PHOTO,
        InputRichBlockVideo: CacheMediaType.VIDEO,
        InputRichBlockAnimation: CacheMediaType.ANIMATION,
        InputRichBlockDocument: CacheMediaType.DOCUMENT,
    }
    return [
        CacheMedia(
            type=type_map.get(type(block), cm.type),
            file_id=cm.file_id,
            cover_file_id=cm.cover_file_id,
        )
        for block, cm in zip(media_inputs, media_list, strict=True)
    ]


def media_input(media: PathType | BinaryIO | None) -> PathType | BinaryIO:
    return cast(PathType | BinaryIO, media)


def build_input_media(
    media_refs: Sequence[AnyMediaRef],
    processed_list: list[ProcessedMedia],
    *,
    video_cover: bool,
    cover_map: dict[str, str] | None = None,
) -> tuple[list[InputMediaPhoto | InputMediaVideo], list[InputMediaAnimation]]:
    """根据处理结果和媒体引用构建 Telegram InputMedia 列表。"""
    photos_videos: list[InputMediaPhoto | InputMediaVideo] = []
    animations: list[InputMediaAnimation] = []

    for media_ref, processed in zip(media_refs, processed_list, strict=False):
        file_paths = processed.output_paths or [processed.source.path]
        for file_path in file_paths:
            file_path_str = str(file_path)
            width, height, duration = resolve_media_info(processed, file_path_str)

            match processed.source:
                case ImageFile():
                    photos_videos.append(InputMediaPhoto(media=file_path_str))
                case AniFile():
                    animations.append(InputMediaAnimation(media=file_path_str))
                case VideoFile():
                    photos_videos.append(
                        InputMediaVideo(
                            media=file_path_str,
                            thumb=(
                                (cover_map or {}).get(str(media_ref.thumb_url))
                                if video_cover and media_ref.thumb_url
                                else None
                            ),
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
                            duration=duration,
                            width=width,
                            height=height,
                            supports_streaming=True,
                        )
                    )

    return photos_videos, animations


async def send_single(
    sender: MessageSender,
    photos_videos: list[InputMediaPhoto | InputMediaVideo],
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
                        duration=single.duration,
                        width=single.width,
                        height=single.height,
                    )

        if sent and (cm := cache_media_from_message(sent)):
            media_list.append(cm)
    except Exception as e:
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
        logger.warning(f"上传失败 {e}, 使用兼容模式上传")
        await sender.upload_document()
        await sender.force_document(file_path, caption=caption)
        return None

    if sent and (cm := cache_media_from_message(sent)):
        return [cm]
    return []


def build_gif_button(media_refs: Sequence[AnyMediaRef]) -> Ikm:
    buttons = []
    n = 5
    for i, v in enumerate(media_refs):
        if isinstance(v, AniRef):
            buttons.append(Ikb(f"{i + 1}", url=v.url))
    ikbs = [list(i) for i in batched(buttons, n)]
    return Ikm(ikbs)


async def send_multi(
    sender: MessageSender,
    photos_videos: list[InputMediaPhoto | InputMediaVideo],
    animations: list[InputMediaAnimation],
    caption: str,
    media_refs: Sequence[AnyMediaRef],
    *,
    _t: PreLocaleSelector,
) -> list[CacheMedia] | None:
    """发送多个媒体（动图逐条、图片视频分批），返回 CacheMedia 列表。"""
    media_list: list[CacheMedia] = []
    not_cache = False
    if len([i for i in media_refs if isinstance(i, AniRef)]) > GIF_ONLY_SKIP_DOWNLOAD_COUNT_THRESHOLD:
        not_cache = True
        await sender.text(
            format_label(_t("GIF 过多跳过上传, 请自行下载")),
            reply_markup=build_gif_button(media_refs),
        )
    else:
        for ani in animations:
            await sender.upload_photo()
            caption_ = caption if ani == animations[-1] and not photos_videos else ""
            try:
                sent = await sender.animation(media_input(ani.media), caption=caption_)
            except Exception as e:
                logger.warning(f"上传失败 {e}, 使用兼容模式上传")
                not_cache = True
                await sender.upload_document()
                await sender.force_document(media_input(ani.media), caption=caption_)
            else:
                if sent and sent.document:
                    media_list.append(CacheMedia(type=CacheMediaType.DOCUMENT, file_id=sent.document.file_id))
                elif sent and sent.animation:
                    media_list.append(CacheMedia(type=CacheMediaType.ANIMATION, file_id=sent.animation.file_id))

    try:
        for batch in batched(photos_videos, 10):
            if batch[-1] == photos_videos[-1]:
                batch[0].caption = caption

            await sender.upload_photo()
            sent_msgs = await sender.media_group(list(batch))
            for m in sent_msgs:
                if cm := cache_media_from_message(m):
                    media_list.append(cm)
    except Exception as e:
        logger.warning(f"上传失败 {e}, 使用兼容模式上传")
        input_documents: list[InputMediaDocument] = [
            InputMediaDocument(media=media_input(item.media)) for item in photos_videos
        ]
        for document_batch in batched(input_documents, 10):
            if document_batch[-1] == input_documents[-1]:
                document_batch[-1].caption = caption

            await sender.upload_document()
            await sender.media_group(list(document_batch))
        return None

    return None if not_cache else media_list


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
