"""MessageSender 核心类：底层发送、重试、定时删除、chat_action。

从 plugins/parse/sender.py 拆出（步骤 2），只搬移不改行为。
"""

import asyncio
import os
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from functools import partial
from typing import Any, BinaryIO, cast

from pyrogram import Client, enums
from pyrogram.errors import FloodWait, Forbidden, SlowmodeWait, WebpageCurlFailed, WebpageMediaEmpty
from pyrogram.types import (
    InlineKeyboardMarkup as Ikm,
)
from pyrogram.types import (
    InputMediaDocument,
    InputMediaPhoto,
    InputMediaVideo,
    InputRichMessage,
    LinkPreviewOptions,
    Message,
)

from log import logger
from repo.settings import SettingsConfig
from utils.helpers import to_list

logger = logger.bind(name="ParseSender")
MAX_RETRIES = 5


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
