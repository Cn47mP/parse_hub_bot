"""MessageSender 核心类：底层发送、重试、定时删除、chat_action。

从 plugins/parse/sender.py 拆出（步骤 2），只搬移不改行为。
"""

import asyncio
import math
import os
import random
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field, replace
from functools import partial
from typing import Any, BinaryIO, ClassVar, cast

from pyrogram import Client, enums
from pyrogram.errors import (
    FloodPremiumWait,
    FloodWait,
    Forbidden,
    SlowmodeWait,
    WebpageCurlFailed,
    WebpageMediaEmpty,
)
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
from utils.helpers import PartialSendError, to_list

logger = logger.bind(name="ParseSender")
MAX_RETRIES = 5
# FloodWait 原地等待上限（秒）：超过就上抛转队列延迟重试（上限
# 1 小时，见 queue），不占发送锁堵同聊天（审查复核 C16）。
MAX_FLOOD_WAIT = 30.0
MAX_FLOOD_QUEUE_WAIT = 3600.0

# 全局冷却：FloodWait 是 bot 全局限制，一个聊天撞上后其他聊天/
# inline/guest 继续撞只会延长限制。记录冷却截止时刻（monotonic），
# 所有发送在尝试前先等冷却结束。剩余冷却超过 MAX_FLOOD_WAIT 时
# 快速失败且**不发新请求**——此前直接尝试等于冷却期继续撞限流，
# 全局冷却形同虚设（批次 C #7）。
_flood_cooldown_until = 0.0


def _note_flood_wait(seconds: float) -> None:
    global _flood_cooldown_until
    _flood_cooldown_until = max(_flood_cooldown_until, time.monotonic() + seconds)


async def _wait_flood_cooldown() -> None:
    while True:
        remaining = _flood_cooldown_until - time.monotonic()
        if remaining <= 0:
            return
        if remaining > MAX_FLOOD_WAIT:
            raise FloodWait(math.ceil(remaining))
        # 睡醒复查（冷却可能被其他任务延长）+ 抖动防同刻齐发
        await asyncio.sleep(remaining + random.uniform(0, min(1.0, remaining * 0.1)))


def flood_cooldown_remaining() -> float:
    """全局 FloodWait 冷却剩余秒数（队列延迟重试用）。"""
    return max(0.0, _flood_cooldown_until - time.monotonic())


def is_flood_or_forbidden(e: BaseException) -> bool:
    """限流/权限类错误：降级 document 再打一轮只会再撞一次。"""
    return isinstance(e, FloodWait | FloodPremiumWait | SlowmodeWait | Forbidden)


async def flood_retry[T](send_coro_fn: Callable[[], Awaitable[T]]) -> T:
    """带 FloodWait 处理的发送重试：等待有上限 + 全局冷却。

    inline/guest 的 answer/invoke 也走这里（审计第三批 #15）。
    FloodPremiumWait 与 FloodWait 同等处理；等待超过上限直接上抛，
    不占发送锁/不挂死请求。
    """
    for attempt in range(MAX_RETRIES):
        await _wait_flood_cooldown()
        try:
            return await send_coro_fn()
        except (FloodWait, FloodPremiumWait, SlowmodeWait) as e:
            wait_seconds = float(e.seconds or 0.5)
            # SlowmodeWait 是单聊天慢速模式，不是 bot 全局限制，
            # 不记全局冷却误伤其他聊天（审计第五批小项）。
            if not isinstance(e, SlowmodeWait):
                _note_flood_wait(wait_seconds)
            if wait_seconds > MAX_FLOOD_WAIT or attempt >= MAX_RETRIES - 1:
                logger.warning(f"{e.ID} 等待 {wait_seconds}s 超上限/重试耗尽, 放弃")
                raise
            logger.warning(f"{e.ID} 重试 ({attempt + 1}/{MAX_RETRIES})，等待 {wait_seconds}s")
            await asyncio.sleep(wait_seconds)
    raise RuntimeError("消息发送失败")


type ReplyMediaGroupItem = InputMediaPhoto | InputMediaVideo | InputMediaDocument
type PathType = str | os.PathLike[str]


@dataclass(frozen=True, slots=True)
class MessageSender:
    cli: Client
    msg: Message
    config: SettingsConfig
    delete_after_seconds: float | None = None
    # 本轮已发消息 ID（缺图补全删旧相册用，C2/C10）
    sent_message_ids: list[int] = field(default_factory=list)

    def delete_after(self, seconds: float | int | None) -> "MessageSender":
        if not seconds:
            return self
        return replace(self, delete_after_seconds=float(seconds))

    # 定时删除任务持引用防 GC（批次 C #13，此前 create_task 不保存）
    _delete_tasks: ClassVar[set[asyncio.Task[None]]] = set()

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

        task = asyncio.get_running_loop().create_task(fn())
        self._delete_tasks.add(task)
        task.add_done_callback(self._delete_tasks.discard)

    async def _send_and_schedule_delete[T](self, send_coro_fn: Callable[[], Awaitable[T]]) -> T:
        sent = await self._send(send_coro_fn)
        if isinstance(sent, Message) or isinstance(sent, list):
            for message in to_list(sent):
                if getattr(message, "id", None):
                    self.sent_message_ids.append(int(message.id))
            self._delete_later(sent)
        return sent

    @staticmethod
    async def _send[T](send_coro_fn: Callable[[], Awaitable[T]]) -> T:
        try:
            return await flood_retry(send_coro_fn)
        except Forbidden as e:
            logger.warning(f"消息发送失败, Bot 无权限: {e}")
            raise
        except Exception as e:
            logger.warning(f"消息发送失败: {e}")
            raise

    # 在途 chat_action 任务集合：fire-and-forget 需持引用防 GC，
    # 完成自动摘除。去重按 (chat_id, action)：此前只比 action，
    # A 聊天的提示会抑制 B 聊天的同类提示（批次 C #13）。
    _chat_action_tasks: ClassVar[set[asyncio.Task[None]]] = set()

    async def chat_action(self, action: enums.ChatAction) -> None:
        # chat_action 只是"正在上传"提示：fire-and-forget 不堵正文
        # 发送关键路径（第六批），失败（FloodWait 等）绝不能吞掉
        # 正文发送（审计第三批 #15）。同聊天同类提示在途时合并。
        chat = getattr(self.msg, "chat", None)
        chat_id = chat.id if chat else None
        key = (chat_id, action)
        if any(getattr(t, "_chat_action_key", None) == key for t in self._chat_action_tasks):
            return

        async def _send() -> None:
            try:
                await self.msg.reply_chat_action(action)
            except Exception as e:
                logger.debug(f"chat_action 失败, 忽略: {e}")

        task = asyncio.create_task(_send())
        task._chat_action_key = key  # type: ignore[attr-defined]
        self._chat_action_tasks.add(task)
        task.add_done_callback(self._chat_action_tasks.discard)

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

    async def overflow_text(self, text: str | None) -> None:
        """媒体已送达后的分离 caption/收尾文本：分段发送，只补发文本。

        每块重试 3 次；仍失败抛 PartialSendError——不记成功写 done
        让用户重发被跳过挡住（审查复核 C3），队列不整任务重试防
        媒体重复，用户手动重发宁可重复不可缺失。
        """
        if not text:
            return
        from plugins.helpers import split_text_chunks

        for chunk in split_text_chunks(text):
            last_error: Exception | None = None
            for attempt in range(3):
                try:
                    await self.text_no_preview(chunk)
                    last_error = None
                    break
                except Exception as e:
                    last_error = e
                    if attempt < 2:
                        await asyncio.sleep(5 * (attempt + 1))
            if last_error is not None:
                raise PartialSendError(
                    f"媒体已发送，分离 caption 文本发送失败: {last_error}", sent_count=1
                ) from last_error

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
