import asyncio
import html
import re
from collections.abc import Awaitable, Callable
from typing import Any

from easy_ai18n import PreLocaleSelector
from pyrogram import Client
from pyrogram.errors import FloodWait, Forbidden, SlowmodeWait
from pyrogram.types import LinkPreviewOptions, Message

from core import bs
from db import get_session
from log import logger, redact_text
from plugins.context import get_config_target
from plugins.helpers import format_label
from plugins.parse.sender import MessageSender
from repo.settings import SettingsConfig
from services import SettingsService, StatusReporter

logger = logger.bind(name="ParseReporter")


async def disable_progress_on_report_forbidden(msg: Message, config: SettingsConfig) -> None:
    """状态消息无权限时自动关闭解析进度。"""
    config.noprogress = True
    target = get_config_target(msg, include_member=False)
    async with get_session() as session:
        await SettingsService(session).patch_config(target=target, noprogress=True)
    logger.warning(f"已自动关闭解析进度: {target}")


class _CoalescedReporter:
    """状态消息 fire-and-forget 合并（第六批）：report() 不再 await RPC
    堵关键路径，只记最新文本由后台任务串行编辑；连续进度只发最新一条。
    report_error/dismiss 前先停合并、等在途编辑收尾，保证终局消息
    不被迟到的进度覆盖、状态消息不删后重生。"""

    _pending: tuple[str, dict[str, Any]] | None = None
    _worker: asyncio.Task[None] | None = None
    _error_cleanup_task: asyncio.Task[None] | None = None
    _closed: bool = False
    # 固定后缀（如 HDR 开关提示）：跟随每条状态消息，进度编辑不覆盖
    _status_suffix: str = ""

    def set_status_suffix(self, suffix: str) -> None:
        self._status_suffix = suffix

    def _schedule(self, text: str, kwargs: dict[str, Any]) -> None:
        if self._closed:
            return
        self._pending = (text, kwargs)
        if self._worker is None or self._worker.done():
            self._worker = asyncio.create_task(self._drain())

    async def _drain(self) -> None:
        while self._pending is not None:
            text, kwargs = self._pending
            self._pending = None
            try:
                await self._edit_text(text, **kwargs)
            except Exception as e:
                logger.warning(f"状态消息编辑失败（忽略）: {e}")

    async def _flush_stop(self) -> None:
        """停合并：丢弃未发进度，等在途编辑完成。终局动作前调用。

        worker 异常不得冒泡：此前 dismiss/report_error 会被在途
        编辑的错误翻转/掩盖（批次 C #8）。
        """
        self._closed = True
        self._pending = None
        if self._worker is not None and not self._worker.done():
            try:
                await self._worker
            except Exception as e:
                logger.warning(f"状态消息在途编辑失败（忽略）: {e}")
        self._worker = None

    async def _edit_text(self, text: str, **kwargs: Any) -> None:  # pragma: no cover
        raise NotImplementedError


_LOCAL_PATH_RE = re.compile(r"(?<![\w.:])/(?:home|opt|tmp|var|root|usr|etc|mnt|data)(?:/[^\s'\"<>]+)+")


def _error_text(stage_label: str, error: Exception) -> str:
    """错误文本：脱敏后转义进代码块并截断，避免反引号/超 4096 使
    编辑本身失败、掩盖原错误（批次 C #8）；本地路径与签名 URL/cookie
    不发给用户（审查复核 C23，zip 打包失败曾把含本地路径的异常直发）。"""
    detail = html.escape(_LOCAL_PATH_RE.sub("<path>", redact_text(str(error)))).replace("`", "&#96;")
    text = f"{stage_label} \n```\n{detail}```"
    if len(text) > 4000:
        text = text[:3990] + "…```"
    return text


class MessageStatusReporter(_CoalescedReporter, StatusReporter):
    """基于 Telegram Message 的状态报告器"""

    def __init__(
        self,
        cli: Client,
        user_msg: Message,
        *,
        t: PreLocaleSelector,
        config: SettingsConfig,
        on_forbidden: Callable[[Message, SettingsConfig], Awaitable[None]] | None = None,
    ):
        self._cli = cli
        self._user_msg = user_msg
        self._msg: Message | None = None
        self._t = t
        self._config = config
        self._on_forbidden = on_forbidden
        self._pending = None
        self._worker = None
        self._closed = False

    async def report(self, text: str) -> None:
        if self._config.noprogress:
            return
        self._schedule(format_label(text) + self._status_suffix, {})

    async def report_error(self, stage: str, error: Exception) -> None:
        await self._flush_stop()
        if self._config.hide_error:
            # hide_error 也要删进度消息，此前直接 return 留尾巴
            await self.dismiss()
            return
        try:
            t = format_label(self._t(f"{stage}错误:"))
            text = self._t(_error_text(t, error))
            if bs.demo_mode:
                text += self._t("\n\n<b>问题反馈: @MisakaSisters</b>")
            await self._edit_text(
                text,
                link_preview_options=LinkPreviewOptions(is_disabled=True),
            )
        except Exception as e:
            logger.warning(f"错误状态消息发送失败（忽略）: {e}")
        if self._config.keep_error_log:
            return

        async def fn() -> None:
            await asyncio.sleep(15)
            await self.dismiss()

        loop = asyncio.get_running_loop()
        self._error_cleanup_task = loop.create_task(fn())

    async def dismiss(self) -> None:
        await self._flush_stop()
        if self._msg:
            try:
                await self._msg.delete()
            except Exception as e:
                logger.debug(f"状态消息删除失败（忽略）: {e}")
            self._msg = None

    async def _edit_text(self, text: str, **kwargs: Any) -> None:
        try:
            if self._msg is None:
                self._msg = await MessageSender(self._cli, self._user_msg, self._config).text(text, **kwargs)
            else:
                if self._msg.text != text:
                    await self._msg.edit_text(text, **kwargs)
        except (FloodWait, SlowmodeWait, TimeoutError):
            pass
        except Forbidden as e:
            logger.warning(f"状态消息发送失败, Bot 无权限: {e}")
            if self._on_forbidden:
                try:
                    await self._on_forbidden(self._user_msg, self._config)
                except Exception as cb_error:
                    logger.warning(f"状态消息无权限回调失败（忽略）: {cb_error}")
        except Exception as e:
            # MessageNotModified/删除权限/网络等：状态消息是附属品，
            # 失败不得翻转正文发送结果
            logger.debug(f"状态消息编辑失败（忽略）: {e}")


class InlineStatusReporter(_CoalescedReporter, StatusReporter):
    """基于 inline_message_id 的状态报告器"""

    def __init__(
        self,
        cli: Client,
        inline_message_id: str,
        caption: str = "",
        *,
        t: PreLocaleSelector,
        user_config: SettingsConfig,
    ):
        self._cli = cli
        self._mid = inline_message_id
        self._caption = caption
        self._last_text: str | None = None
        self._t = t
        self._user_config = user_config
        self._pending = None
        self._worker = None
        self._closed = False

    @property
    def inline_message_id(self) -> str:
        return self._mid

    async def report(self, text: str) -> None:
        text = format_label(text) + self._status_suffix
        full = f"{self._caption}\n{text}" if self._caption else text
        if full == self._last_text:
            return
        self._last_text = full
        self._schedule(full, {})

    async def _edit_text(self, text: str, **kwargs: Any) -> None:
        await self._edit_inline_text(inline_message_id=self._mid, text=text, **kwargs)

    async def report_error(self, stage: str, error: Exception) -> None:
        await self._flush_stop()
        if self._user_config.hide_error:
            # 不留进度文本：还原为原 caption（best-effort）
            if self._caption:
                await self._edit_inline_text(inline_message_id=self._mid, text=self._caption)
            return
        try:
            text = self._t(_error_text(format_label(f"{stage}错误:"), error))
            if bs.demo_mode:
                text += self._t("\n\n<b>问题反馈: @MisakaSisters</b>")
            await self._edit_inline_text(
                inline_message_id=self._mid, text=text, link_preview_options=LinkPreviewOptions(is_disabled=True)
            )
        except Exception as e:
            logger.warning(f"inline 错误状态发送失败（忽略）: {e}")

        if self._user_config.keep_error_log:
            return

        async def fn() -> None:
            await asyncio.sleep(15)
            await self._edit_inline_text(
                inline_message_id=self._mid,
                text=self._caption,
                link_preview_options=LinkPreviewOptions(is_disabled=True),
            )

        loop = asyncio.get_running_loop()
        self._error_cleanup_task = loop.create_task(fn())

    async def _edit_inline_text(self, **kwargs: Any) -> None:
        try:
            await self._cli.edit_inline_text(**kwargs)
        except (FloodWait, SlowmodeWait, TimeoutError):
            pass
        except Forbidden as e:
            logger.warning(f"消息发送失败, Bot 无权限: {e}")
        except Exception as e:
            logger.debug(f"inline 状态编辑失败（忽略）: {e}")

    async def dismiss(self) -> None:
        await self._flush_stop()
