"""实况照片：构建实况相册条目、以 Telegram 实况照片形式发送。

从 plugins/parse/sender.py 拆出（步骤 2），只搬移不改行为。
"""

from collections.abc import Sequence
from pathlib import Path

from parsehub.types import ImageFile, LivePhotoFile
from pyrogram import utils
from pyrogram.types import ReplyParameters

from log import logger
from plugins.helpers import get_thread_id
from plugins.parse.sender_core import MessageSender, flood_retry
from services.media import ProcessedMedia
from utils.tg_live_photo import send_live_photos

logger = logger.bind(name="ParseSender")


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
    items: list[tuple[Path, Path | None, int, int, int]],
    caption: str,
) -> None:
    """以 Telegram 实况照片形式发送（照片+动图一体）。

    reply/话题/business_connection 与其他发送路径一致透传，
    invoke 走 flood_retry 全局冷却（批次 C #2，此前裸发落到
    话题外且冷却期照样打 API）。
    """
    msg = sender.msg
    chat_id = msg.chat.id
    # 与 msg.reply_*/answer_* 填充口径一致：thread 取消息自带值
    thread_id = getattr(msg, "message_thread_id", None) or (
        get_thread_id(msg) if getattr(msg.chat, "is_forum", False) else None
    )
    reply_parameters = (
        ReplyParameters(message_id=msg.id) if sender.config.reply_msg else None
    )
    reply_to = await utils.get_reply_to(
        sender.cli,
        reply_parameters,
        message_thread_id=thread_id,
        direct_messages_topic_id=getattr(msg, "direct_messages_topic_id", None),
    )
    ids = await send_live_photos(
        sender.cli,
        chat_id,
        items,
        caption=caption,
        reply_to=reply_to,
        business_connection_id=getattr(msg, "business_connection_id", None),
        invoke=flood_retry,
    )
    # 发送已成功：仅定时删除需要 Message 对象才逐条取，取失败
    # 只记日志——此前无条件取消息，失败冒泡被当发送失败整批
    # 回退重发，用户收到重复媒体（批次 C #1）。
    if sender.delete_after_seconds is None:
        return
    messages = []
    for i in ids:
        if not i:
            continue
        try:
            messages.append(await sender.cli.get_messages(chat_id, i))
        except Exception as e:
            logger.warning(f"实况照片取消息失败（已发送，跳过定时删除）: msg_id={i}, error={e}")
    sender._delete_later(messages)
