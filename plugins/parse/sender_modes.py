"""发送模式：Raw / Zip 打包上传、富文本媒体发送。

从 plugins/parse/sender.py 拆出（步骤 2），只搬移不改行为。
"""

import asyncio
import os
from itertools import batched

from easy_ai18n import PreLocaleSelector
from parsehub.types import AniFile, LivePhotoFile
from pyrogram.types import (
    InputMediaDocument,
    InputRichBlock,
    InputRichBlockAnimation,
    InputRichBlockDocument,
    InputRichBlockPhoto,
    InputRichBlockVideo,
    Message,
)

from core import bs
from log import logger
from plugins.helpers import build_caption, format_label
from plugins.parse.cache import cache_media_from_rich_message
from plugins.parse.rich import RICH_MEDIA_LIMIT, rich_media_messages
from plugins.parse.sender_core import MessageSender
from plugins.parse.sender_media import build_gif_button, media_input
from services import CacheMedia, CacheMediaType, PipelineResult, StatusReporter
from utils.helpers import PartialSendError, pack_dir_to_zip, to_list

logger = logger.bind(name="ParseSender")

MAX_ZIP_BYTES = 2 * 1024**3


async def send_raw(
    sender: MessageSender,
    result: PipelineResult,
    reporter: StatusReporter,
    *,
    _t: PreLocaleSelector,
    custom_content: str = "",
) -> bool:
    """Raw 模式：将文件以原始文档形式上传。返回是否发送成功
    （失败已 report_error，调用方不得记为成功，审计第五批 #1）。"""
    logger.debug("Raw 模式, 直接上传文件")
    await reporter.report(_t("上 传 中..."))
    try:
        caption = build_caption(result.parse_result, config=sender.config, custom_content=custom_content)
        docs: list[InputMediaDocument] = []
        gifs = []
        livephoto_videos: dict[int, InputMediaDocument] = {}

        for processed in result.processed_list:
            file_paths = processed.output_paths or [processed.source.path]
            if getattr(processed, "as_photos", False):
                # 轮播拆帧：全部帧图进 document 组（caption 挂第一个）
                docs.extend(InputMediaDocument(media=str(fp)) for fp in file_paths)
                continue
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
            # caption 挂第一批第一个文件，一条消息发完，不再单独发文本；
            # 超 TG caption 上限 1024 时保留单独文本，避免整批被拒丢正文。
            caption_separate = len(caption) > 1024 or not docs
            if docs and not caption_separate:
                docs[0].caption = caption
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
            if caption_separate:
                await sender.text_no_preview(caption)

    except Exception as e:
        logger.opt(exception=e).debug("详细堆栈")
        logger.error(f"Raw 模式上传失败: {e}")
        await reporter.report_error(_t("上传"), e)
        return False
    else:
        await reporter.dismiss()
        return True
    finally:
        result.cleanup()


async def send_zip(
    sender: MessageSender,
    result: PipelineResult,
    reporter: StatusReporter,
    *,
    _t: PreLocaleSelector,
    custom_content: str = "",
) -> bool:
    """Zip 模式：打包上传。返回是否发送成功（同 send_raw）。"""
    logger.debug("Zip 模式, 开始打包")
    await reporter.report(_t("打 包 中..."))
    try:
        caption = build_caption(result.parse_result, config=sender.config, custom_content=custom_content)
        if result.output_dir is None:
            raise ValueError("缺少打包目录")
        # 打包前预检总大小：超过 TG 2GB 上限打包了也发不出去，
        # 先报错而不是白占磁盘/CPU（审计第三批 #21）。
        total_size = sum(
            f.stat().st_size for f in result.output_dir.rglob("*") if f.is_file()
        )
        if total_size > MAX_ZIP_BYTES:
            raise ValueError(f"打包内容过大: {total_size / 1024**3:.1f}GB，超过发送上限")
        pack_path = await asyncio.to_thread(pack_dir_to_zip, result.output_dir)
    except Exception as e:
        logger.opt(exception=e).debug("详细堆栈")
        logger.error(f"打包失败: {e}")
        await reporter.report_error(_t("打包"), Exception("..."))
        return False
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
        return False
    else:
        await reporter.dismiss()
        return True
    finally:
        if not bs.debug_skip_cleanup:
            logger.debug("清理压缩包")
            os.remove(pack_path)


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
    sent_messages = 0
    for message in rich_media_messages(blocks, caption_blocks, slideshow=slideshow, limit=RICH_MEDIA_LIMIT):
        await sender.upload_photo()
        try:
            sent = await sender.rich_message(message)
        except Exception as e:
            if sent_messages:
                # 已发出一部分：上抛 PartialSendError，调用方不得整批重发
                raise PartialSendError(f"富媒体部分发送后失败: {e}", sent_count=sent_messages) from e
            raise
        sent_messages += 1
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
