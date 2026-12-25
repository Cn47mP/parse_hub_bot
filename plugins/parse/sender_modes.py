"""发送模式：Raw / Zip 打包上传、富文本媒体发送。

从 plugins/parse/sender.py 拆出（步骤 2），只搬移不改行为。
批次 C：caption 共享计划（超 1024 分离文本）、多批部分成功
不整任务重试（mark_no_auto_retry + 记失败 + 通知缺失）、文件
送达后收尾文本/dismiss/删包 best-effort 不翻转成功。
"""

import asyncio
import os
from itertools import batched
from pathlib import Path

from easy_ai18n import PreLocaleSelector
from parsehub.types import AniFile, LivePhotoFile
from pyrogram.types import (
    InputMediaDocument,
    InputRichBlock,
    InputRichBlockAnimation,
    InputRichBlockAudio,
    InputRichBlockDocument,
    InputRichBlockPhoto,
    InputRichBlockVideo,
    Message,
)

from core import bs
from log import logger
from plugins.helpers import build_caption, format_label, plan_caption
from plugins.parse.cache import cache_media_from_rich_message
from plugins.parse.rich import RICH_MEDIA_LIMIT, rich_media_input_order, rich_media_messages
from plugins.parse.sender_core import MessageSender
from plugins.parse.sender_media import build_gif_button, media_input
from services import CacheMedia, CacheMediaType, PipelineResult, StatusReporter
from services.parser import mark_no_auto_retry, mark_partial_failure
from utils.helpers import PartialSendError, pack_dir_to_zip, to_list

logger = logger.bind(name="ParseSender")

MAX_ZIP_BYTES = 2 * 1024**3
# TG 单文件上限 2GB：/raw 发送前预检，超限中途失败会让已发
# 批次在队列重试时重复（批次 C #13）
MAX_FILE_BYTES = 2 * 1024**3


async def _best_effort_dismiss(reporter: StatusReporter) -> None:
    try:
        await reporter.dismiss()
    except Exception as e:
        logger.warning(f"dismiss 失败（忽略）: {e}")


async def send_raw(
    sender: MessageSender,
    result: PipelineResult,
    reporter: StatusReporter,
    *,
    _t: PreLocaleSelector,
    custom_content: str = "",
) -> bool:
    """Raw 模式：将文件以原始文档形式上传。返回是否发送成功
    （失败已 report_error，调用方不得记为成功，审计第五批 #1）。

    部分成功（已发批次后失败）：mark_no_auto_retry 阻止队列整
    任务重试重复，返回 False 记失败保留原消息，并 report_error
    通知缺失部分——不静默记成功（批次 C #4）。
    """
    logger.debug("Raw 模式, 直接上传文件")
    await reporter.report(_t("上 传 中..."))
    sent_count = 0
    try:
        caption = build_caption(result.parse_result, config=sender.config, custom_content=custom_content)
        caption, overflow = plan_caption(caption)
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

        # 单文件大小预检：任一文件 >2GB 提前失败，不发一半再爆
        for doc in docs + gifs + list(livephoto_videos.values()):
            path = Path(str(doc.media))
            try:
                size = path.stat().st_size
            except OSError:
                continue
            if size > MAX_FILE_BYTES:
                mark_no_auto_retry()
                raise ValueError(f"文件过大: {size / 1024**3:.1f}GB，超过发送上限")

        if len(docs + gifs) == 1:
            all_docs = docs + gifs
            # 纯 GIF 单文件：caption 分离文本（既定例外），文件不挂
            single_caption = "" if gifs and overflow is None and len(caption) > 0 and not docs else caption
            if gifs and not docs:
                overflow = overflow or caption
                single_caption = ""
            await sender.upload_document()
            sent_msg = await sender.force_document(media_input(all_docs[0].media), caption=single_caption)
            sent_count += 1
            if livephoto_videos and sent_msg:
                await sender.reply_to(sent_msg).force_document(
                    media_input(livephoto_videos[0].media),
                    use_reply_policy=False,
                )
                sent_count += 1
            await sender.overflow_text(overflow)
        else:
            # caption 挂第一批第一个文件，一条消息发完，不再单独发文本；
            # 超限（overflow）或纯 GIF 时分离文本，文件送达后 best-effort 发。
            caption_separate = overflow is not None or not docs
            if docs and not caption_separate:
                docs[0].caption = caption
            msgs: list[Message] = []
            for batch in batched(docs, 10):
                await sender.upload_document()
                mg = await sender.media_group(list(batch))
                msgs.extend(mg)
                sent_count += len(batch)
            if livephoto_videos:
                for idx, media_doc in livephoto_videos.items():
                    await sender.upload_document()
                    await sender.reply_to(msgs[idx]).force_document(
                        media_input(media_doc.media),
                        use_reply_policy=False,
                    )
                    sent_count += 1
            # 收尾文本 best-effort：文件已送达，文本失败不翻转成功
            if gifs:
                try:
                    await sender.text(
                        format_label(_t("GIF 下载链接")),
                        reply_markup=build_gif_button(to_list(result.parse_result.media)),
                    )
                except Exception as e:
                    logger.warning(f"GIF 链接文本发送失败（文件已送达，忽略）: {e}")
            if caption_separate:
                await sender.overflow_text(overflow or caption)

    except Exception as e:
        logger.opt(exception=e).debug("详细堆栈")
        if sent_count:
            mark_partial_failure()
            logger.error(f"Raw 模式部分发送后失败（已发 {sent_count} 个）: {e}")
            await reporter.report_error(
                _t("上传"),
                PartialSendError(
                    f"已发送 {sent_count} 个文件后失败，剩余未发送: {e}", sent_count=sent_count
                ),
            )
        else:
            logger.error(f"Raw 模式上传失败: {e}")
            await reporter.report_error(_t("上传"), e)
        return False
    else:
        await _best_effort_dismiss(reporter)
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
    pack_path: Path | None = None
    try:
        caption = build_caption(result.parse_result, config=sender.config, custom_content=custom_content)
        caption, overflow = plan_caption(caption)
        if result.output_dir is None:
            raise ValueError("缺少打包目录")
        # 打包前预检总大小：超过 TG 2GB 上限打包了也发不出去，
        # 先报错而不是白占磁盘/CPU（审计第三批 #21）。
        total_size = sum(
            f.stat().st_size for f in result.output_dir.rglob("*") if f.is_file()
        )
        if total_size > MAX_ZIP_BYTES:
            mark_no_auto_retry()
            raise ValueError(f"打包内容过大: {total_size / 1024**3:.1f}GB，超过发送上限")
        pack_path = Path(await asyncio.to_thread(pack_dir_to_zip, result.output_dir))
        # 压缩后仍可能因容器开销超限，上传前再验一次
        if pack_path.stat().st_size > MAX_ZIP_BYTES:
            mark_no_auto_retry()
            raise ValueError("压缩包超过发送上限")
    except Exception as e:
        logger.opt(exception=e).debug("详细堆栈")
        logger.error(f"打包失败: {e}")
        await reporter.report_error(_t("打包"), e)
        if pack_path is not None and not bs.debug_skip_cleanup:
            pack_path.unlink(missing_ok=True)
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
        # 已送达：分离 caption 与 dismiss/删包全部 best-effort
        await sender.overflow_text(overflow)
        await _best_effort_dismiss(reporter)
        return True
    finally:
        if not bs.debug_skip_cleanup:
            logger.debug("清理压缩包")
            try:
                os.remove(pack_path)
            except OSError as e:
                logger.warning(f"清理压缩包失败（忽略）: {e}")


async def send_rich_media(
    sender: MessageSender,
    blocks: list[InputRichBlock],
    caption_blocks: list[InputRichBlock],
    *,
    slideshow: bool,
) -> list[CacheMedia] | None:
    """图文/多媒体以富文本消息发送: 所有媒体进幻灯片/拼图(超出上限自动分条,
    文档/音频独立块计入上限), caption 块附在最后一条。
    返回缓存媒体, 与返回块数不符时返回 None。"""
    if not blocks:
        raise ValueError("无可发送富媒体块")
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

    # 幻灯片/拼图里的视频会被 Tg 以 animation 块返回, 块类型不可信,
    # 按实际发出顺序与输入块配对取输入类型（fold 时 standalone 在前）
    media_inputs = rich_media_input_order(blocks, slideshow=slideshow, limit=RICH_MEDIA_LIMIT)
    if len(media_list) != len(media_inputs):
        logger.warning(f"富文本媒体数量不符: sent={len(media_inputs)}, got={len(media_list)}, 不写缓存")
        return None
    type_map: dict[type, CacheMediaType] = {
        InputRichBlockPhoto: CacheMediaType.PHOTO,
        InputRichBlockVideo: CacheMediaType.VIDEO,
        InputRichBlockAnimation: CacheMediaType.ANIMATION,
        InputRichBlockAudio: CacheMediaType.AUDIO,
        InputRichBlockDocument: CacheMediaType.DOCUMENT,
    }
    return [
        CacheMedia(
            type=type_map.get(type(block), cm.type),
            file_id=cm.file_id,
            cover_file_id=cm.cover_file_id,
            width=getattr(cm, "width", 0),
            height=getattr(cm, "height", 0),
            duration=getattr(cm, "duration", 0),
        )
        for block, cm in zip(media_inputs, media_list, strict=True)
    ]
