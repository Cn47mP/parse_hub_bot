"""解析流程步骤（步骤 2 从 handle_parse 拆出）。

handle_parse 本身只剩 thin orchestrator（见 plugins/parse/handlers.py）；
解析、缓存、结果分发各归以下小函数。只搬移不改行为。
"""

from __future__ import annotations

import asyncio
import copy
import time
from typing import TYPE_CHECKING
from urllib.parse import urlparse

from parsehub.types import AniRef, RichTextParseResult
from pyrogram.errors import (
    ExtendedMediaInvalid,
    FileIdInvalid,
    FileReferenceEmpty,
    FileReferenceExpired,
    FileReferenceInvalid,
    GroupedMediaInvalid,
    MediaEmpty,
    PhotoInvalid,
    SendMediaInvalid,
    TtlMediaInvalid,
)
from pyrogram.types import InputMediaPhoto, InputRichMessage

from core import bs
from log import logger
from plugins.helpers import (
    build_caption,
    create_richtext_telegraph,
    escape_caption_title,
    filter_rich_markdown_images,
    format_label,
    is_decorative_image_file,
    plan_caption,
    split_text_chunks,
)
from plugins.parse.cache import split_article_text
from plugins.parse.context import GIF_ONLY_SKIP_DOWNLOAD_COUNT_THRESHOLD, ParseOptions, ParseRequest
from plugins.parse.rich import build_rich_media_blocks, is_rich_media_result, rich_caption_blocks
from plugins.parse.sender import (
    MessageSender,
    build_gif_button,
    prepare_covers,
    send_cached,
    send_media,
    send_raw,
    send_rich_media,
    send_zip,
)
from repo.settings import ParseMode
from services import CacheEntry, CacheParseResult, ParsePipeline, ParseService
from services.cache import parse_cache, persistent_cache
from services.lanes import Lane, classify_lane, send_lock
from services.parser import mark_missing_media, mark_no_auto_retry, mark_partial_failure
from utils.helpers import PartialSendError, to_list
from utils.rate_limit import ParseRateLimitExceeded

if TYPE_CHECKING:
    from plugins.parse.reporters import MessageStatusReporter
    from services.pipeline import PipelineResult

logger = logger.bind(name="Parse")


async def _best_effort(coro, what: str) -> None:
    """收尾动作 best-effort：发送已成功时，写缓存/删状态消息失败
    不得把成功翻转成失败（用户会重发导致重复，审计第三批 #22）。"""
    try:
        await coro
    except Exception as e:
        logger.warning(f"收尾失败（忽略）: {what}: {e}")


async def _best_effort_dismiss(reporter: MessageStatusReporter) -> None:
    await _best_effort(reporter.dismiss(), "dismiss")


async def reset_cache_for_bypass(raw_url: str, req: ParseRequest) -> None:
    """/jxjx 重置的缓存半边（审查复核 A1）：执行时删对应形态的持久
    缓存条目并失效内存解析缓存，成功后由正常路径写入新缓存。失败
    保持无缓存，普通重发重新解析而不是命中作废的旧产物。"""
    await _best_effort(persistent_cache.remove(cache_key_url(raw_url, req)), "persistent_cache.remove")
    await _best_effort(parse_cache.pop(raw_url), "parse_cache.pop")


async def _best_effort_cache_set(key: str, entry: CacheEntry) -> None:
    await _best_effort(persistent_cache.set(key, entry), "persistent_cache.set")


# file_id 失效类错误（已核 kurigram 异常类）：只有这类才删缓存
# 回退解析；FloodWait/Forbidden/部分成功删缓存会把完好条目
# 永久删掉并整批重发重复（批次 C #3）。
_CACHE_INVALID_ERRORS = (
    FileIdInvalid,
    FileReferenceEmpty,
    FileReferenceExpired,
    FileReferenceInvalid,
    MediaEmpty,
    PhotoInvalid,
    GroupedMediaInvalid,
    ExtendedMediaInvalid,
    TtlMediaInvalid,
    SendMediaInvalid,
)


async def _report_partial(
    reporter: MessageStatusReporter, req: ParseRequest, e: PartialSendError
) -> bool:
    """部分成功终局语义：不自动重试（防重复）、记失败保留原
    消息（用户可手动决定是否重发）、通知缺失部分。返回 False。"""
    mark_partial_failure()
    logger.warning(f"部分发送后失败（已发 {e.sent_count} 条）, 不整任务重试: {e}")
    await reporter.report_error(req.t_("上传"), e)
    return False


def cache_key_url(raw_url: str, req_or_config: object) -> str:
    """持久缓存键：轮播保留音乐与否产物形态不同（视频 vs 原图集），
    必须分开缓存，否则切换 /cfg 开关后重发同一链接拿到旧形态。
    文章富文本/配图+文本、富文本/Telegraph 同理。

    主流程传 ParseRequest、inline/guest 传 SettingsConfig，统一在此
    解包——此前 inline/guest 用裸 raw_url 查缓存，与主流程形态后缀
    不一致，推特永不命中、形态跨用户串扰（批次 B #4）。
    rich_mode 只在开启时加后缀：关是默认态且旧缓存都在裸键下，
    加了会让全部存量缓存一次性失效；开态条目（rich）单独隔离即可。
    article_plain 形态与 rich_mode 无关，不叠加 rich 后缀。
    """
    config = getattr(req_or_config, "config", req_or_config)
    suffix = ""
    if getattr(config, "slideshow_keep_music", False):
        suffix += "#slideshow_keep_music=1"
    # HDR 直通与转码产物形态不同（原文件 vs H.264），分开缓存
    if getattr(config, "hdr_passthrough", False):
        suffix += "#hdr_passthrough=1"
    quality = str(getattr(config, "video_quality", "ultra"))
    if quality != "ultra":
        suffix += f"#quality={quality}"
    if getattr(config, "rich_media_mode", False):
        suffix += "#rich_media=1"
    if not getattr(config, "video_cover", True):
        suffix += "#video_cover=0"
    if not getattr(config, "article_rich_text", True):
        suffix += "#article_plain=1"
    elif getattr(config, "rich_mode", False):
        suffix += "#rich_mode=1"
    # 推特短视频转实况开关决定产物形态（实况 vs 普通视频），开关两态
    # 分开缓存；带后缀也顺带让功能上线前的推特旧缓存失效。
    if (urlparse(raw_url).hostname or "") in {
        "x.com",
        "www.x.com",
        "twitter.com",
        "www.twitter.com",
        "fixupx.com",
        "www.fixupx.com",
    }:
        suffix += f"#twitter_live={1 if getattr(config, 'twitter_live_photo', True) else 0}"
    return f"{raw_url}{suffix}"


async def resolve_raw_url(req: ParseRequest, reporter: MessageStatusReporter) -> str | None:
    """取原始链接；失败时上报并返回 None。"""
    try:
        # get_raw_url 在 pipeline 之外，无 _step 的超时保护；加 60s 兜底防止抖音 API 挂死
        return await asyncio.wait_for(ParseService().get_raw_url(req.url), timeout=60)
    except Exception as e:
        await reporter.report_error(req.t_("获取原始链接"), e)
        return None


async def try_cached_send(
    sender: MessageSender,
    raw_url: str,
    req: ParseRequest,
    reporter: MessageStatusReporter | None = None,
) -> bool | None:
    """命中 file_id 缓存则直接发送。

    返回 True=已发送（终结）、False=终结失败（不回退解析）、
    None=未命中或缓存失效（继续走解析）。
    失败分类（批次 C #3）：部分成功不删缓存不回退、记失败通知
    缺失；file_id 失效才删条目回退解析；FloodWait/Forbidden
    保留缓存直接失败（回退解析只会再撞限流/权限）；其他错误
    保留缓存记失败，队列可自动重试再命中缓存。
    """
    if req.bypass_cache:
        return None
    key = cache_key_url(raw_url, req)
    try:
        cached = await persistent_cache.get(key)
    except Exception as e:
        logger.warning(f"缓存读取失败, 降级为未命中继续解析: {e}")
        return None
    if cached is None:
        return None
    # 形态守卫（旧裸键条目可能串形态）：rich 条目只有 rich_mode 用户能发，
    # article_plain 条目只有配图模式能发；不匹配按未命中走解析，
    # 不删条目——别的用户形态对得上还能用。
    if cached.rich and not getattr(req.config, "rich_mode", False):
        return None
    if cached.article_plain and getattr(req.config, "article_rich_text", True):
        return None
    try:
        await send_cached(sender, cached, raw_url, custom_content=req.custom_content)
    except PartialSendError as e:
        if reporter is not None:
            return await _report_partial(reporter, req, e)
        mark_partial_failure()
        logger.warning(f"缓存部分发送后失败（已发 {e.sent_count} 条）, 不回退: {e}")
        return False
    except _CACHE_INVALID_ERRORS as e:
        logger.warning(f"缓存 file_id 失效, 删除条目并回退解析: {e}")
        try:
            await persistent_cache.remove(key)
        except Exception as remove_error:
            logger.warning(f"删除失效缓存条目失败: {remove_error}")
        return None
    except Exception as e:
        from plugins.parse.sender_core import is_flood_or_forbidden

        if is_flood_or_forbidden(e):
            # FloodWait 转队列延迟重试（不标 no_retry）；Forbidden
            # 重试同结果才标。缓存都保留不删（C8）。
            if type(e).__name__ == "Forbidden":
                mark_no_auto_retry()
            logger.warning(f"缓存发送遇限流/权限, 保留缓存失败: {e}")
            if reporter is not None:
                await reporter.report_error(req.t_("上传"), e)
            return False
        if req.attempt >= 2:
            # 确定性坏缓存每轮重试都命中同一条目走不到自愈：重试
            # 两轮仍失败就删条目，下一轮回退解析（C8）。
            logger.warning(f"缓存发送重试仍失败, 删除条目回退解析: {e}")
            try:
                await persistent_cache.remove(key)
            except Exception as remove_error:
                logger.warning(f"删除坏缓存条目失败: {remove_error}")
            return None
        logger.exception(e)
        logger.error("从缓存发送失败, 保留缓存条目")
        if reporter is not None:
            await reporter.report_error(req.t_("上传"), e)
        return False
    return True


async def run_pipeline(
    req: ParseRequest,
    reporter: MessageStatusReporter,
    raw_url: str,
    options: ParseOptions,
    cached_parse_result: object,
) -> tuple[ParsePipeline, PipelineResult | None, bool]:
    """跑一次 Pipeline。返回 (pipeline, result, waited)：waited 表示 Singleflight 等到了别人的结果。

    注意：pipeline 的 __exit__ 会删下载目录，必须等 dispatch 完成后再退出，
    所以这里不进 with，由调用方在分发完成后 `with pipeline:` 包住。
    旧代码里分发就在 with 块内；步骤 2 拆分时把 run_pipeline 单独抽出来，
    在 with 内 return，提前触发了清理，导致分发时文件已删、全部发送失败。
    """
    pipeline = ParsePipeline(
        req.url,
        raw_url,
        reporter,
        parse_result=cached_parse_result,
        singleflight=options.singleflight,
        skip_media_processing=options.skip_media_processing,
        slideshow_to_images=getattr(options, "slideshow_to_images", True),
        gif_only_skip_download_count_threshold=options.gif_only_skip_download_count_threshold,
        save_metadata=options.save_metadata,
        slideshow_keep_music=getattr(getattr(req, "config", None), "slideshow_keep_music", False),
        hdr_passthrough=getattr(getattr(req, "config", None), "hdr_passthrough", False),
        video_quality=str(getattr(getattr(req, "config", None), "video_quality", "ultra")),
        twitter_live_photo=getattr(getattr(req, "config", None), "twitter_live_photo", True),
        # 文章富文本模式跳过下载；关则下载配图走配图+文本发送
        richtext_skip_download=getattr(getattr(req, "config", None), "article_rich_text", True),
        # 封面与下载并行预下载（仅预览模式且开封面开关；raw/zip 不需要）
        prefetch_covers_enabled=(
            getattr(req, "mode", None) == ParseMode.PREVIEW
            and bool(getattr(getattr(req, "config", None), "video_cover", False))
        ),
        allow_missing_media=getattr(req, "mode", None) == ParseMode.PREVIEW,
        only_media_indices=(
            list(req.partial_state.get("missing_indices") or [])
            if getattr(req, "partial_state", None)
            else None
        ),
        t=req.t_,
    )
    try:
        result = await pipeline.run()
    except BaseException:
        pipeline.finish()
        pipeline.cleanup()
        raise
    return pipeline, result, pipeline.waited


async def dispatch_result(
    req: ParseRequest,
    sender: MessageSender,
    reporter: MessageStatusReporter,
    result: PipelineResult,
    raw_url: str,
) -> bool:
    """Pipeline 出结果后：写解析缓存，按富文本/普通结果分发。"""
    parse_result = result.parse_result
    # 解析缓存是跨用户共享对象：入缓存的必须是归一化链接的拷贝。
    # 此前直接 mutate parse_result.raw_url 为本用户带 xsec_token 的
    # 原链接再存入共享缓存，下一位用户命中后 Source 带的是别人的
    # token（批次 B #5）；且 parse_result 本身可能就是缓存里的共享
    # 对象，并发 mutate 还会互相覆盖。
    cached_obj = copy.copy(result.source_parse_result or parse_result)
    cached_obj.raw_url = raw_url
    await _best_effort(parse_cache.set(raw_url, cached_obj), "parse_cache.set")
    # 小红书 Source 链接保留用户原链接（含 xsec_token/短链）：上游会把
    # token 从 raw_url 清掉，点开就是风控页（2026-12-17 用户反馈）。
    # 只改本请求私有的拷贝，不写回共享对象。
    if getattr(parse_result.platform, "id", None) == "xhs":
        parse_result = copy.copy(parse_result)
        parse_result.raw_url = req.url

    if isinstance(parse_result, RichTextParseResult):
        async with send_lock(req.chat_id, priority=True):
            t_send = time.monotonic()
            if getattr(req.config, "article_rich_text", True):
                sent = await handle_rich_text(req, sender, reporter, parse_result, raw_url)
            else:
                sent = await handle_article_plain(req, sender, reporter, result, parse_result, raw_url)
        logger.info(f"分段耗时: 发送={time.monotonic() - t_send:.2f}s")
        return sent

    caption = build_caption(
        parse_result,
        config=req.config,
        custom_content=req.custom_content,
    )
    # 封面已在 pipeline 期间与下载并行预下载好；未预下载（如无视频
    # 封面引用）才在发送锁外现下：封面慢不堵同聊天后续作品。
    prepared_covers = result.prepared_covers
    cover_dir = None
    if prepared_covers is None and result.processed_list and getattr(req, "mode", None) == ParseMode.PREVIEW:
        prepared_covers, cover_dir = await prepare_covers(sender, parse_result, result.processed_list)
    try:
        async with send_lock(
            req.chat_id, priority=classify_lane(parse_result) is Lane.IMAGE
        ):
            t_send = time.monotonic()
            sent = await handle_plain_result(
                req, sender, reporter, result, parse_result, caption, raw_url,
                prepared_covers=prepared_covers,
            )
        logger.info(f"分段耗时: 发送={time.monotonic() - t_send:.2f}s")
        return sent
    finally:
        if cover_dir is not None:
            cover_dir.cleanup()


async def handle_rich_text(
    req: ParseRequest,
    sender: MessageSender,
    reporter: MessageStatusReporter,
    parse_result: RichTextParseResult,
    raw_url: str,
) -> bool:
    """富文本结果：rich_mode 直接发富文本消息，否则建 Telegraph 页面发预览。"""
    if req.config.rich_mode and req.chat_id:
        await sender.typing()
        # 小图标/分隔图先滤掉，少占 TG 富文本媒体名额
        filtered = await filter_rich_markdown_images(parse_result.markdown_content)
        rich_result = RichTextParseResult(
            title=parse_result.title, media=parse_result.media, markdown_content=filtered
        )
        rich_result.platform = parse_result.platform
        rich_result.raw_url = parse_result.raw_url
        caption = build_caption(rich_result, config=req.config, custom_content=req.custom_content, rich=True)
        try:
            await sender.rich_message(
                rich_message=InputRichMessage(markdown=caption),
            )
        except Exception as e:
            # 富文本媒体超 TG 上限（RICH_MESSAGE_MEDIA_TOO_MANY，
            # 微信长文配图多时实测）等发送失败：退回 Telegraph，
            # 不让整任务失败重试到死。
            logger.warning(f"富文本发送失败，退回 Telegraph: {e}")
        else:
            await _best_effort_cache_set(
                cache_key_url(raw_url, req),
                CacheEntry(
                    parse_result=CacheParseResult(
                        title=parse_result.title, content=filtered
                    ),
                    rich=True,
                ),
            )
            await _best_effort_dismiss(reporter)
            return True

    # Telegraph 发送
    logger.debug(f"富文本类型, 创建 Telegraph 页面: title={parse_result.title}")
    await sender.typing()
    try:
        ph_url = await create_richtext_telegraph(req.cli, parse_result)
    except Exception as e:
        logger.exception(e)
        await reporter.report_error(req.t_("创建 Telegraph 页面"), e)
        return False
    logger.debug(f"Telegraph 页面创建完成: {ph_url}")
    caption = build_caption(
        parse_result,
        ph_url,
        config=req.config,
        custom_content=req.custom_content,
    )
    for i, chunk in enumerate(split_text_chunks(caption)):
        if i == 0:
            await sender.text_with_preview_above(chunk)
        else:
            await sender.text_no_preview(chunk)
    await _best_effort_cache_set(
        cache_key_url(raw_url, req),
        CacheEntry(
            parse_result=CacheParseResult(title=parse_result.title, content=parse_result.content),
            telegraph_url=ph_url,
        ),
    )
    await _best_effort_dismiss(reporter)
    return True


# 分块逻辑在 plugins/parse/cache.py 与缓存补发共用；保留旧名供既有引用。
_split_article_text = split_article_text


async def handle_article_plain(
    req: ParseRequest,
    sender: MessageSender,
    reporter: MessageStatusReporter,
    result: PipelineResult,
    parse_result: RichTextParseResult,
    raw_url: str,
) -> bool:
    """文章非富文本模式（/cfg 关「文章富文本模式」）：配图相册 + 全文文本。

    缓存条目形态标记 article_plain + 全文存 article_text，content 只留
    空（标题在 title 字段），且等文本块全部发完才写缓存。此前 send_media
    的条目 content=全文、配图一发完就写缓存：命中时 caption 超 1024
    必失败回退、短文丢文本块形态、首次文本发送失败后重试命中缓存
    假成功丢全文（批次 B #3）。
    """
    title = (parse_result.title or "").strip()
    caption = f"**{escape_caption_title(title)}**" if title and not req.config.hide_title else ""
    # 与富文本/Telegraph 路径一致：小图标/分隔图不进配图相册。
    # processed 与 media refs 按下标对齐（封面取用），必须同步过滤。
    processed_list = result.processed_list
    media_refs = to_list(parse_result.media)
    keep = [
        not is_decorative_image_file(getattr(getattr(p, "source", None), "path", None))
        for p in processed_list
    ]
    if not all(keep):
        logger.info(f"文章配图过滤小图标/分隔图 {keep.count(False)} 张（共 {len(keep)} 张）")
        processed_list = [p for p, k in zip(processed_list, keep, strict=True) if k]
        if len(media_refs) == len(keep):
            parse_result = copy.copy(parse_result)
            parse_result.media = [r for r, k in zip(media_refs, keep, strict=True) if k]
    media_cache_entry = None
    if processed_list:
        await reporter.report(req.t_("上 传 中..."))
        try:
            media_cache_entry = await send_media(
                sender, parse_result, processed_list, caption, _t=req.t_
            )
        except PartialSendError as e:
            return await _report_partial(reporter, req, e)
        except Exception as e:
            logger.exception(e)
            await reporter.report_error(req.t_("上传"), e)
            return False
    text = (parse_result.content or "").strip()
    if title and text.startswith(title):
        text = text[len(title) :].strip()
    sent_chunks = 0
    try:
        for chunk in _split_article_text(text):
            await sender.text_no_preview(chunk)
            sent_chunks += 1
        if not processed_list and not text:
            await sender.text_no_preview(caption or raw_url)
    except Exception as e:
        if processed_list or sent_chunks:
            # 配图/部分文本已发：不整任务重试重复，通知缺失
            return await _report_partial(
                reporter, req,
                PartialSendError(
                    f"文章部分发送后失败: {e}",
                    sent_count=sent_chunks + (1 if processed_list else 0),
                ),
            )
        await reporter.report_error(req.t_("上传"), e)
        return False
    # 全部发完才写缓存：文本块失败时不留假成功条目，重试整任务重跑。
    if media_cache_entry is None:
        media_cache_entry = CacheEntry(
            parse_result=CacheParseResult(title=parse_result.title or "", content="")
        )
    media_cache_entry.parse_result.content = ""
    media_cache_entry.article_plain = True
    media_cache_entry.article_text = text
    await _best_effort_cache_set(cache_key_url(raw_url, req), media_cache_entry)
    await _best_effort_dismiss(reporter)
    return True


async def _send_completed_album(
    req: ParseRequest,
    sender: MessageSender,
    reporter: MessageStatusReporter,
    result: PipelineResult,
    parse_result: object,
    caption: str,
    raw_url: str,
) -> bool:
    """缺图补全（C2/C10）：已发 file_id + 新补图组完整相册，成功后删旧缺图相册。"""
    from itertools import batched

    state = req.partial_state or {}
    missing = list(state.get("missing_indices") or [])
    old_cache = list(state.get("cache_media") or [])
    # 新补图 processed 与 result.media_indices 对齐
    new_files = {}
    for idx, processed in zip(result.media_indices, result.processed_list, strict=False):
        paths = processed.output_paths or [processed.source.path]
        new_files[idx] = str(paths[0])
    total = int(state.get("total") or (len(old_cache) + len(missing)))
    items: list[InputMediaPhoto] = []
    cache_media = []
    from services import CacheMedia, CacheMediaType

    old_iter = iter(old_cache)
    for idx in range(total):
        if idx in missing:
            items.append(InputMediaPhoto(media=new_files[idx]))
            cache_media.append(None)  # 发送后按消息回填
        else:
            entry = next(old_iter)
            items.append(InputMediaPhoto(media=entry["file_id"]))
            cache_media.append(
                CacheMedia(type=CacheMediaType(entry["type"]), file_id=entry["file_id"])
            )
    caption, overflow = plan_caption(caption)
    sent_msgs = []
    batches = list(batched(items, 10))
    for batch_idx, batch in enumerate(batches):
        batch = list(batch)
        if batch_idx == len(batches) - 1:
            batch[-1].caption = caption
        await sender.upload_photo()
        sent_msgs.extend(await sender.media_group(batch))
    await sender.overflow_text(overflow)
    # 回填新补图 file_id 写完整缓存
    from plugins.parse.cache import cache_media_from_message

    for pos, msg in enumerate(sent_msgs):
        if pos < len(cache_media) and cache_media[pos] is None:
            cache_media[pos] = cache_media_from_message(msg)
    complete_media = [c for c in cache_media if c is not None]
    await _best_effort_cache_set(
        cache_key_url(raw_url, req),
        CacheEntry(
            parse_result=CacheParseResult(title=parse_result.title, content=parse_result.content),
            media=complete_media,
        ),
    )
    # 删旧缺图相册（完整版已送达后才删）
    chat_id = req.chat_id
    for msg_id in state.get("sent_message_ids") or []:
        try:
            await req.cli.delete_messages(chat_id, int(msg_id))
        except Exception as e:
            logger.warning(f"删除缺图旧相册失败（忽略）: msg_id={msg_id}, error={e}")
    await _best_effort_dismiss(reporter)
    return True


async def handle_plain_result(
    req: ParseRequest,
    sender: MessageSender,
    reporter: MessageStatusReporter,
    result: PipelineResult,
    parse_result: object,
    caption: str,
    raw_url: str,
    prepared_covers: dict[int, str] | None = None,
) -> bool:
    """普通（非富文本）结果：GIF 提示 / 纯文本 / RAW / ZIP / 富媒体 / 常规媒体发送。"""
    gif_only = all(isinstance(i, AniRef) for i in to_list(parse_result.media))
    if (
        getattr(req, "mode", None) == ParseMode.PREVIEW
        and gif_only
        and len(to_list(parse_result.media)) > GIF_ONLY_SKIP_DOWNLOAD_COUNT_THRESHOLD
    ):
        await sender.typing()
        chunks = split_text_chunks(caption)
        for i, chunk in enumerate(chunks):
            await sender.text_no_preview(
                chunk,
                reply_markup=build_gif_button(to_list(parse_result.media)) if i == len(chunks) - 1 else None,
            )
        await _best_effort_dismiss(reporter)
        return True

    if not result.processed_list:
        logger.debug("无媒体文件, 仅发送文本")
        await sender.typing()
        for chunk in split_text_chunks(caption):
            await sender.text_no_preview(chunk)
        cache_entry = CacheEntry(
            parse_result=CacheParseResult(title=parse_result.title, content=parse_result.content)
        )
        await _best_effort_cache_set(cache_key_url(raw_url, req), cache_entry)
        await _best_effort_dismiss(reporter)
        return True

    if req.mode == ParseMode.RAW:
        return await send_raw(sender, result, reporter, _t=req.t_, custom_content=req.custom_content)
    if req.mode == ParseMode.ZIP:
        return await send_zip(sender, result, reporter, _t=req.t_, custom_content=req.custom_content)

    if (
        req.config.rich_media_mode
        and is_rich_media_result(parse_result)
        and not result.missing_indices
        and not req.partial_state
    ):
        rich_outcome = await try_rich_media(req, sender, reporter, result, parse_result, raw_url)
        if rich_outcome is True:
            return True
        if rich_outcome is None:
            # 部分成功终局失败：已通知缺失，不退回常规重发
            return False

    logger.debug(f"开始上传媒体: media_count={len(result.processed_list)}")
    await reporter.report(req.t_("上 传 中..."))
    try:
        if req.partial_state:
            if result.missing_indices:
                if req.attempt < 3:
                    state = dict(req.partial_state)
                    state["missing_indices"] = result.missing_indices
                    mark_missing_media(state)
                    logger.info(f"补图仍缺 {len(result.missing_indices)} 张, 继续重试")
                    return False
                await sender.text_no_preview(
                    f"⚠️ 图集仍缺 {len(result.missing_indices)} 张，已保留先前发送的缺图版。"
                )
                await _best_effort_dismiss(reporter)
                return True
            return await _send_completed_album(
                req, sender, reporter, result, parse_result, caption, raw_url
            )
        if result.missing_indices:
            note = (
                f"\n\n⚠️ 图集缺 {len(result.missing_indices)} 张，正在重试补全，"
                "补齐后将删除本条并发送完整版。"
                if req.attempt < 3
                else f"\n\n⚠️ 图集缺 {len(result.missing_indices)} 张。"
            )
            caption = caption + note
        media_cache_entry = await send_media(
            sender, parse_result, result.processed_list, caption, _t=req.t_, prepared_covers=prepared_covers
        )
        if result.missing_indices and req.attempt < 3:
            # 缺图先发不写缓存/不记完成，队列重试补全（C2/C10）
            mark_missing_media(
                {
                    "missing_indices": result.missing_indices,
                    "sent_message_ids": (
                        media_cache_entry.sent_message_ids if media_cache_entry else []
                    ),
                    "cache_media": [
                        {"type": str(m.type), "file_id": m.file_id}
                        for m in (media_cache_entry.media or [])
                    ]
                    if media_cache_entry
                    else [],
                    "total": len(result.media_indices) + len(result.missing_indices),
                }
            )
            await _best_effort_dismiss(reporter)
            return False
        if media_cache_entry:
            await _best_effort_cache_set(cache_key_url(raw_url, req), media_cache_entry)
        await _best_effort_dismiss(reporter)
        return True
    except PartialSendError as e:
        return await _report_partial(reporter, req, e)
    except Exception as e:
        logger.exception(e)
        logger.error("上传失败, 以上为错误信息")
        await reporter.report_error(req.t_("上传"), e)
        return False


async def try_rich_media(
    req: ParseRequest,
    sender: MessageSender,
    reporter: MessageStatusReporter,
    result: PipelineResult,
    parse_result: object,
    raw_url: str,
) -> bool | None:
    """富媒体模式发送。True=成功终结，False=失败退回常规发送，
    None=部分成功终局失败（已通知缺失，不退回重发）。"""
    skip_gifs = (
        sum(isinstance(m, AniRef) for m in to_list(parse_result.media))
        > GIF_ONLY_SKIP_DOWNLOAD_COUNT_THRESHOLD
    )
    try:
        blocks = await build_rich_media_blocks(
            result, video_cover=req.config.video_cover, skip_gifs=skip_gifs
        )
        caption_blocks = rich_caption_blocks(
            parse_result.title,
            parse_result.content,
            raw_url,
            req.config,
            custom_content=req.custom_content,
        )
        media_list = await send_rich_media(sender, blocks, caption_blocks, slideshow=req.config.rich_slideshow)
    except PartialSendError as e:
        await _report_partial(reporter, req, e)
        return None
    except Exception as e:
        logger.warning(f"富文本媒体发送失败, 退回常规媒体发送: {e}")
        return False
    if skip_gifs:
        # 富媒体已送达，GIF 提示失败不翻转成功
        try:
            await sender.text(
                format_label(req.t_("GIF 过多跳过上传, 请自行下载")),
                reply_markup=build_gif_button(to_list(parse_result.media)),
            )
        except Exception as e:
            logger.warning(f"GIF 提示文本发送失败（富媒体已送达，忽略）: {e}")
    elif media_list is not None:
        await _best_effort_cache_set(
            cache_key_url(raw_url, req),
            CacheEntry(
                parse_result=CacheParseResult(title=parse_result.title, content=parse_result.content),
                media=media_list,
                rich_media=True,
            ),
        )
    await _best_effort_dismiss(reporter)
    return True


async def report_rate_limit(req: ParseRequest, exc: ParseRateLimitExceeded) -> None:
    """速率限制时（应通知才）告诉用户稍后重试。"""
    if not exc.should_notify:
        return
    logger.warning(f"速率限制 {exc.retry_after:.1f}s, chat_id={req.chat_id}, msg_id={req.msg.id}")
    text = format_label(req.t_(f"解析过于频繁, 请在 {exc.retry_after:.1f}s 后重试"))
    if bs.demo_mode:
        text += req.t_(
            "\n\n>**为保障所有用户的使用体验, 当前已启用速率限制**\n\n"
            ">本项目为开源项目, 如有高频或批量解析需求, 建议自行部署实例, "
            "以免触发 Telegram API 全局速率限制\n\n"
            "**开源地址: [GitHub](https://github.com/z-mio/parse_hub_bot)**"
        )
    await MessageSender(req.cli, req.msg, req.config).delete_after(exc.retry_after).text_no_preview(text)
