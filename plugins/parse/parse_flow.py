"""解析流程步骤（步骤 2 从 handle_parse 拆出）。

handle_parse 本身只剩 thin orchestrator（见 plugins/parse/handlers.py）；
解析、缓存、结果分发各归以下小函数。只搬移不改行为。
"""

from __future__ import annotations

import asyncio
import time
from typing import TYPE_CHECKING
from urllib.parse import urlparse

from parsehub.types import AniRef, RichTextParseResult
from pyrogram.types import InputRichMessage

from core import bs
from log import logger
from plugins.helpers import (
    build_caption,
    create_richtext_telegraph,
    filter_rich_markdown_images,
    format_label,
)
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


async def _best_effort_cache_set(key: str, entry: CacheEntry) -> None:
    await _best_effort(persistent_cache.set(key, entry), "persistent_cache.set")


def cache_key_url(raw_url: str, req: ParseRequest) -> str:
    """持久缓存键：轮播保留音乐与否产物形态不同（视频 vs 原图集），
    必须分开缓存，否则切换 /cfg 开关后重发同一链接拿到旧形态。
    文章富文本/配图+文本同理。"""
    config = getattr(req, "config", None)
    suffix = ""
    if getattr(config, "slideshow_keep_music", False):
        suffix += "#slideshow_keep_music=1"
    if not getattr(config, "article_rich_text", True):
        suffix += "#article_plain=1"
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
    sender: MessageSender, raw_url: str, req: ParseRequest
) -> bool | None:
    """命中 file_id 缓存则直接发送。

    返回 True=已发送（终结）、None=未命中或缓存失效（继续走解析）。
    缓存发送失败（file_id 失效等）删条目并回退解析，不让同一链接永远失败；
    缓存读取异常（DB locked 等）降级为未命中。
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
    try:
        await send_cached(sender, cached, raw_url, custom_content=req.custom_content)
    except Exception as e:
        logger.exception(e)
        logger.error("从缓存发送失败, 删除缓存条目并回退解析")
        try:
            await persistent_cache.remove(key)
        except Exception as remove_error:
            logger.warning(f"删除失效缓存条目失败: {remove_error}")
        return None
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
        twitter_live_photo=getattr(getattr(req, "config", None), "twitter_live_photo", True),
        # 文章富文本模式跳过下载；关则下载配图走配图+文本发送
        richtext_skip_download=getattr(getattr(req, "config", None), "article_rich_text", True),
        # 封面与下载并行预下载（仅预览模式且开封面开关；raw/zip 不需要）
        prefetch_covers_enabled=(
            getattr(req, "mode", None) == ParseMode.PREVIEW
            and bool(getattr(getattr(req, "config", None), "video_cover", False))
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
    # 小红书 Source 链接保留用户原链接（含 xsec_token/短链）：上游会把
    # token 从 raw_url 清掉，点开就是风控页（2026-12-17 用户反馈）。
    if getattr(parse_result.platform, "id", None) == "xhs":
        parse_result.raw_url = req.url
    await _best_effort(parse_cache.set(raw_url, result.source_parse_result or parse_result), "parse_cache.set")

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
    await sender.text_with_preview_above(caption)
    await _best_effort_cache_set(
        cache_key_url(raw_url, req),
        CacheEntry(
            parse_result=CacheParseResult(title=parse_result.title, content=parse_result.content),
            telegraph_url=ph_url,
        ),
    )
    await _best_effort_dismiss(reporter)
    return True


def _split_article_text(text: str, limit: int = 3500) -> list[str]:
    """文章全文按段落切成 TG 单条消息能装下的块。"""
    chunks: list[str] = []
    current = ""
    for para in text.split("\n\n"):
        para = para.strip()
        if not para:
            continue
        while len(para) > limit:
            if current:
                chunks.append(current)
                current = ""
            chunks.append(para[:limit])
            para = para[limit:]
        if len(current) + len(para) + 2 > limit:
            chunks.append(current)
            current = para
        else:
            current = f"{current}\n\n{para}" if current else para
    if current:
        chunks.append(current)
    return chunks


async def handle_article_plain(
    req: ParseRequest,
    sender: MessageSender,
    reporter: MessageStatusReporter,
    result: PipelineResult,
    parse_result: RichTextParseResult,
    raw_url: str,
) -> bool:
    """文章非富文本模式（/cfg 关「文章富文本模式」）：配图相册 + 全文文本。"""
    title = (parse_result.title or "").strip()
    caption = f"**{title}**" if title and not req.config.hide_title else ""
    if result.processed_list:
        await reporter.report(req.t_("上 传 中..."))
        try:
            media_cache_entry = await send_media(
                sender, parse_result, result.processed_list, caption, _t=req.t_
            )
        except Exception as e:
            logger.exception(e)
            await reporter.report_error(req.t_("上传"), e)
            return False
        if media_cache_entry:
            await _best_effort_cache_set(cache_key_url(raw_url, req), media_cache_entry)
    text = (parse_result.content or "").strip()
    if title and text.startswith(title):
        text = text[len(title) :].strip()
    for chunk in _split_article_text(text):
        await sender.text_no_preview(chunk)
    if not result.processed_list and not text:
        await sender.text_no_preview(caption or raw_url)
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
    prepared_covers: dict[str, str] | None = None,
) -> bool:
    """普通（非富文本）结果：GIF 提示 / 纯文本 / RAW / ZIP / 富媒体 / 常规媒体发送。"""
    gif_only = all(isinstance(i, AniRef) for i in to_list(parse_result.media))
    if (
        getattr(req, "mode", None) == ParseMode.PREVIEW
        and gif_only
        and len(to_list(parse_result.media)) > GIF_ONLY_SKIP_DOWNLOAD_COUNT_THRESHOLD
    ):
        await sender.typing()
        await sender.text_no_preview(caption, reply_markup=build_gif_button(to_list(parse_result.media)))
        await _best_effort_dismiss(reporter)
        return True

    if not result.processed_list:
        logger.debug("无媒体文件, 仅发送文本")
        await sender.typing()
        await sender.text_no_preview(caption)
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

    if req.config.rich_media_mode and is_rich_media_result(parse_result):
        if await try_rich_media(req, sender, reporter, result, parse_result, raw_url):
            return True

    logger.debug(f"开始上传媒体: media_count={len(result.processed_list)}")
    await reporter.report(req.t_("上 传 中..."))
    try:
        media_cache_entry = await send_media(
            sender, parse_result, result.processed_list, caption, _t=req.t_, prepared_covers=prepared_covers
        )
        if media_cache_entry:
            await _best_effort_cache_set(cache_key_url(raw_url, req), media_cache_entry)
        await _best_effort_dismiss(reporter)
        return True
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
) -> bool:
    """富媒体模式发送。返回 True=已处理（终结），False=构建/发送失败，退回常规媒体发送。"""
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
        logger.warning(f"富媒体部分发送后失败（已发 {e.sent_count} 条）, 不退回重发: {e}")
        await _best_effort_dismiss(reporter)
        return True
    except Exception as e:
        logger.warning(f"富文本媒体发送失败, 退回常规媒体发送: {e}")
        return False
    if skip_gifs:
        await sender.text(
            format_label(req.t_("GIF 过多跳过上传, 请自行下载")),
            reply_markup=build_gif_button(to_list(parse_result.media)),
        )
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
