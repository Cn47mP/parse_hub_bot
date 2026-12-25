import os
import tempfile
from functools import partial

from easy_ai18n import PreLocaleSelector
from parsehub import AnyParseResult
from parsehub.types import (
    AniRef,
    ImageRef,
    MusicFile,
    MusicRef,
    RichTextParseResult,
    VideoRef,
)
from pyrogram import Client
from pyrogram.types import (
    ChosenInlineResult,
    InlineQuery,
    InlineQueryResult,
    InlineQueryResultAnimation,
    InlineQueryResultArticle,
    InlineQueryResultCachedAnimation,
    InlineQueryResultCachedAudio,
    InlineQueryResultCachedDocument,
    InlineQueryResultCachedPhoto,
    InlineQueryResultCachedVideo,
    InlineQueryResultPhoto,
    InlineQueryResultVideo,
    InputMediaAudio,
    InputMediaVideo,
    InputRichMessage,
    InputRichMessageContent,
    InputTextMessageContent,
    LinkPreviewOptions,
)
from pyrogram.types import (
    InlineKeyboardButton as Ikb,
)
from pyrogram.types import (
    InlineKeyboardMarkup as Ikm,
)

from core import allowed_users_filter, bs
from db import get_session
from i18n import t_
from log import logger, redact_text
from plugins.filters import platform_filter
from plugins.helpers import (
    build_caption,
    build_caption_by_str,
    build_start_text,
    create_richtext_telegraph,
)
from plugins.parse.parse_flow import cache_key_url
from plugins.parse.reporters import InlineStatusReporter
from plugins.parse.sender_core import flood_retry
from repo.settings import SettingsConfig
from services import ParseService, SettingsService, UserService
from services.cache import CacheEntry, CacheMediaType, parse_cache, persistent_cache
from services.media import ProcessedMedia, fetch_thumb, resolve_media_info_async
from services.pipeline import ParsePipeline, PipelineResult
from utils.helpers import to_list, with_request_id
from utils.rate_limit import ParseRateLimitExceeded, parse_rate_limiter

logger = logger.bind(name="InlineParse")


async def _fetch_video_thumb(media_ref: VideoRef | MusicRef | None) -> str | None:
    """下载视频封面并转成 thumb 要求的 JPEG（≤320px），失败返回 None

    内联模式用 video_cover 封面会被 TG 丢弃不展示，必须用 thumb 预览图参数。
    """
    thumb_url = getattr(media_ref, "thumb_url", None)
    if not thumb_url:
        return None
    tmp = tempfile.NamedTemporaryFile(suffix=".jpg", delete=False)
    tmp.close()
    try:
        path = await fetch_thumb(str(thumb_url), tmp.name)
        if path is None:
            os.unlink(tmp.name)
        return path
    except Exception as e:
        os.unlink(tmp.name)
        logger.warning(f"内联视频封面下载失败, 跳过: {type(e).__name__}: {redact_text(str(e))}")
        return None


SEARCH_ICON = "https://i.imgloc.com/2023/06/15/Vbfazk.png"
DEFAULT_PARSE_RESULT_THUMB_URL = "https://telegra.ph/file/cdfdb65b83a4b7b2b6078.png"
LINK_ICON_URL = "https://i.iij.li/i/20260627/6a3fb12066abb.png"
LINK_ICON_WIDTH = 72
LINK_ICON_HEIGHT = 72


@Client.on_inline_query(~platform_filter(False) & allowed_users_filter)
async def inline_parse_tip(_: Client, inline_query: InlineQuery) -> None:
  try:
      async with get_session() as session:
          lang = await UserService(session).get_lang(inline_query.from_user.id)
      _t = t_[lang]
      results: list[InlineQueryResult] = [
          InlineQueryResultArticle(
              title=_t("聚合解析"),
              description=_t("请在聊天框输入链接"),
              input_message_content=InputTextMessageContent(
                  build_start_text()[lang], link_preview_options=LinkPreviewOptions(is_disabled=True)
              ),
              thumb_url=SEARCH_ICON,
          )
      ]
      await flood_retry(lambda: inline_query.answer(results=results, cache_time=1, is_personal=True))
  except Exception as e:
    logger.warning(f"inline tip 失败: {type(e).__name__}: {redact_text(str(e))}")


@Client.on_inline_query(platform_filter(True) & allowed_users_filter)  # A10 查禁用平台
@with_request_id
async def call_inline_parse(cli: Client, inline_query: InlineQuery) -> None:
    logger.info(f"收到内联解析请求: from_user={inline_query.from_user.id}")
    lang = bs.language
    try:
        await parse_rate_limiter.check(inline_query.from_user.id)  # A10 inline 限速
        raw_url = await ParseService().get_raw_url(inline_query.query, timeout=30)
        async with get_session() as session:
            lang = await UserService(session).get_lang(inline_query.from_user.id)
            config = await SettingsService(session).get_config_by_user(inline_query.from_user.id)
        # 与主流程同一形态缓存键（批次 B #4）：裸 raw_url 查不到带
        # slideshow/article/twitter/rich 后缀的条目，还会串形态。
        if cached := await persistent_cache.get(cache_key_url(raw_url, config)):
            results = build_cached_inline_results(cached, raw_url, lang, config)
            if results:
                logger.debug("inline: 缓存命中, 构建 cached 结果")
                await flood_retry(
                    lambda: inline_query.answer(results[:50], cache_time=60, is_personal=True)
                )
                return
            # 形态不合（article_plain / rich 与开关不符）：按未命中走解析
            logger.debug("inline: 缓存形态不合, 走解析")

        parse_result = await parse_cache.get(raw_url)
        if parse_result is None:
            parse_result = await ParseService().parse(
                inline_query.query,
                timeout=60,
                hdr_passthrough=config.hdr_passthrough,
                video_quality=str(config.video_quality),
            )
            await parse_cache.set(raw_url, parse_result)

        results = await build_inline_results(parse_result, cli, lang, config)
        logger.debug(f"inline 查询完成, 返回 {len(results)} 个结果")
        await flood_retry(lambda: inline_query.answer(results[:50], cache_time=0, is_personal=True))
    except Exception as e:
        # 失败也要回包，否则客户端一直转圈到超时。
        logger.warning(f"inline 解析失败: {type(e).__name__}: {redact_text(str(e))}")
        _t = t_[lang]
        error_text = redact_text(str(e))[:200] or type(e).__name__
        results = [
            InlineQueryResultArticle(
                title=_t("聚合解析"),
                description=error_text,
                input_message_content=InputTextMessageContent(
                    error_text, link_preview_options=LinkPreviewOptions(is_disabled=True)
                ),
                thumb_url=SEARCH_ICON,
            )
        ]
        try:
            await flood_retry(lambda: inline_query.answer(results=results, cache_time=0, is_personal=True))
        except Exception:
            logger.warning("inline 错误结果回包失败")


def _pick_chosen_media(
    result: PipelineResult, media_index: int
) -> tuple[ProcessedMedia, VideoRef | MusicRef, str] | None:
    """按 media_ref 映射 chosen 的下载目标，形态错位时返回 None 不发错媒体。

    media_index 是 build_inline_results 里原始 media 列表的下标。
    轮播拆图（1 视频 -> N 图）/实况配对等转换后 processed 数量或
    形态与原始 refs 对不上时，旧代码 processed_list[media_index]
    直接 IndexError 或发错媒体（批次 B #8）。推特实况转换数量不变，
    发送视频段（video_path）而非静态图。
    """
    from parsehub.types import LivePhotoFile

    source_result = result.source_parse_result or result.parse_result
    refs = to_list(source_result.media)
    if media_index < 0 or media_index >= len(refs):
        return None
    media_ref = refs[media_index]
    if not isinstance(media_ref, VideoRef | MusicRef):
        return None
    if len(result.processed_list) != len(refs):
        return None
    processed = result.processed_list[media_index]
    if processed.as_photos:
        return None
    if isinstance(processed.source, LivePhotoFile):
        if not processed.source.video_path:
            return None
        return processed, media_ref, str(processed.source.video_path)
    file_paths = processed.output_paths or [processed.source.path]
    if not file_paths:
        return None
    return processed, media_ref, str(file_paths[0])


@Client.on_chosen_inline_result(allowed_users_filter)
@with_request_id
async def inline_result_download(cli: Client, chosen_result: ChosenInlineResult) -> None:
    if not chosen_result.result_id.startswith("download_"):
        return
    try:
        media_index = int(chosen_result.result_id.split("_")[1])
    except (IndexError, ValueError):
        return
    if media_index < 0:
        return
    inline_message_id = chosen_result.inline_message_id
    if inline_message_id is None:
        return

    async with get_session() as session:
        lang = await UserService(session).get_lang(chosen_result.from_user.id)
        config = await SettingsService(session).get_config_by_user(chosen_result.from_user.id)
        _t = t_[lang]
    query = chosen_result.query
    logger.debug(f"inline 下载触发: media_index={media_index}")

    cached_result = None
    caption = ""
    reporter = InlineStatusReporter(cli, inline_message_id, caption, t=_t, user_config=config)
    # 与主流程一致的限速（批次 B #8：此前 chosen 无限速可刷下载）
    try:
        await parse_rate_limiter.check(chosen_result.from_user.id)
    except ParseRateLimitExceeded as e:
        logger.warning(f"inline chosen 限速: retry_after={e.retry_after:.1f}s")
        if e.should_notify:
            await reporter.report(_t(f"解析过于频繁, 请在 {e.retry_after:.1f}s 后重试"))
        return

    try:
        raw_url = await ParseService().get_raw_url(query, timeout=30)
    except Exception as e:
        await reporter.report_error(_t("获取原始链接"), e)
        return
    cached_result = await parse_cache.get(raw_url)
    logger.debug(f"缓存命中: {cached_result is not None}")
    if cached_result:
        reporter = InlineStatusReporter(
            cli,
            inline_message_id,
            build_caption(cached_result, config=config),
            t=_t,
            user_config=config,
        )

    # singleflight 与主流程一致；等到别人结果时先查持久缓存，
    # 没有可用缓存（owner 是 inline/guest 不写缓存）再自己跑一遍，
    # 不把占位消息晾着。
    result: PipelineResult | None = None
    for singleflight in (True, False):
        with ParsePipeline(
            query,
            raw_url,
            reporter,
            parse_result=cached_result,
            singleflight=singleflight,
            slideshow_keep_music=config.slideshow_keep_music,
            hdr_passthrough=config.hdr_passthrough,
            video_quality=str(config.video_quality),
            twitter_live_photo=config.twitter_live_photo,
            richtext_skip_download=config.article_rich_text,
            t=_t,
        ) as pipeline:
            result = await pipeline.run()
            if result is not None:
                await _send_chosen_media(cli, reporter, result, media_index, config, _t)
                return
            waited = pipeline.waited
        if not waited:
            return
        if await _send_chosen_from_cache(cli, reporter, raw_url, media_index, config):
            return
        cached_result = await parse_cache.get(raw_url)


async def _send_chosen_from_cache(
    cli: Client,
    reporter: InlineStatusReporter,
    raw_url: str,
    media_index: int,
    config: SettingsConfig,
) -> bool:
    """singleflight 等待后 owner 已写持久缓存：直接用 file_id 编辑。"""
    entry = await persistent_cache.get(cache_key_url(raw_url, config))
    if entry is None or not entry.media or entry.article_plain or entry.rich:
        return False
    if media_index < 0 or media_index >= len(entry.media):
        return False
    media = entry.media[media_index]
    if media.type not in (CacheMediaType.VIDEO, CacheMediaType.AUDIO):
        return False
    caption = build_caption_by_str(
        entry.parse_result.title,
        entry.parse_result.content,
        raw_url,
        entry.telegraph_url,
        hide_source=config.hide_source,
        hide_title=config.hide_title,
        hide_desc=config.hide_desc,
    )
    try:
        if media.type == CacheMediaType.AUDIO:
            await flood_retry(
                partial(
                    cli.edit_inline_media,
                    reporter.inline_message_id,
                    media=InputMediaAudio(media.file_id, caption=caption),
                )
            )
        else:
            await flood_retry(
                partial(
                    cli.edit_inline_media,
                    reporter.inline_message_id,
                    media=InputMediaVideo(
                        media.file_id,
                        caption=caption,
                        duration=int(media.duration or 0),
                        width=media.width or 0,
                        height=media.height or 0,
                        supports_streaming=True,
                    ),
                )
            )
    except Exception as e:
        logger.warning(f"inline 缓存编辑失败, 改走下载: {type(e).__name__}: {redact_text(str(e))}")
        return False
    return True


async def _send_chosen_media(
    cli: Client,
    reporter: InlineStatusReporter,
    result: PipelineResult,
    media_index: int,
    config: SettingsConfig,
    _t: PreLocaleSelector,
) -> None:
    parse_result = result.parse_result
    caption = build_caption(parse_result, config=config)
    await reporter.report(_t("上 传 中..."))

    picked = _pick_chosen_media(result, media_index)
    if picked is None:
        logger.warning(f"inline chosen 媒体映射失败, 不发送: media_index={media_index}")
        await reporter.report_error(
            _t("上传"),
            ValueError("媒体形态已转换, 无法定位所选媒体"),
        )
        return
    processed, media_ref, file_path_str = picked
    if len(processed.output_paths or []) > 1:
        caption = caption + "\n\n⚠️ 视频已分割，inline 仅发送第一段，完整版请在聊天里解析。"

    try:
        logger.debug(f"inline 上传文件: {file_path_str}")
        width, height, duration = await resolve_media_info_async(processed, file_path_str)

        thumb_path = await _fetch_video_thumb(media_ref)
        try:
            media: InputMediaAudio | InputMediaVideo
            if isinstance(processed.source, MusicFile):
                media = InputMediaAudio(
                    file_path_str,
                    thumb=thumb_path,
                    caption=caption,
                    duration=processed.source.duration,
                    title=parse_result.title or "",
                )
            else:
                media = InputMediaVideo(
                    file_path_str,
                    caption=caption,
                    thumb=thumb_path,
                    duration=duration or 0,
                    width=width or 0,
                    height=height or 0,
                    supports_streaming=True,
                )
            await flood_retry(partial(cli.edit_inline_media, reporter.inline_message_id, media=media))
        finally:
            if thumb_path:
                os.unlink(thumb_path)
    except Exception as e:
        logger.opt(exception=e).debug("详细堆栈")
        logger.error(f"inline 上传失败: {type(e).__name__}: {redact_text(str(e))}")
        await reporter.report_error(_t("上传"), e)
    finally:
        logger.debug("inline 下载任务完成")


def build_cached_inline_results(
    entry: CacheEntry, raw_url: str, lang: str, config: SettingsConfig
) -> list[InlineQueryResult]:
    """有 file_id 缓存时，构建 cached 类型的 inline 结果（Telegram 服务端直发）。

    返回空列表 = 形态不合、按未命中处理：article_plain 是配图+多条
    文本块，inline 单条结果装不下；rich 条目在 rich_mode 关时不能
    把 markdown 原文当普通文本发给用户（批次 B #4）。
    """
    _t = t_[lang]
    if entry.article_plain:
        return []
    if entry.rich and not config.rich_mode:
        return []

    content = entry.parse_result.content
    caption = build_caption_by_str(
        entry.parse_result.title,
        content,
        raw_url,
        entry.telegraph_url,
        hide_source=config.hide_source,
        hide_title=config.hide_title,
        hide_desc=config.hide_desc,
        rich=entry.rich,
    )
    title = entry.parse_result.title or "-"

    if entry.rich:
        return [
            InlineQueryResultArticle(
                title=title,
                description=content,
                input_message_content=InputRichMessageContent(
                    InputRichMessage(markdown=caption),
                ),
            )
        ]

    results: list[InlineQueryResult] = []

    if config.enable_inline_raw_url:
        results.append(
            InlineQueryResultArticle(
                title=_t("原始链接"),
                description=raw_url,
                input_message_content=InputTextMessageContent(
                    raw_url, link_preview_options=LinkPreviewOptions(is_disabled=True)
                ),
                thumb_url=LINK_ICON_URL,
                thumb_width=LINK_ICON_WIDTH,
                thumb_height=LINK_ICON_HEIGHT,
            )
        )

    # 富文本
    if entry.telegraph_url:
        results.append(
            InlineQueryResultArticle(
                title=title,
                input_message_content=InputTextMessageContent(
                    caption,
                    link_preview_options=LinkPreviewOptions(url=entry.telegraph_url, show_above_text=True),
                ),
            )
        )
        return results

    if not entry.media:
        results.append(
            InlineQueryResultArticle(
                title=title,
                description=content,
                input_message_content=InputTextMessageContent(
                    caption,
                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                ),
            )
        )
        return results

    for m in entry.media:
        match m.type:
            case CacheMediaType.PHOTO:
                results.append(
                    InlineQueryResultCachedPhoto(
                        photo_file_id=m.file_id,
                        title=title,
                        caption=caption,
                        description=content,
                    )
                )
            case CacheMediaType.VIDEO:
                results.append(
                    InlineQueryResultCachedVideo(
                        video_file_id=m.file_id,
                        title=title,
                        caption=caption,
                        description=content,
                    )
                )
            case CacheMediaType.ANIMATION:
                results.append(
                    InlineQueryResultCachedAnimation(
                        animation_file_id=m.file_id,
                        title=title,
                        caption=caption,
                    )
                )
            case CacheMediaType.AUDIO:
                results.append(
                    InlineQueryResultCachedAudio(
                        audio_file_id=m.file_id,
                        caption=caption,
                    )
                )
            case CacheMediaType.DOCUMENT:
                results.append(
                    InlineQueryResultCachedDocument(
                        document_file_id=m.file_id,
                        title=title,
                        caption=caption,
                        description=content,
                    )
                )

    return results


async def build_inline_results(
    parse_result: AnyParseResult, cli: Client, lang: str, config: SettingsConfig
) -> list[InlineQueryResult]:
    """根据解析结果构建内联查询结果列表"""
    logger.debug(f"构建 inline 结果: type={parse_result.type}, title={parse_result.title}")
    _t = t_[lang]

    title = parse_result.title or "-"
    media_list = to_list(parse_result.media)
    reply_markup = Ikm([[Ikb(_t("原链接"), url=parse_result.raw_url)]])

    results: list[InlineQueryResult] = []
    if config.enable_inline_raw_url:
        results.append(
            InlineQueryResultArticle(
                title=_t("原始链接"),
                description=parse_result.raw_url,
                input_message_content=InputTextMessageContent(
                    parse_result.raw_url, link_preview_options=LinkPreviewOptions(is_disabled=True)
                ),
                thumb_url=LINK_ICON_URL,
                thumb_width=LINK_ICON_WIDTH,
                thumb_height=LINK_ICON_HEIGHT,
            )
        )

    # ── 富文本直接 telegraph 发送 ──
    if isinstance(parse_result, RichTextParseResult):
        if config.rich_mode:
            caption = build_caption(parse_result, config=config, rich=True)
            results.append(
                InlineQueryResultArticle(
                    title=title,
                    description=parse_result.content,
                    input_message_content=InputRichMessageContent(
                        InputRichMessage(markdown=caption),
                    ),
                )
            )
            return results

        url = await create_richtext_telegraph(cli, parse_result)
        caption = build_caption(parse_result, url, config=config)
        results.append(
            InlineQueryResultArticle(
                title=title,
                description=parse_result.content,
                input_message_content=InputTextMessageContent(
                    caption,
                    link_preview_options=LinkPreviewOptions(url=url, show_above_text=True),
                ),
            )
        )
        return results

    caption = build_caption(parse_result, config=config)

    if not media_list:
        results.append(
            InlineQueryResultArticle(
                title=title,
                description=parse_result.content,
                input_message_content=InputTextMessageContent(
                    caption,
                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                ),
            )
        )
        return results

    for index, media_ref in enumerate(media_list):
        if isinstance(media_ref, ImageRef):
            results.append(
                InlineQueryResultPhoto(
                    media_ref.url,
                    thumb_url=media_ref.thumb_url,
                    photo_width=media_ref.width,
                    photo_height=media_ref.height,
                    caption=caption,
                    title=title,
                    description=parse_result.content,
                )
            )
        elif isinstance(media_ref, VideoRef | MusicRef):
            results.append(
                InlineQueryResultPhoto(
                    media_ref.thumb_url or DEFAULT_PARSE_RESULT_THUMB_URL,
                    photo_width=media_ref.width,
                    photo_height=media_ref.height,
                    id=f"download_{index}",
                    title=title,
                    caption=caption,
                    reply_markup=reply_markup,
                )
            )
        elif isinstance(media_ref, AniRef):
            if media_ref.ext != "gif":
                results.append(
                    InlineQueryResultVideo(
                        media_ref.url,
                        media_ref.thumb_url or DEFAULT_PARSE_RESULT_THUMB_URL,
                        caption=caption,
                        title=title,
                        description=parse_result.content,
                    )
                )
            else:
                results.append(
                    InlineQueryResultAnimation(
                        media_ref.url,
                        thumb_url=media_ref.thumb_url,
                        caption=caption,
                        title=title,
                        description=parse_result.content,
                    )
                )

    logger.debug(f"inline 结果构建完成: count={len(results)}")
    return results
