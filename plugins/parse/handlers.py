import asyncio
import re
from dataclasses import replace

from parsehub.types import AniRef, RichTextParseResult
from pyrogram import Client, filters
from pyrogram.types import InputRichMessage, Message

from core import ALLOWED_PARSE_USERS, bs
from db import get_session
from i18n import t_
from log import logger
from plugins.context import get_config_target
from plugins.filters import (
    allow_channel_auto_forward_parse_filter,
    forwarded_from_bot_filter,
    platform_filter,
    via_me_filter,
)
from plugins.helpers import build_caption, create_richtext_telegraph, format_label
from plugins.parse.context import GIF_ONLY_SKIP_DOWNLOAD_COUNT_THRESHOLD, ParseOptions, ParseRequest
from plugins.parse.queue import parse_queue
from plugins.parse.reporters import MessageStatusReporter, disable_progress_on_report_forbidden
from plugins.parse.rich import build_rich_media_blocks, is_rich_media_result, rich_caption_blocks
from plugins.parse.sender import (
    MessageSender,
    build_gif_button,
    send_cached,
    send_media,
    send_raw,
    send_rich_media,
    send_zip,
)
from repo.settings import ParseMode
from services import CacheEntry, CacheParseResult, ParsePipeline, ParseService, SettingsService, UserService
from services.cache import parse_cache, persistent_cache
from utils.helpers import to_list, with_request_id
from utils.rate_limit import ParseRateLimitExceeded, parse_rate_limit

logger = logger.bind(name="Parse")

_SHORT_LINK_RE = re.compile(r"^https?://(?P<host>v\.douyin\.com|b23\.tv)/(?P<code>[A-Za-z0-9_-]+)", re.I)


def _canonicalize_short_link(url: str) -> str:
    """只保留短链首段 code, 裁掉后面粘连的 ASCII 数字等噪声。

    分享文案常形如 https://v.douyin.com/AbCdEf/2.87万次播放, 剥离非 ASCII 后
    会残留 /2.87; 抖音把该路径视为无效短链并 302 到首页, 解析层随即报
    未在响应的地址中找到 aweme_id。
    """
    m = _SHORT_LINK_RE.match(url)
    if not m:
        return url
    host = m.group("host").lower()
    base = f"https://{host}/{m.group('code')}"
    return f"{base}/" if host == "v.douyin.com" else base



@Client.on_message(
    filters.command(["pause", "resume", "stopqueue", "queuestatus"])
    & filters.user(ALLOWED_PARSE_USERS)
)
async def queue_control(cli: Client, msg: Message) -> None:
    """解析队列控制: /pause /resume /stopqueue /queuestatus"""
    lang = None
    if msg.from_user:
        async with get_session() as session:
            lang = await UserService(session).get_lang(msg.from_user.id)
    _t = t_[lang]

    cmd = msg.command[0]
    if cmd == "pause":
        parse_queue.pause()
        text = _t("解析队列已暂停, 进行中的任务不受影响")
    elif cmd == "resume":
        parse_queue.resume()
        text = _t("解析队列已恢复")
    elif cmd == "stopqueue":
        cleared = parse_queue.clear_pending()
        text = f"{_t('已清空待处理队列')}: {cleared} {_t('条')}; {_t('进行中的任务不受影响')}"
    else:  # queuestatus
        s = parse_queue.status()
        state = _t("运行中") if s["running"] else _t("未启动")
        if s["paused"]:
            state = _t("已暂停")
        text = (
            f"{_t('队列状态')}: {state}\n"
            f"{_t('已完成')}: {s['done']} / {_t('总数')}: {s['total']}\n"
            f"{_t('剩余')}: {s['pending']}\n"
            f"{_t('当前并发')}: {s['concurrency']}"
        )
    await msg.reply(format_label(text))


@Client.on_message(
    (
        filters.command(["jx", "jxjx", "raw", "zip"])
        | (
            (filters.text | filters.caption)
            & ~via_me_filter
            & platform_filter(True)
            & ~forwarded_from_bot_filter
            & allow_channel_auto_forward_parse_filter
        )
    )
    & filters.user(ALLOWED_PARSE_USERS)
)
async def parse(cli: Client, msg: Message) -> None:
    bypass_cache = False
    lang = None
    mode = ParseMode.PREVIEW

    async with get_session() as session:
        if msg.from_user:
            lang = await UserService(session).get_lang(msg.from_user.id)
        config = await SettingsService(session).get_config(get_config_target(msg))
        mode = config.default_mode

    _t = t_[lang]

    if msg.command:
        match msg.command[0]:
            case "raw":
                mode = ParseMode.RAW
            case "jx":
                mode = ParseMode.PREVIEW
            case "jxjx":
                mode = ParseMode.PREVIEW
                bypass_cache = True
            case "zip":
                mode = ParseMode.ZIP

        text = " ".join(msg.command[1:]) if msg.command[1:] else ""
        if not text and msg.reply_to_message:
            text = msg.reply_to_message.text or msg.reply_to_message.caption or ""
        if not text:
            await MessageSender(cli, msg, config).text(format_label(_t("请加上链接或回复一条消息")))
            return
    else:
        text = msg.text or msg.caption or ""

    lines = re.sub(r"[^!-~]+|(https?://)", lambda m: f" {m.group(1)}" if m.group(1) else " ", text).split()
    lines = [_canonicalize_short_link(i) for i in lines]
    urls = list({i for i in lines if ParseService().parser.get_platform(i)})

    if not urls:
        await MessageSender(cli, msg, config).text(format_label(_t("不支持的平台")))
        return

    custom_content = ""
    if len(urls) == 1 and config.custom_content and msg.text:
        raw_text = msg.text
        if msg.entities:
            raw_text = cli.parser.unparse(msg.text, msg.entities, is_html=True)  # type: ignore[assignment]
        items: list[str] = [m.group(2) for m in re.finditer(r"^(={2})(.*?)\1", raw_text, flags=re.S | re.M)]
        custom_content = items[0].strip() if items else ""

    requests = [
        ParseRequest(
            cli=cli,
            msg=msg,
            url=url,
            mode=mode,
            config=config,
            t_=_t,
            bypass_cache=bypass_cache,
            delete_share_url_msg=config.auto_delete_url,
            custom_content=custom_content,
        )
        for url in urls
    ]
    try:
        enqueued = await parse_queue.submit(requests)
    except RuntimeError:
        logger.exception("解析队列未启动，无法提交解析请求")
        await msg.reply(format_label(_t("解析队列暂不可用，请稍后重试")))
        return
    if len(requests) > 1 or enqueued == 0:
        skipped = len(requests) - enqueued
        text = f"{_t('已加入解析队列')}: {enqueued} {_t('条')}"
        if skipped:
            text += f", {_t('跳过已完成')}: {skipped} {_t('条')}; {_t('如需重解析请使用 /jxjx')}"
        await msg.reply(format_label(text))


@with_request_id
async def _handle_parse_request(req: ParseRequest) -> bool:
    try:
        r = await handle_parse(req)
    except ParseRateLimitExceeded as e:
        if e.should_notify:
            logger.warning(f"速率限制 {e.retry_after:.1f}s, chat_id={req.chat_id}, msg_id={req.msg.id}")
            text = format_label(req.t_(f"解析过于频繁, 请在 {e.retry_after:.1f}s 后重试"))
            if bs.demo_mode:
                text += req.t_(
                    "\n\n>**为保障所有用户的使用体验, 当前已启用速率限制**\n\n"
                    ">本项目为开源项目, 如有高频或批量解析需求, 建议自行部署实例, "
                    "以免触发 Telegram API 全局速率限制\n\n"
                    "**开源地址: [GitHub](https://github.com/z-mio/parse_hub_bot)**"
                )
            await MessageSender(req.cli, req.msg, req.config).delete_after(e.retry_after).text_no_preview(text)
        return False
    else:
        if not r:
            return False
        # 自动删除原消息统一由 ParseQueue 按「消息级批次」处理：
        # 多链接消息要等全部链接都结束后只删一次，有失败则保留；单链接消息行为不变。
        return True


def _get_parse_user_id(req: ParseRequest) -> int | None:
    return req.chat_id


@parse_rate_limit(_get_parse_user_id)
async def handle_parse(req: ParseRequest) -> bool:
    options = ParseOptions.from_mode(req.mode, bypass_cache=req.bypass_cache)
    logger.info(f"收到解析请求: url={req.url}, chat_id={req.chat_id}, msg_id={req.msg.id}, mode={req.mode}")
    if req.bypass_cache:
        logger.debug("bypass_cache=True 绕过缓存")

    reporter = MessageStatusReporter(
        req.cli, req.msg, t=req.t_, config=req.config, on_forbidden=disable_progress_on_report_forbidden
    )
    sender = MessageSender(req.cli, req.msg, req.config)
    try:
        # get_raw_url 在 pipeline 之外，无 _step 的超时保护；加 60s 兜底防止抖音 API 挂死
        raw_url = await asyncio.wait_for(ParseService().get_raw_url(req.url), timeout=60)
    except Exception as e:
        await reporter.report_error(req.t_("获取原始链接"), e)
        return False

    if options.use_caching and not req.bypass_cache and (cached := await persistent_cache.get(raw_url)):
        logger.debug("file_id 缓存命中, 直接发送")
        try:
            await send_cached(sender, cached, raw_url, custom_content=req.custom_content)
        except Exception as e:
            logger.exception(e)
            logger.error("从缓存发送失败, 以上为错误信息")
            return False
        else:
            return True

    cached_parse_result = None if req.bypass_cache else await parse_cache.get(raw_url)
    with ParsePipeline(
        req.url,
        raw_url,
        reporter,
        parse_result=cached_parse_result,
        singleflight=options.singleflight,
        skip_media_processing=options.skip_media_processing,
        gif_only_skip_download_count_threshold=options.gif_only_skip_download_count_threshold,
        save_metadata=options.save_metadata,
        t=req.t_,
    ) as pipeline:
        if (result := await pipeline.run()) is None:
            if pipeline.waited:
                logger.debug("Singleflight 等待完成, 重新检查缓存")
                if not req.bypass_cache and (cached := await persistent_cache.get(raw_url)):
                    try:
                        await send_cached(sender, cached, raw_url, custom_content=req.custom_content)
                    except Exception as e:
                        logger.exception(e)
                        logger.error("从缓存发送失败, 以上为错误信息")
                        return False
                    else:
                        return True
                else:
                    return await handle_parse(replace(req, delete_share_url_msg=False))

            else:
                logger.debug("Pipeline 返回 None, 跳过后续处理")
            return False

        parse_result = result.parse_result
        await parse_cache.set(raw_url, parse_result)

        if isinstance(parse_result, RichTextParseResult):
            # 富文本发送
            if req.config.rich_mode:
                await sender.typing()
                caption = build_caption(parse_result, config=req.config, custom_content=req.custom_content, rich=True)
                if req.chat_id:
                    await sender.rich_message(
                        rich_message=InputRichMessage(markdown=caption),
                    )
                    await persistent_cache.set(
                        raw_url,
                        CacheEntry(
                            parse_result=CacheParseResult(
                                title=parse_result.title, content=parse_result.markdown_content
                            ),
                            rich=True,
                        ),
                    )
                    await reporter.dismiss()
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
            await persistent_cache.set(
                raw_url,
                CacheEntry(
                    parse_result=CacheParseResult(title=parse_result.title, content=parse_result.content),
                    telegraph_url=ph_url,
                ),
            )
            await reporter.dismiss()
            return True

        caption = build_caption(
            parse_result,
            config=req.config,
            custom_content=req.custom_content,
        )
        gif_only = all(isinstance(i, AniRef) for i in to_list(parse_result.media))
        if (
            req.mode == ParseMode.PREVIEW
            and gif_only
            and len(to_list(parse_result.media)) > GIF_ONLY_SKIP_DOWNLOAD_COUNT_THRESHOLD
        ):
            await sender.typing()
            await sender.text_no_preview(caption, reply_markup=build_gif_button(to_list(parse_result.media)))
            await reporter.dismiss()
            return True

        if not result.processed_list:
            logger.debug("无媒体文件, 仅发送文本")
            await sender.typing()
            await sender.text_no_preview(caption)
            cache_entry = CacheEntry(
                parse_result=CacheParseResult(title=parse_result.title, content=parse_result.content)
            )
            await persistent_cache.set(raw_url, cache_entry)
            await reporter.dismiss()
            return True

        if req.mode == ParseMode.RAW:
            await send_raw(sender, result, reporter, _t=req.t_, custom_content=req.custom_content)
            return True
        if req.mode == ParseMode.ZIP:
            await send_zip(sender, result, reporter, _t=req.t_, custom_content=req.custom_content)
            return True

        if req.config.rich_media_mode and is_rich_media_result(parse_result):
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
            except Exception as e:
                logger.warning(f"富文本媒体发送失败, 退回常规媒体发送: {e}")
            else:
                if skip_gifs:
                    await sender.text(
                        format_label(req.t_("GIF 过多跳过上传, 请自行下载")),
                        reply_markup=build_gif_button(to_list(parse_result.media)),
                    )
                elif media_list is not None:
                    await persistent_cache.set(
                        raw_url,
                        CacheEntry(
                            parse_result=CacheParseResult(title=parse_result.title, content=parse_result.content),
                            media=media_list,
                            rich_media=True,
                        ),
                    )
                await reporter.dismiss()
                return True

        logger.debug(f"开始上传媒体: media_count={len(result.processed_list)}")
        await reporter.report(req.t_("上 传 中..."))
        try:
            media_cache_entry = await send_media(sender, parse_result, result.processed_list, caption, _t=req.t_)
            if media_cache_entry:
                await persistent_cache.set(raw_url, media_cache_entry)
            await reporter.dismiss()
            return True
        except Exception as e:
            logger.exception(e)
            logger.error("上传失败, 以上为错误信息")
            await reporter.report_error(req.t_("上传"), e)
            return False
