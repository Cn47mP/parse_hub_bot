import re
from dataclasses import replace

from pyrogram import Client, filters
from pyrogram.types import Message

from core import admin_filter, allowed_users_filter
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
from plugins.helpers import format_label
from plugins.parse.context import ParseOptions, ParseRequest
from plugins.parse.parse_flow import (
    dispatch_result,
    report_rate_limit,
    resolve_raw_url,
    run_pipeline,
    try_cached_send,
)
from plugins.parse.queue import parse_queue
from plugins.parse.reporters import MessageStatusReporter, disable_progress_on_report_forbidden
from plugins.parse.sender import MessageSender
from repo.settings import ParseMode
from services import ParseService, SettingsService, UserService
from services.cache import parse_cache
from services.lanes import send_lock, url_parse_priority
from services.parser import canonicalize_short_link, extract_url_candidates, is_blacklisted_url
from utils.helpers import with_request_id
from utils.rate_limit import ParseRateLimitExceeded, parse_rate_limit

logger = logger.bind(name="Parse")

# 短链规范化已下沉 services.parser（所有入口共用，批次 E #6）；
# 保留旧名供现有测试/调用方。
_canonicalize_short_link = canonicalize_short_link


def _extract_parse_urls(text: str) -> tuple[list[str], bool]:
    """从消息文本里挑出要解析的链接。返回 (urls, 仅黑名单)。

    仅黑名单为 True 表示文本里有平台链接、但全是黑名单，调用方应静默跳过，
    不回“不支持的平台”，不进队列。
    """
    candidates = extract_url_candidates(text)
    platform_urls = list(
        dict.fromkeys(i for i in candidates if ParseService().get_platform_or_none(i))
    )
    # get_platform_or_none 对黑名单返回 None，单独判仅黑名单
    blacklisted = [i for i in candidates if is_blacklisted_url(i)]
    urls = [u for u in platform_urls if not is_blacklisted_url(u)]
    return urls, bool(blacklisted) and not urls


@Client.on_message(
    filters.command(["stop", "stopqueue"]) & allowed_users_filter
)
async def queue_stop_chat(cli: Client, msg: Message) -> None:
    """会话级停止: /stop /stopqueue 只停当前会话的解析。

    各自会话各自的权限（2026-12-23 用户决定），白名单用户即可，
    不需要管理员；其他会话的任务不受影响。
    """
    lang = None
    if msg.from_user:
        async with get_session() as session:
            lang = await UserService(session).get_lang(msg.from_user.id)
    _t = t_[lang]
    chat_id = msg.chat.id if msg.chat else None
    if chat_id is None:
        return
    cleared, cancelled = await parse_queue.stop_chat(chat_id)
    text = (
        f"{_t('已停止本会话解析')}: "
        f"{_t('清待处理')} {cleared} {_t('条')}, "
        f"{_t('取消进行中')} {cancelled} {_t('条')}"
    )
    await msg.reply(format_label(text))


@Client.on_message(
    filters.command(["pause", "resume"]) & allowed_users_filter
)
async def queue_pause_chat(cli: Client, msg: Message) -> None:
    """会话级暂停/恢复: /pause /resume 只管当前会话。

    除全局状态外都是用户自己的事（2026-12-23 用户决定）；
    真要停全局直接找服务端，不在 bot 里留全局开关。
    """
    lang = None
    if msg.from_user:
        async with get_session() as session:
            lang = await UserService(session).get_lang(msg.from_user.id)
    _t = t_[lang]
    chat_id = msg.chat.id if msg.chat else None
    if chat_id is None:
        return
    if msg.command[0] == "pause":
        parse_queue.pause_chat(chat_id)
        text = _t("本会话解析已暂停, 进行中的任务不受影响")
    else:
        requeued = parse_queue.resume_chat(chat_id)
        text = f"{_t('本会话解析已恢复')}, {_t('重新入队')} {requeued} {_t('条')}"
    await msg.reply(format_label(text))


@Client.on_message(
    filters.command(["gpause", "gresume", "gstop", "gstopqueue", "queuestatus"])
    & admin_filter
)
async def queue_control(cli: Client, msg: Message) -> None:
    """管理员全局队列控制: /gpause /gresume /gstop /queuestatus。

    与会话级 /pause /resume /stop 两套并存（2026-12-23 用户决定）：
    用户管自己会话，管理员管全局。
    """
    lang = None
    if msg.from_user:
        async with get_session() as session:
            lang = await UserService(session).get_lang(msg.from_user.id)
    _t = t_[lang]

    cmd = msg.command[0]
    if cmd == "gpause":
        parse_queue.pause()
        await msg.reply(format_label(_t("全局解析队列已暂停, 进行中的任务不受影响")))
        return
    if cmd == "gresume":
        parse_queue.resume()
        await msg.reply(format_label(_t("全局解析队列已恢复")))
        return
    if cmd in ("gstop", "gstopqueue"):
        cleared, cancelled = await parse_queue.stop_all()
        text = (
            f"{_t('已全局停止解析')}: "
            f"{_t('清待处理')} {cleared} {_t('条')}, "
            f"{_t('取消进行中')} {cancelled} {_t('条')}"
        )
        await msg.reply(format_label(text))
        return

    s = parse_queue.status()
    state = _t("运行中") if s["running"] else _t("未启动")
    if s["paused"]:
        state = _t("已暂停")
    tc = s["transcode"]
    transcode_line = f"\n{_t('转码')}: {tc['active']}/{tc['max_slots']}"
    if tc["waiting"]:
        transcode_line += f" ({_t('排队')}: {tc['waiting']})"
    if tc["jobs"]:
        names = ", ".join(f"{j['name']}({j['elapsed']:.0f}s)" for j in tc["jobs"])
        transcode_line += f"\n{names}"
    ln = s["lanes"]
    text = (
        f"{_t('队列状态')}: {state}\n"
        f"{_t('已完成')}: {s['done']} / {_t('总数')}: {s['total']}\n"
        f"{_t('剩余')}: {s['pending']}\n"
        f"{_t('图片道')}: {ln['image_in_use']}/{ln['image_limit']}, "
        f"{_t('视频道')}: {ln['video_in_use']}/{ln['video_limit']}"
        f"{transcode_line}"
    )
    await msg.reply(format_label(text))


@Client.on_message(
    # 白名单放最前：platform_filter(True) 会读配置，非白名单消息
    # 不应先触发配置读取（批次 F；逻辑语义不变，只换求值顺序）
    allowed_users_filter
    & (
        filters.command(["jx", "jxjx", "raw", "zip"])
        | (
            (filters.text | filters.caption)
            & ~via_me_filter
            & platform_filter(True)
            & ~forwarded_from_bot_filter
            & allow_channel_auto_forward_parse_filter
        )
    )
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

    urls, only_blacklisted = _extract_parse_urls(text)
    if not urls:
        if only_blacklisted:
            # 全是黑名单链接：不响应，不回“不支持的平台”，不进队列
            logger.debug(f"黑名单链接, 静默跳过: {text[:80]}")
            return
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
        notice = await msg.reply(format_label(text))
        # 批次全部结算后删掉这条队列提示，不留尾巴（2026-12-23 用户指出）
        await parse_queue.register_notice(msg, notice)


@with_request_id
async def _handle_parse_request(req: ParseRequest) -> bool:
    # 自动删除原消息统一由 ParseQueue 按「消息级批次」处理：
    # 多链接消息要等全部链接都结束后只删一次，有失败则保留；单链接消息行为不变。
    try:
        return await handle_parse(req)
    except ParseRateLimitExceeded as e:
        # 限速拒绝直接结算不自动重试：已通知用户稍后手动重试，
        # 队列再按 1/5/15min 自动重跑等于把限速变延迟队列（批次 B #11）
        from services.parser import mark_no_auto_retry

        mark_no_auto_retry()
        await report_rate_limit(req, e)
        return False


def _get_parse_user_id(req: ParseRequest) -> int | None:
    return req.chat_id


@parse_rate_limit(_get_parse_user_id)
async def handle_parse(req: ParseRequest) -> bool:
    """解析入口 orchestrator：取原始链接 -> 查缓存 -> 跑 Pipeline -> 分发结果。

    各步骤见 plugins/parse/parse_flow.py。
    """
    options = ParseOptions.from_mode(req.mode, bypass_cache=req.bypass_cache)
    logger.info(f"收到解析请求: url={req.url}, chat_id={req.chat_id}, msg_id={req.msg.id}, mode={req.mode}")
    if req.bypass_cache:
        logger.debug("bypass_cache=True 绕过缓存")

    reporter = MessageStatusReporter(
        req.cli, req.msg, t=req.t_, config=req.config, on_forbidden=disable_progress_on_report_forbidden
    )
    sender = MessageSender(req.cli, req.msg, req.config)

    raw_url = await resolve_raw_url(req, reporter)
    if raw_url is None:
        return False

    if options.use_caching:
        # 发送保序：同一聊天串行发送，作品之间不穿插（§15.12）。
        async with send_lock(req.chat_id, priority=url_parse_priority(req.url)):
            cached = await try_cached_send(sender, raw_url, req, reporter)
        if cached is not None:
            return cached

    cached_parse_result = None if req.bypass_cache else await parse_cache.get(raw_url)
    pipeline, result, waited = await run_pipeline(req, reporter, raw_url, options, cached_parse_result)
    # 分发必须在 with pipeline: 内完成：__exit__ 会删下载目录，
    # 退出后再发，文件已经没了（2026-12-10 实测回归）。
    with pipeline:
        if result is None:
            if waited:
                logger.debug("Singleflight 等待完成, 重新检查缓存")
                async with send_lock(req.chat_id, priority=url_parse_priority(req.url)):
                    sent = await try_cached_send(sender, raw_url, req, reporter)
                if sent is not None:
                    return sent
                return await handle_parse(replace(req, delete_share_url_msg=False))
            logger.debug("Pipeline 返回 None, 跳过后续处理")
            return False

        # 发送前释放处理道名额；发送锁在 dispatch_result 内获取
        # （封面预下载在锁外，发送本身仍按聊天串行保序）。
        pipeline.release_lane()
        return await dispatch_result(req, sender, reporter, result, raw_url)
