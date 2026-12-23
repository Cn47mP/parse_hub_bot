"""项目访问 ParseHub 的唯一入口（网关）。

fork 优先：这里的每一处修正都是对上游 parsehub 缺陷的修复，
上游行为有问题的地方，最终生效的必须是修好的行为。
修正分三层，各自的生效位置写在函数 docstring 里：

1. 入口清洗（本文件）：用户发来的分享文案可能把中文/全角文案
   粘在短链后面，上游 match_url 会把后缀中文当成链接路径，
   导致 b23.tv 返回 -404。ParseService 的每个入口方法先把输入
   清洗成纯 ASCII 链接再交给上游——上游永远看不到脏输入，
   fork 的行为不可能被上游默认行为盖掉。项目里任何地方都不要
   直接碰 self.parser / ForkParseHub，统一走 ParseService 的方法。
2. 结果修正（本文件 normalize_parse_result）：上游返回结果后，
   在项目自己的流程里修正有问题的字段（目前只有微博实况照片
   ext 写死 "mov"）。修正发生在上游返回之后、下游下载/缓存之前，
   所以 fork 修好的值一定是最终生效的值。
3. 解析器层（parsers/，项目永久自有的平台解析器）：只有在上游 parse
   内部、结果返回前就必须生效的修正才留在项目自有的解析器子类里
   （B 站 buvid、抖音实况原图、微博 API 层字典清洗与实况 largest）。
   那一层的 fork 优先靠 ForkParseHub 优先选用保证。parsehub 跟随上游
   更新、不钉版本（用户 2026-12-14 决定），上游改版后留意 fork 解析器
   要不要跟着改；上游不会修这些问题，不要等上游。
"""

import asyncio
import re
from contextvars import ContextVar
from typing import Self
from urllib.parse import urlsplit

from parsehub import Platform
from parsehub.errors import ParseHubError
from parsehub.types import (
    AnyParseResult,
    ContentUnavailableError,
    DownloadError,
    FallbackAttempt,
    FallbackError,
    LivePhotoRef,
    ParseError,
)
from urlextract import URLExtract

from core import pl_cfg
from log import logger, redact_text, redact_url
from parsers.hub import ForkParseHub
from utils.helpers import to_list

from .cookie_health import cookie_health

logger = logger.bind(name="ParseService")

_url_extractor = URLExtract()

_NON_ASCII_URL_CHARS = re.compile(r"[^!-~]+")
_HTTP_PROTO = re.compile(r"(https?://)")


def extract_ascii_url(text: str) -> str:
    """从文本中提取纯 ASCII URL，自动剥离粘连的中文/全角标点。"""
    if not text:
        return ""
    cleaned = _NON_ASCII_URL_CHARS.sub(" ", text)
    cleaned = _HTTP_PROTO.sub(r" \g<1>", cleaned)
    urls = _url_extractor.find_urls(cleaned, only_unique=True)
    return urls[0] if urls else ""


def sanitize_share_text(text: str) -> str:
    """把分享文案清洗成 parsehub 能直接用的输入。

    能提取出链接就只留链接（剥离粘连文案）；提取不到就原样返回，
    比如裸 BV 号（"BV1xx..."）要原样交给 BiliParse 处理，不能清空。
    """
    return extract_ascii_url(text) or text


def _log_host(url: str) -> str:
    """日志用 host（不带 path/query，凭据参数不进日志）；裸 BV 等无 host 记 "-"。"""
    candidate = url if "://" in url else f"https://{url}"
    try:
        return urlsplit(candidate).hostname or "-"
    except ValueError:
        return "-"


_IMAGE_EXTS = ("jpg", "jpeg", "png", "webp")


def live_photo_ext(static_url: str | None) -> str:
    """按静态图 url 的真实后缀定 ext；不是图片后缀时保持上游默认的 "mov"。

    上游 WeiboParser._do_parse 把实况照片静态图的 ext 写死为 "mov"，
    但静态图其实是 .jpg，下载后按 ext 取名得到内容为 JPEG 的 .mov，
    Telegram 报 400 PHOTO_EXT_INVALID。
    """
    url = (static_url or "").lower().split("?", 1)[0]
    for suffix in _IMAGE_EXTS:
        if url.endswith("." + suffix):
            return suffix
    return "mov"


def normalize_parse_result(pr: AnyParseResult) -> AnyParseResult:
    """修正上游解析结果中有问题的字段（fork 优先）。

    目前只修一处：微博实况照片的 ext。上游 WeiboParser._do_parse
    把静态图 ext 写死为 "mov"，但静态图是 JPEG。修正只动 ext == "mov"
    且静态图 url 确实是图片后缀的 LivePhotoRef：

    - ext 已是 "jpg" 等正确值的一律不动（例如抖音实况照片默认就是 "jpg"）；
    - url 没有图片后缀的也不动，保留上游的 "mov"（宁可不修，不修错）。

    调用点在 ParseService.parse 成功返回之前——即上游返回之后、
    下游下载/缓存之前，所以修好的值一定是最终生效的值。
    如果上游以后自己修好了 ext，这里就是空操作（ext 已正确，不会再改）。
    """
    media = getattr(pr, "media", None)
    refs = to_list(media) if media is not None else []
    for ref in refs:
        if isinstance(ref, LivePhotoRef) and ref.ext == "mov":
            if (suffix := live_photo_ext(ref.url)) != "mov":
                ref.ext = suffix
    return pr


def _used_cookie(e: BaseException) -> bool:
    return isinstance(e, ParseHubError) and bool(e.cookie)


# 不再响应的链接黑名单：命中后静默丢弃，不解析、不回复。
# 按 host+path 前缀匹配，忽略 scheme、大小写与尾部参数。
# 2026-12-10：m.weibo.cn/client/version 是微博客户端版本检测地址，
# 出现在分享文案里时不应当作微博作品解析。
URL_BLACKLIST: frozenset[str] = frozenset({"m.weibo.cn/client/version"})


def is_blacklisted_url(url: str | None) -> bool:
    """链接是否在黑名单里。"""
    if not url:
        return False
    text = url.strip().lower()
    text = re.sub(r"^https?://", "", text)
    text = text.split("?", 1)[0].split("#", 1)[0].rstrip("/")
    return any(text == blocked or text.startswith(blocked + "/") for blocked in URL_BLACKLIST)


# 确定性失败标记：重试多少次结果都一样（风控/不存在/登录门禁），
# 零间隔重试只会加重风控（审计第三批 #19）。
# 「未获取到有效的帖子链接」= 短链映射已失效（如旧版小红书裸码短链
# 跳首页），换格式也救不回，同样不重试（2026-12-21 用户要求）。
_DETERMINISTIC_MARKERS = (
    "被风控拦截",
    "帖子不存在",
    "作品不存在",
    "需要登录",
    "链接无效",
    "不支持",
    "未获取到有效的帖子链接",
)


def is_permanent_failure(e: BaseException) -> bool:
    """失败是否永久性：队列层自动重试（1/5/15min）也救不回。

    只认确定性标记与内容不可用；未知错误/网络类仍按可重试处理，
    不把没见过的失败误判成永久失败而放弃。
    """
    if isinstance(e, ContentUnavailableError):
        return True
    if isinstance(e, FallbackError):
        return bool(e.attempts) and all(is_permanent_failure(a.error) for a in e.attempts)
    if isinstance(e, ParseError):
        return any(marker in str(e) for marker in _DETERMINISTIC_MARKERS)
    return False


# 本任务是否撞过永久性解析失败：解析层抛错后错误细节在 pipeline/
# handlers 里被吞成 bool，队列层靠这个标记决定要不要自动重试。
# ContextVar 按任务隔离，并发任务互不串扰；队列层每跑一条先 reset。
# 标记本体是共享 holder（set 对象）：wait_for/gather 的子任务复制
# ContextVar 绑定但共享同一 holder 对象，子任务里 mark 才能回传父
# 任务——直接 set(bool) 只改子任务的上下文副本，父层永远看不到
# （≤1KB 死链在 gather 子任务里标记后仍被队列重试，批次 B #1）。
_failure_flags: ContextVar[set[str] | None] = ContextVar("failure_flags", default=None)


def reset_permanent_failure() -> None:
    _failure_flags.set(set())


def _flags() -> set[str]:
    flags = _failure_flags.get()
    if flags is None:
        flags = set()
        _failure_flags.set(flags)
    return flags


def permanent_failure_seen() -> bool:
    flags = _failure_flags.get()
    return flags is not None and "permanent" in flags


def mark_permanent_failure() -> None:
    """下游（媒体处理等）确认的永久性失败也走同一标记，队列层据此不重试。"""
    _flags().add("permanent")


def mark_no_auto_retry() -> None:
    """非永久失败但同样不该自动重试（如限速拒绝：重试只会把限速
    变成延迟队列，且已通知用户稍后手动重试）。"""
    _flags().add("no_retry")


def auto_retry_blocked() -> bool:
    flags = _failure_flags.get()
    return flags is not None and bool(flags & {"permanent", "no_retry"})


def _note_failure(e: BaseException) -> None:
    if is_permanent_failure(e):
        mark_permanent_failure()


def _is_retryable(e: BaseException) -> bool:
    """只重试瞬时错误：网络/超时/429/5xx。确定性失败直接上抛。"""
    if isinstance(e, ContentUnavailableError):
        return False
    if isinstance(e, FallbackError):
        # 所有回退层都是确定性失败才不重试；有一层是网络类就值得再试
        return any(_is_retryable(a.error) for a in e.attempts)
    if isinstance(e, DownloadError) and e.status_code is not None:
        return e.status_code == 429 or e.status_code >= 500
    if isinstance(e, ParseError):
        return not any(marker in str(e) for marker in _DETERMINISTIC_MARKERS)
    if isinstance(e, (TimeoutError, ConnectionError, OSError)):
        return True
    # httpx 等第三方网络异常：按模块名识别，不硬依赖其异常层级
    module = type(e).__module__.split(".")[0]
    if module in {"httpx", "aiohttp", "requests"}:
        status = getattr(getattr(e, "response", None), "status_code", None)
        return status is None or status == 429 or status >= 500
    return False


def _cookie_failure(pr: AnyParseResult) -> FallbackAttempt | None:
    return next((a for a in pr.fallback_errors if _used_cookie(a.error)), None)


class ParseService:
    _instance: Self | None = None

    def __new__(cls) -> Self:
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self) -> None:
        self.parser = ForkParseHub()

    def get_platform(self, url: str) -> Platform:
        url = sanitize_share_text(url)
        p = self.parser.get_platform(url)
        if not p:
            raise ValueError("不支持的平台")
        return p

    def get_platform_or_none(self, url: str | None) -> Platform | None:
        """不抛异常的平台识别：入口清洗后查平台，不支持返回 None。

        供 filters / guest / handlers 等只需要“是不是支持的链接”的
        调用方使用；不要直接调 self.parser.get_platform，那会绕过
        入口清洗，让粘连中文的分享文案直接落到上游的 match_url，
        fork 的清洗行为就被悄悄盖掉了。
        """
        if not url:
            return None
        return self.parser.get_platform(sanitize_share_text(url))

    async def parse(self, url: str) -> AnyParseResult:
        url = sanitize_share_text(url)
        p = self.get_platform(url)
        # 日志只打平台/host/attempt：完整 url 带 xsec_token 等凭据参数。
        logger.debug(f"开始解析 platform={p.id} host={_log_host(url)}")

        max_retries = 3
        # cookie 失败按请求计数：同一 cookie 在一次请求内重试多次
        # 只记一次，否则一次请求失败就撞 ALERT_FAIL_STREAK=3 误报失效。
        cookie_failures: dict[str, Exception] = {}
        last_error: Exception | None = None
        for attempt in range(1, max_retries + 1):
            cookie = pl_cfg.roll_cookie(p.id)
            cookie_value = cookie.get_secret_value() if cookie else None
            try:
                proxy = pl_cfg.roll_parser_proxy(p.id)
                logger.debug(
                    f"使用配置: proxy={redact_url(proxy) if proxy else None}, "
                    f"cookie={bool(cookie_value)}, attempt={attempt}/{max_retries}"
                )
                pr = await self.parser.parse(url, cookie=cookie_value, proxy=proxy)
                logger.debug(f"解析完成 platform={p.id} type={pr.type}")
                if pr.fallback_errors:
                    logger.warning(
                        "解析成功, 但前面的回退层失败: "
                        + "; ".join(
                            f"{a.name}: {type(a.error).__name__}: {redact_text(str(a.error))}"
                            for a in pr.fallback_errors
                        )
                    )
                if cookie_value:
                    if failed := _cookie_failure(pr):
                        cookie_failures[cookie_value] = failed.error
                    else:
                        cookie_health.record_success(cookie_value)
                        cookie_failures.pop(cookie_value, None)
                for value, error in cookie_failures.items():
                    cookie_health.record_failure(p.id, value, error, url)
                return normalize_parse_result(pr)
            except Exception as e:
                last_error = e
                logger.warning(
                    f"解析失败 platform={p.id}, attempt={attempt}/{max_retries}, "
                    f"err={type(e).__name__}: {redact_text(str(e))}"
                )
                if cookie_value and _used_cookie(e):
                    cookie_failures[cookie_value] = e
                if isinstance(e, ContentUnavailableError) or not _is_retryable(e):
                    break
                if attempt < max_retries:
                    await asyncio.sleep(attempt)  # 退避 1s/2s，不零间隔打平台
        for value, error in cookie_failures.items():
            cookie_health.record_failure(p.id, value, error, url)
        assert last_error is not None
        _note_failure(last_error)
        raise last_error

    async def test_cookie(self, url: str, cookie: str) -> None:
        """用指定 cookie 解析一次, 结果计入该 cookie 的统计"""
        url = sanitize_share_text(url)
        p = self.get_platform(url)
        try:
            pr = await self.parser.parse(url, cookie=cookie, proxy=pl_cfg.roll_parser_proxy(p.id))
        except Exception as e:
            if _used_cookie(e):
                cookie_health.record_failure(p.id, cookie, e, url, alert=False)
            raise
        if failed := _cookie_failure(pr):
            cookie_health.record_failure(p.id, cookie, failed.error, url, alert=False)
            raise failed.error
        cookie_health.record_success(cookie)

    async def get_raw_url(self, url: str, clean_all: bool = True) -> str:
        url = sanitize_share_text(url)
        p = self.get_platform(url)

        max_retries = 3
        for attempt in range(1, max_retries + 1):
            try:
                proxy = pl_cfg.roll_parser_proxy(p.id)
                logger.debug(f"使用配置: proxy={redact_url(proxy) if proxy else None}, attempt={attempt}/{max_retries}")
                raw_url = await self.parser.get_raw_url(url, proxy=proxy, clean_all=clean_all)
                logger.debug(f"原始 URL host={_log_host(str(raw_url))}")
                return str(raw_url)
            except Exception as e:
                logger.warning(
                    f"获取原始 URL 失败 platform={p.id}, attempt={attempt}/{max_retries}, "
                    f"err={type(e).__name__}: {redact_text(str(e))}"
                )
                if not _is_retryable(e) or attempt >= max_retries:
                    _note_failure(e)
                    raise
                await asyncio.sleep(attempt)
        raise
