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
from collections.abc import Iterable
from contextvars import ContextVar
from typing import Any, Self
from urllib.parse import quote, unquote, urlsplit, urlunsplit

from parsehub import Platform
from parsehub.errors import DownloadFallbackError, ParseHubError, UnknownPlatform
from parsehub.types import (
    AnyParseResult,
    ContentUnavailableError,
    DownloadError,
    FallbackAttempt,
    FallbackError,
    LivePhotoRef,
    LoginRequiredError,
    ParseError,
)
from urlextract import URLExtract

from core import pl_cfg
from log import logger, redact_text, redact_url
from parsers.fork_bilibili import hdr_passthrough_context
from parsers.fork_douyin import video_quality_context
from parsers.hub import ForkParseHub
from utils.helpers import to_list

from .cookie_health import cookie_health

logger = logger.bind(name="ParseService")

_url_extractor = URLExtract()

_NON_ASCII_URL_CHARS = re.compile(r"[^!-~]+")
_HTTP_PROTO = re.compile(r"(https?://)", re.I)


_SHORT_LINK_RE = re.compile(
    r"^(?:https?://)?(?P<host>(?:www\.)?b23\.tv|bili2233\.cn|v\.douyin\.com)/(?P<code>[A-Za-z0-9_-]+)",
    re.I,
)
# 微信公众号短链 /s/<22 位 token>：token 长度恒定 22，超出部分是
# 下一条分享文案的数字（如抖音「9.28」）无分隔粘连，裁掉。
_WEIXIN_SHORT_RE = re.compile(
    r"^(?:https?://)?mp\.weixin\.qq\.com/s/(?P<code>[A-Za-z0-9_-]{22})(?P<rest>[^\s]*)$",
    re.I,
)
_TRAILING_PUNCT = ")]}\'\"，。；：、,.!?！？;:"


def canonicalize_short_link(url: str) -> str:
    """只保留短链首段 code，裁掉粘连噪声（原 handlers 逻辑下沉至此，
    inline/guest/admin 等所有入口共用，批次 E #6）。

    b23.tv/bili2233.cn code 固定 7 位按 7 位截断；裸域名与 www.
    前缀也认。抖音短链保留尾斜杠形态。微信公众号短链 token 固定
    22 位，22 位之后的粘连噪声裁掉，正常 query/fragment 保留；
    /s?__biz=... 长链形态不匹配、不动。
    """
    wx = _WEIXIN_SHORT_RE.match(url.strip())
    if wx:
        rest = wx.group("rest")
        keep = rest if rest.startswith(("?", "#")) else ""
        return f"https://mp.weixin.qq.com/s/{wx.group('code')}{keep}"
    m = _SHORT_LINK_RE.match(url.strip())
    if not m:
        return url
    host = m.group("host").lower()
    if host.endswith("b23.tv"):
        return f"https://b23.tv/{m.group('code')[:7]}"
    if host == "bili2233.cn":
        return f"https://bili2233.cn/{m.group('code')[:7]}"
    return f"https://v.douyin.com/{m.group('code')}/"


def _normalize_url_token(token: str) -> str:
    token = token.strip().strip("<>\"'")
    token = token.rstrip(_TRAILING_PUNCT)
    # 中文路径段（/中文/）percent-encode 保留，尾部粘连中文剥离
    token = re.sub(
        r"/([^/\s]*[^!-~][^/\s]*)(?=/)",
        lambda m: "/" + quote(m.group(1), safe="-._~!$&'()*+,;=:@%"),
        token,
    )
    token = _NON_ASCII_URL_CHARS.sub("", token)
    token = token.rstrip(_TRAILING_PUNCT)
    if not token:
        return ""
    if "://" not in token and "." not in token.split("/")[0]:
        return token  # 裸 BV 号等非域名 token 原样
    candidate = token if "://" in token else f"https://{token}"
    try:
        parts = urlsplit(candidate)
    except ValueError:
        return token
    if parts.scheme.lower() in ("http", "https") and parts.hostname:
        netloc = parts.hostname.lower()
        try:
            if parts.port:
                netloc = f"{netloc}:{parts.port}"
        except ValueError:
            return token
        return canonicalize_short_link(
            urlunsplit((parts.scheme.lower(), netloc, parts.path, parts.query, ""))
        )
    return canonicalize_short_link(token)


def extract_url_candidates(text: str) -> list[str]:
    """从分享文案提取全部候选链接（保序去重，短链已规范化）。"""
    if not text:
        return []
    spaced = _HTTP_PROTO.sub(r" \g<1>", text)
    candidates: list[str] = []
    for token in spaced.split():
        # token 内可能粘连多个链接/文案：先用 URLExtract 找，
        # 找不到再把 token 本身当裸域名链接试
        found = _url_extractor.find_urls(
            _NON_ASCII_URL_CHARS.sub(" ", token), only_unique=False
        )
        raw_items = found or [token]
        for raw in raw_items:
            # URLExtract 对大写 scheme 可能漏检，token 原样兜底
            normalized = _normalize_url_token(raw)
            host_part = normalized.split("://", 1)[-1].split("/")[0]
            if normalized and "." in host_part:
                if normalized not in candidates:
                    candidates.append(normalized)
        if not found and re.match(r"https?://", token, re.I):
            normalized = _normalize_url_token(token)
            if normalized and normalized not in candidates:
                candidates.append(normalized)
    return candidates


def message_text_with_entity_urls(
    text: str | None, entities: Iterable[Any] | None
) -> str:
    """把 Telegram 超链接（text_link）实体里的真实 URL 补进可见文本。

    这类消息可见文本只有“Pixiv”之类的锚文本，URL 只在实体里；
    入口只看 text/caption 会整条静默丢弃（2026-12-28 实测）。
    按实体结束位置插入，保住与正文链接的相对顺序；实体
    offset/length 是 UTF-16 code unit 数，按 UTF-16 切分。
    """
    base = text or ""
    links: list[tuple[int | None, str]] = []
    for entity in entities or []:
        url = getattr(entity, "url", None)
        if not url:
            continue
        entity_type = getattr(entity, "type", None)
        type_name = str(getattr(entity_type, "value", entity_type)).lower()
        if type_name not in ("text_link", "messageentitytype.text_link"):
            continue
        offset = getattr(entity, "offset", None)
        length = getattr(entity, "length", None)
        end = (
            offset + length
            if isinstance(offset, int) and isinstance(length, int)
            else None
        )
        links.append((end, str(url)))
    if not links:
        return base

    encoded = base.encode("utf-16-le", "surrogatepass")
    appended: list[str] = []
    # 从后往前插入，前面的实体位置不受影响；位置无效的拼到末尾。
    for end, url in sorted(
        links, key=lambda item: item[0] if item[0] is not None else -1, reverse=True
    ):
        if end is None or end < 0 or end * 2 > len(encoded):
            appended.append(url)
            continue
        pos = end * 2
        encoded = (
            encoded[:pos]
            + f" {url} ".encode("utf-16-le", "surrogatepass")
            + encoded[pos:]
        )
    result = encoded.decode("utf-16-le", "surrogatepass")
    if appended:
        result = " ".join([result, *reversed(appended)]).strip()
    return result


def message_text_for_link_extraction(message: Any) -> str:
    """取消息正文/caption 并补上超链接实体 URL，供各解析入口共用。"""
    if message is None:
        return ""
    caption = getattr(message, "caption", None)
    if caption:
        return message_text_with_entity_urls(
            caption, getattr(message, "caption_entities", None)
        )
    return message_text_with_entity_urls(
        getattr(message, "text", None), getattr(message, "entities", None)
    )


def extract_ascii_url(text: str) -> str:
    """从文本中提取纯 ASCII URL，自动剥离粘连的中文/全角标点。"""
    candidates = extract_url_candidates(text)
    return candidates[0] if candidates else ""


def sanitize_share_text(text: str) -> str:
    """把分享文案清洗成 parsehub 能直接用的输入。

    能提取出链接就只留链接（剥离粘连文案）；提取不到就原样返回，
    比如裸 BV 号（"BV1xx..."）要原样交给 BiliParse 处理，不能清空。
    挑第一个可识别平台的链接在 ParseService._pick_url 做。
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


# 真正会用平台配置 cookie 的平台（上游解析器读 self.cookie 的 +
# fork 微博）。不在表里的平台（微信/Pixiv 走 .env 等）不传配置
# cookie，避免 _attach_cookie 把没用过的 cookie 挂到错误上误报
# 失效（批次 E #5）。上游新增 cookie 平台时同步补表。
_COOKIE_PLATFORMS = frozenset(
    {
        "bilibili",
        "douban",
        "douyin",
        "instagram",
        "kuaishou",
        "threads",
        "tiktok",
        "twitter",
        "weibo",
        "weixin_channels",
        "xhs",
        "youtube",
        "zhihu",
    }
)


def _cookie_dict(value: object) -> dict[str, str] | None:
    """把 SecretCookie/str/dict 归一成 dict 供归因比对。"""
    if value is None:
        return None
    getter = getattr(value, "get_value", None)
    if callable(getter):
        result = getter()
        return result if isinstance(result, dict) and result else None
    if isinstance(value, dict):
        return {str(k): str(v) for k, v in value.items()} or None
    if isinstance(value, str) and value.strip():
        from parsehub.utils.helpers import SecretCookie

        return SecretCookie(value).get_value()
    return None


def _attributed_cookie_dicts(e: BaseException) -> list[dict[str, str]]:
    """递归收集错误里真正用过的 cookie（attempt.cookie + error.cookie）。

    上游 _attach_cookie 对 ContentUnavailable/Fallback 不附 cookie，
    但 FallbackAttempt.cookie 带着 stage 用的 cookie——全层失败时
    靠它归因，此前永不计数（批次 E #5）。
    """
    found: list[dict[str, str]] = []
    seen: set[tuple[tuple[str, str], ...]] = set()

    def add(value: object) -> None:
        d = _cookie_dict(value)
        if d:
            key = tuple(sorted(d.items()))
            if key not in seen:
                seen.add(key)
                found.append(d)

    def walk(err: BaseException) -> None:
        if isinstance(err, ParseHubError):
            add(err.cookie)
        for attempt in getattr(err, "attempts", None) or []:
            add(getattr(attempt, "cookie", None))
            walk(attempt.error)

    walk(e)
    return found


def _used_cookie(e: BaseException, cookie_value: str | None = None) -> bool:
    dicts = _attributed_cookie_dicts(e)
    if cookie_value is None:
        return bool(dicts)
    target = _cookie_dict(cookie_value)
    return target is not None and target in dicts


# 不再响应的链接黑名单：命中后静默丢弃，不解析、不回复。
# 按 host+path 前缀匹配，忽略 scheme、大小写与尾部参数。
# 2026-12-10：m.weibo.cn/client/version 是微博客户端版本检测地址，
# 出现在分享文案里时不应当作微博作品解析。
URL_BLACKLIST: frozenset[str] = frozenset({"m.weibo.cn/client/version"})


def is_blacklisted_url(url: str | None) -> bool:
    """链接是否在黑名单里（按规范化 host+path 匹配）。

    尾随标点/引号、双斜杠、%63 这类 percent 编码都先规范化，
    不能绕过（批次 E #6）；query/fragment 不参与。
    """
    if not url:
        return False
    text = url.strip().strip("<>\"'").rstrip(_TRAILING_PUNCT)
    candidate = text if "://" in text else f"https://{text}"
    try:
        parts = urlsplit(candidate)
    except ValueError:
        return False
    host = (parts.hostname or "").lower().rstrip(".")
    path = parts.path or ""
    for _ in range(3):  # 多重 percent 编码也解开
        decoded = unquote(path)
        if decoded == path:
            break
        path = decoded
    path = re.sub(r"/+", "/", path).lower().rstrip("/")
    normalized = f"{host}{path}"
    return any(
        normalized == blocked or normalized.startswith(blocked + "/")
        for blocked in URL_BLACKLIST
    )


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
    "内容不可用",
    "作品不可用",
)

# 错误文案前缀（上游 ParseHubError.MSG 与 fork 包装）：标记只认
# 剥掉前缀后的开头，避免标题等任意位置含「不存在/不支持」误判。
_ERROR_PREFIXES = (
    "解析错误",
    "作品不可用",
    "不支持",
    "链接无效",
    "需要登录",
    "下载错误",
)


def _has_deterministic_marker(message: str) -> bool:
    text = message.strip()
    # 逐层剥「前缀: 」（最多三层，如 解析错误: 链接无效: ...）
    for _ in range(3):
        head, sep, rest = text.partition(":")
        head = head.strip()
        if sep and (head in _ERROR_PREFIXES or head.endswith("解析失败")):
            if head in _DETERMINISTIC_MARKERS:
                return True
            text = rest.strip()
            continue
        break
    return any(
        text == marker or text.startswith(marker + ":") or text.startswith(marker + "：")
        or text.startswith(marker + " ") or text.startswith(marker + "\n")
        for marker in _DETERMINISTIC_MARKERS
    )


def is_permanent_failure(e: BaseException) -> bool:
    """失败是否永久性：队列层自动重试（1/5/15min）也救不回。

    按类型/状态码优先，文案标记只认锚定开头；Fallback 看全部
    attempts（ContentUnavailableFallback 不先判顶层短路）。
    """
    if isinstance(e, UnknownPlatform):
        return True
    if isinstance(e, (FallbackError, DownloadFallbackError)):
        return bool(e.attempts) and all(is_permanent_failure(a.error) for a in e.attempts)
    if getattr(e, "permanent_failure", False):
        return True
    if isinstance(e, ContentUnavailableError):
        return True
    if isinstance(e, DownloadError) and e.status_code in (404, 410):
        return True
    if isinstance(e, ParseError):
        return _has_deterministic_marker(str(e)) or _is_dead_link_error(str(e))
    return False


# yt-dlp 等外部工具的确定性死链文案：HTTP 404/410、视频已删除/私有。
# 403（机器人验证）/429/5xx 不在此列——换出口或等一等可能恢复。
_DEAD_LINK_RE = re.compile(
    r"HTTP Error (?:404|410)\b"
    r"|Video unavailable|This video is unavailable|Private video"
    r"|has been removed|account associated with this video has been terminated",
    re.IGNORECASE,
)


def _is_dead_link_error(message: str) -> bool:
    return bool(_DEAD_LINK_RE.search(message))


def _is_login_required(e: BaseException) -> bool:
    if isinstance(e, LoginRequiredError):
        return True
    if isinstance(e, FallbackError):
        return bool(e.attempts) and all(_is_login_required(a.error) for a in e.attempts)
    return isinstance(e, ParseError) and _has_deterministic_marker(str(e)) and "需要登录" in str(e)[:40]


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
    _missing_media_state.set(None)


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


def mark_partial_failure() -> None:
    """已部分发送：整任务重试会重复已发部分，FloodWait 延迟重试也禁止。"""
    _flags().add("partial")
    _flags().add("no_retry")


def partial_failure_seen() -> bool:
    flags = _failure_flags.get()
    return flags is not None and "partial" in flags


_missing_media_state: ContextVar[dict | None] = ContextVar("missing_media_state", default=None)


def mark_missing_media(state: dict) -> None:
    """缺图已先发、待队列重试补全（C2/C10）。"""
    _missing_media_state.set(state)
    _flags().add("missing_media")


def missing_media_state() -> dict | None:
    return _missing_media_state.get()


def auto_retry_blocked() -> bool:
    flags = _failure_flags.get()
    return flags is not None and bool(flags & {"permanent", "no_retry"})


def _note_failure(e: BaseException) -> None:
    if is_permanent_failure(e):
        mark_permanent_failure()


def _is_retryable(e: BaseException) -> bool:
    """只重试瞬时错误：网络/超时/429/5xx。确定性失败直接上抛。

    LoginRequired 在 ParseService 层靠轮换 cookie 处理，这里判
    不可重试（同一 cookie 重试无意义）。
    """
    if isinstance(e, UnknownPlatform):
        return False
    if isinstance(e, (FallbackError, DownloadFallbackError)):
        return any(_is_retryable(a.error) for a in e.attempts)
    if isinstance(e, ContentUnavailableError):
        return False
    if isinstance(e, DownloadError) and e.status_code is not None:
        return e.status_code == 429 or e.status_code >= 500
    if isinstance(e, ParseError):
        return not (_has_deterministic_marker(str(e)) or _is_dead_link_error(str(e)))
    if isinstance(e, (TimeoutError, ConnectionError, OSError)):
        return True
    module = type(e).__module__.split(".")[0]
    if module in {"httpx", "aiohttp", "requests"}:
        status = getattr(getattr(e, "response", None), "status_code", None)
        return status is None or status == 429 or status >= 500
    return False


def _cookie_failure(
    pr: AnyParseResult, cookie_value: str | None = None
) -> FallbackAttempt | None:
    for attempt in pr.fallback_errors:
        if _used_cookie(attempt.error, cookie_value) or (
            cookie_value is not None
            and _cookie_dict(getattr(attempt, "cookie", None)) == _cookie_dict(cookie_value)
        ):
            return attempt
    return None


class ParseService:
    _instance: Self | None = None

    def __new__(cls) -> Self:
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self) -> None:
        # 单例 __init__ 每次构造都会跑：只初始化一次，否则每次
        # ParseService() 都重建 hub、monkeypatch 失效（批次 E #15）。
        if getattr(self, "_initialized", False):
            return
        self.parser = ForkParseHub()
        self._initialized = True

    def _pick_url(self, text: str) -> str:
        """挑第一个可识别平台且不在黑名单的候选链接。

        无关链接/黑名单链接在前不再挡住真链接（批次 E #6）；
        都不可识别时回退清洗结果（裸 BV 等）。
        """
        candidates = extract_url_candidates(text)
        for candidate in candidates:
            if is_blacklisted_url(candidate):
                continue
            if self.parser.get_platform(candidate):
                return candidate
        return candidates[0] if candidates else sanitize_share_text(text)

    def get_platform(self, url: str) -> Platform:
        url = self._pick_url(url)
        p = self.parser.get_platform(url)
        if not p:
            # 未知平台确定性不变，标记永久免队列三轮重试（异常类型
            # 保持 ValueError，admin 测试链接路径靠它捕获）
            mark_permanent_failure()
            raise ValueError("不支持的平台")
        return p

    def get_platform_or_none(self, url: str | None) -> Platform | None:
        """不抛异常的平台识别：入口清洗后查平台，不支持返回 None。

        黑名单链接返回 None（静默丢弃语义在所有入口一致）。
        """
        if not url:
            return None
        candidates = extract_url_candidates(url)
        for candidate in candidates:
            if is_blacklisted_url(candidate):
                continue
            if platform := self.parser.get_platform(candidate):
                return platform
        if candidates:
            return None
        return self.parser.get_platform(sanitize_share_text(url))

    def _roll_cookie(self, platform_id: str, tried: set[str]) -> str | None:
        """抽 cookie：不放回已试过的，已告警失效的降权最后才抽。"""
        if platform_id not in _COOKIE_PLATFORMS:
            return None
        alerted = {
            v for v in pl_cfg.cookie_values(platform_id) if cookie_health.is_alerted(v, platform_id)
        }
        cookie = pl_cfg.roll_cookie(platform_id, exclude=tried | alerted)
        if cookie is None:
            cookie = pl_cfg.roll_cookie(platform_id, exclude=tried)
        return cookie.get_secret_value() if cookie else None

    async def parse(
        self,
        url: str,
        *,
        timeout: float | None = None,
        hdr_passthrough: bool = False,
        video_quality: str = "ultra",
    ) -> AnyParseResult:
        # HDR 支持开关注入解析器上下文（B 站选流据此优先 HDR 档；
        # YouTube 下载段由 pipeline 再次注入，见 _download_step）
        with hdr_passthrough_context(hdr_passthrough), video_quality_context(video_quality):
            return await self._parse(url, timeout=timeout)

    async def _parse(self, url: str, *, timeout: float | None = None) -> AnyParseResult:
        url = self._pick_url(url)
        p = self.get_platform(url)
        logger.debug(f"开始解析 platform={p.id} host={_log_host(url)}")

        cookie_values = pl_cfg.cookie_values(p.id) if p.id in _COOKIE_PLATFORMS else []
        # 瞬时错误最多 3 次；LoginRequired 轮换完所有 cookie 再判永久
        max_attempts = max(3, min(len(cookie_values), 6))
        cookie_failures: dict[str, Exception] = {}
        tried_cookies: set[str] = set()
        last_error: Exception | None = None
        attempt = 0
        while attempt < max_attempts:
            attempt += 1
            cookie_value = self._roll_cookie(p.id, tried_cookies)
            if cookie_value is not None:
                tried_cookies.add(cookie_value)
            try:
                proxy = pl_cfg.roll_parser_proxy(p.id)
                logger.debug(
                    f"使用配置: proxy={redact_url(proxy) if proxy else None}, "
                    f"cookie={bool(cookie_value)}, attempt={attempt}/{max_attempts}"
                )
                coro = self.parser.parse(url, cookie=cookie_value, proxy=proxy)
                pr = await (asyncio.wait_for(coro, timeout) if timeout else coro)
                logger.debug(f"解析完成 platform={p.id} type={pr.type}")
                if pr.fallback_errors:
                    logger.warning(
                        "解析成功, 但前面的回退层失败: "
                        + "; ".join(
                            f"{a.name}: {type(a.error).__name__}: {redact_text(str(a.error))}"
                            for a in pr.fallback_errors
                        )
                    )
                    # 回退层失败归因到实际用过的 cookie（递归 attempts）
                    for a in pr.fallback_errors:
                        for d in _attributed_cookie_dicts(a.error) + (
                            [cd] if (cd := _cookie_dict(getattr(a, "cookie", None))) else []
                        ):
                            for value in cookie_values:
                                if _cookie_dict(value) == d:
                                    cookie_failures[value] = a.error
                if cookie_value and cookie_value not in cookie_failures and not pr.fallback_errors:
                    # 回退成功可能没用 cookie，不记成功清 streak（E7）
                    cookie_health.record_success(cookie_value, p.id)
                    cookie_failures.pop(cookie_value, None)
                # 整体解析成功（回退层救回）不记 cookie 失败：
                # 裸链接风控时 cookie 层必失败、游客层成功，记了
                # 会攒满 streak 误报失效（2026-12-26 实测）。
                return normalize_parse_result(pr)
            except Exception as e:
                last_error = e
                logger.warning(
                    f"解析失败 platform={p.id}, attempt={attempt}/{max_attempts}, "
                    f"err={type(e).__name__}: {redact_text(str(e))}"
                )
                # 归因：只记实际用过的 cookie；无归因但本轮带了
                # cookie 且平台真用 cookie 时记本轮（全层失败时
                # attempts 已带 cookie，递归能拿到；这里兜底单层）。
                attributed = _attributed_cookie_dicts(e)
                matched = [v for v in cookie_values if _cookie_dict(v) in attributed]
                if matched:
                    for value in matched:
                        cookie_failures[value] = e
                elif cookie_value and p.id in _COOKIE_PLATFORMS and not isinstance(
                    e, ContentUnavailableError
                ):
                    cookie_failures[cookie_value] = e
                elif cookie_value and _is_login_required(e):
                    cookie_failures[cookie_value] = e
                # LoginRequired：还有没试过的 cookie 就轮换，不直接判死
                if _is_login_required(e) and len(tried_cookies) < len(cookie_values):
                    continue
                if isinstance(e, ContentUnavailableError) or not _is_retryable(e):
                    break
                if attempt < max_attempts:
                    await asyncio.sleep(min(attempt, 2))
                    # 瞬时错误重试可复用 cookie：把本轮的放回池子，
                    # 但多 cookie 时优先没试过的（不放回抽取在前）
                    if cookie_value and len(tried_cookies) >= len(cookie_values):
                        tried_cookies.discard(cookie_value)
        for value, error in cookie_failures.items():
            cookie_health.record_failure(p.id, value, error, url)
        if last_error is None:  # pragma: no cover - 循环至少跑一次
            raise ParseError("解析失败")
        _note_failure(last_error)
        raise last_error

    async def test_cookie(self, url: str, cookie: str, *, timeout: float | None = None) -> None:
        """用指定 cookie 解析一次, 结果计入该 cookie 的统计"""
        url = self._pick_url(url)
        p = self.get_platform(url)
        uses_cookie = p.id in _COOKIE_PLATFORMS
        try:
            coro = self.parser.parse(url, cookie=cookie, proxy=pl_cfg.roll_parser_proxy(p.id))
            pr = await (asyncio.wait_for(coro, timeout) if timeout else coro)
        except Exception as e:
            if uses_cookie and (_used_cookie(e, cookie) or _is_login_required(e)):
                cookie_health.record_failure(p.id, cookie, e, url, alert=False)
            raise
        if failed := _cookie_failure(pr, cookie):
            if uses_cookie:
                cookie_health.record_failure(p.id, cookie, failed.error, url, alert=False)
            raise failed.error
        if uses_cookie:
            cookie_health.record_success(cookie, p.id)

    async def get_raw_url(
        self, url: str, clean_all: bool = True, *, timeout: float | None = None
    ) -> str:
        url = self._pick_url(url)
        p = self.get_platform(url)

        max_retries = 3
        last_error: Exception | None = None
        for attempt in range(1, max_retries + 1):
            try:
                proxy = pl_cfg.roll_parser_proxy(p.id)
                logger.debug(f"使用配置: proxy={redact_url(proxy) if proxy else None}, attempt={attempt}/{max_retries}")
                coro = self.parser.get_raw_url(url, proxy=proxy, clean_all=clean_all)
                raw_url = await (asyncio.wait_for(coro, timeout) if timeout else coro)
                logger.debug(f"原始 URL host={_log_host(str(raw_url))}")
                return str(raw_url)
            except Exception as e:
                last_error = e
                logger.warning(
                    f"获取原始 URL 失败 platform={p.id}, attempt={attempt}/{max_retries}, "
                    f"err={type(e).__name__}: {redact_text(str(e))}"
                )
                if not _is_retryable(e) or attempt >= max_retries:
                    _note_failure(e)
                    raise
                await asyncio.sleep(attempt)
        if last_error is not None:
            raise last_error
        raise ParseError("获取原始链接失败")
