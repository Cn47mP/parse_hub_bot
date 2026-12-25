"""bot 用的 ParseHub：优先走项目自有的平台解析器，其余走上游。

fork 优先：项目自有的解析器修的是上游的 bug（B 站 412、抖音/微博实况
缩略图、微博非媒体卡片 KeyError），不是偏好问题，所以冲突时
一定是 fork 行为生效。选择顺序保证了这一点：这里先试项目自有的
解析器，命中就直接用，永远不会落到上游同平台解析器；
上游变了也不改成“以上游为准”。parsehub 跟随上游更新、不钉版本
（用户 2026-12-14 决定），上游改版后留意 fork 解析器要不要跟着改。

Pixiv 是例外：上游没有这个平台，fork_pixiv 是新增实现而非修 bug，
它正常注册进 registry 以便出现在平台列表里，这里同样显式优先选用。

主机白名单（安全审查批次 A）：上游各平台 ``__match__`` 只看子串、
点号多处未转义，``attacker.com/xiaohongshu.com/...``、
``evilxiaohongshu.com``、IP 字面量、query/fragment 里藏域名都能
命中对应平台，平台 cookie 就会被发往任意主机。这里在选解析器时
额外要求 URL 的 hostname 落在该平台的合法域名内（后缀规则：
host 本身或其子域），上游正则仍负责路径形态，两道门都过才算命中。
短链重定向后在 parse/get_raw_url 里再校验一次最终 host，cookie
只在校验通过后才注入解析器。未知平台 id（上游新增平台未登记
host 表）一律不选——先补表再放行，不默认信任。

注意：这里不做输入清洗。用户发来的分享文案在进 ParseHub 之前，
由 services.ParseService（项目唯一的 ParseHub 入口）先清洗成
纯 ASCII 链接；不要绕过 ParseService 直接调 ForkParseHub。
"""

from __future__ import annotations

from typing import cast
from urllib.parse import parse_qs, unquote, urljoin, urlsplit, urlunsplit

from parsehub import ParseHub
from parsehub.errors import ParseError, UnknownPlatform
from parsehub.parsers.base import BaseParser
from parsehub.types import AnyParseResult
from parsehub.utils.helpers import SecretCookie

from log import redact_text

from .fork_bilibili import ForkBiliParse
from .fork_douyin import ForkDouyinParser
from .fork_pixiv import ForkPixivParser
from .fork_weibo import ForkWeiboParser
from .fork_weixin import ForkWeixinParser
from .fork_xhs import ForkXhsParser
from .fork_youtube import ForkYtbParse
from .hosts import PLATFORM_HOSTS, host_allowed

__all__ = ["PLATFORM_HOSTS", "ForkParseHub", "host_allowed"]

_FORK_PARSERS: tuple[type[BaseParser], ...] = (
    ForkBiliParse,
    ForkDouyinParser,
    ForkWeiboParser,
    ForkPixivParser,
    ForkWeixinParser,
    ForkXhsParser,
    ForkYtbParse,
)

def _parser_host_allowed(parser: type[BaseParser], url: str) -> bool:
    platform = parser.__platform__
    return platform is not None and host_allowed(platform.id, url)


def _normalize_url(url: str) -> str:
    """threads.net 上游只认 threads.com（A7）：入口改写。"""
    parts = urlsplit(url)
    if (parts.hostname or "").lower() in ("threads.net", "www.threads.net"):
        return urlunsplit(parts._replace(netloc="www.threads.com"))
    return url


_SHORT_HOSTS = {"b23.tv", "xhslink.com", "xhslink.cn", "douc.cc", "v.douyin.com"}


def _unwrap_login_redirect(url: str) -> str:
    """小红书短链展开跳登录页时，redirectPath 里藏着原笔记链接。"""
    parts = urlsplit(url)
    if "/login" in parts.path or "/website-login/" in parts.path:
        target = parse_qs(parts.query).get("redirectPath", [""])[0]
        if target:
            return unquote(target)
    return url


async def _resolve_short_link(
    parser_cls: type[BaseParser], url: str, proxy: str | None, cookie: str | dict | None = None
) -> str | None:
    """短链逐跳校验（A8）：手工跟重定向，每跳先验 host 再请求下一跳，
    中间跳不落到内网/任意主机。非短链返回 None 走上游 get_raw_url。"""
    host = (urlsplit(url).hostname or "").lower()
    if host not in _SHORT_HOSTS:
        return None
    import httpx

    current = url
    try:
        client_ctx = httpx.AsyncClient(proxy=proxy, follow_redirects=False, timeout=20)
    except Exception:
        return None
    async with client_ctx as client:
        for _ in range(6):
            if not _parser_host_allowed(parser_cls, current):
                raise ParseError("链接无效: 重定向到不支持的主机")
            headers = {"User-Agent": "Mozilla/5.0"}
            # 已验 host 在平台白名单内才带 cookie（小红书短链展开
            # 不带 cookie 会跳登录页）；短链域名本身不带。
            if cookie and (urlsplit(current).hostname or "").lower() not in _SHORT_HOSTS:
                if isinstance(cookie, dict):
                    headers["Cookie"] = "; ".join(f"{k}={v}" for k, v in cookie.items())
                elif isinstance(cookie, str) and "=" in cookie:
                    headers["Cookie"] = cookie
            try:
                resp = await client.get(current, headers=headers)
            except Exception:
                return None  # 逐跳解析失败回退上游 get_raw_url
            location = resp.headers.get("location")
            if resp.status_code not in (301, 302, 303, 307, 308) or not location:
                return _unwrap_login_redirect(current)
            current = urljoin(current, location)
    raise ParseError("链接无效: 重定向次数过多")


class ForkParseHub(ParseHub):
    """优先选用项目自有解析器的 ParseHub，其他平台与上游行为一致。

    修 bug 的三个解析器不注册进 parsehub 的全局 registry（见各类的
    register=False），这样 ParseHub().get_platforms() 不会把同一平台列
    两遍；Pixiv 无上游同平台解析器，正常注册。这里显式优先选择项目
    自有解析器，再回落到上游；命中时上游同平台解析器不会被调用。
    每个候选都必须同时过上游 ``__match__`` 与主机白名单。
    """

    def _select_parser(self, url: str) -> type[BaseParser] | None:
        url = _normalize_url(url)
        for parser in (*_FORK_PARSERS, *self.parsers):
            if parser.match(url) and _parser_host_allowed(parser, url):
                return cast(type[BaseParser], parser)
        return None

    async def parse(
        self, url: str, *, proxy: str | None = None, cookie: str | dict | None = None
    ) -> AnyParseResult:
        parser_cls = self.get_parser(url)
        if not parser_cls:
            raise UnknownPlatform(redact_text(url))
        # 先不带 cookie 解析短链重定向，校验最终 host 后才注入 cookie：
        # 短链若被劫持/开放重定向到任意主机，平台 cookie 不会跟过去。
        url = _normalize_url(url)
        parser = parser_cls(proxy=proxy)
        try:
            raw_url = await _resolve_short_link(parser_cls, url, proxy, cookie)
            if raw_url is None:
                raw_url = await parser.get_raw_url(url, clean_all=False)
            raw_url = _unwrap_login_redirect(raw_url)
            if not _parser_host_allowed(parser_cls, raw_url):
                raise ParseError("链接无效: 重定向到不支持的主机")
            parser.cookie = SecretCookie(cookie)
            return await parser.parse(raw_url)
        except ParseError:
            raise
        except Exception as e:
            raise ParseError(redact_text(str(e)) or type(e).__name__) from e

    async def get_raw_url(self, url: str, proxy: str | None = None, clean_all: bool = True) -> str:
        parser_cls = self.get_parser(url)
        if not parser_cls:
            raise UnknownPlatform(redact_text(url))
        url = _normalize_url(url)
        try:
            raw_url = await _resolve_short_link(parser_cls, url, proxy)
            if raw_url is None:
                raw_url = await parser_cls(proxy=proxy).get_raw_url(url, clean_all=clean_all)
        except ParseError:
            raise
        except Exception as e:
            raise ParseError(redact_text(str(e)) or type(e).__name__) from e
        if not _parser_host_allowed(parser_cls, raw_url):
            raise ParseError("链接无效: 重定向到不支持的主机")
        return str(raw_url)
