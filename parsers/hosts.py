"""平台合法域名表与 host 校验（安全审查批次 A）。

上游各平台 ``__match__`` 只看子串、点号多处未转义，仿冒域名
（``attacker.com/xiaohongshu.com/...``、``evilxiaohongshu.com``、
IP 字面量、query/fragment 藏域名）都能命中。路由与重定向校验
统一走这里：URL 的 hostname 必须落在平台合法域名内。
"""

from __future__ import annotations

import re
from urllib.parse import urlsplit

from parsehub.utils.helpers import match_url

# 平台 id -> 合法域名后缀（host == 后缀或 host 以 "."+后缀 结尾）。
# 逐项对照 parsehub 2.4.12 各解析器 __match__ 与短链/重定向形态枚举：
# 含子域（www/m/v/api 等）、短链域（b23.tv、xhslink、v.douyin、
# douc.cc、s.izuiyou、vt.tiktok 等）与重定向落点（iesdouyin、
# channels.weixin.qq.com、threads.net 等）。
PLATFORM_HOSTS: dict[str, tuple[str, ...]] = {
    "bangumi": ("bgm.tv", "bangumi.tv", "chii.in"),
    "bilibili": ("bilibili.com", "bilibili.tv", "b23.tv", "bili2233.cn"),
    "coolapk": ("coolapk.com",),
    "douban": ("douban.com", "douc.cc"),
    "douyin": ("douyin.com", "iesdouyin.com"),
    "tiktok": ("tiktok.com",),
    "toutiao": ("toutiao.com",),
    "medium": ("medium.com",),
    "facebook": ("facebook.com",),
    "instagram": ("instagram.com",),
    "jandan": ("jandan.net",),
    "kuaishou": ("kuaishou.com", "chenzhongtech.com"),
    "pipix": ("pipix.com",),
    "threads": ("threads.com", "threads.net"),
    "tieba": ("tieba.baidu.com",),
    "twitter": ("twitter.com", "x.com", "fixupx.com", "fxtwitter.com", "vxtwitter.com"),
    "weibo": ("weibo.com", "weibo.cn"),
    "weixin": ("weixin.qq.com",),
    "weixin_channels": ("weixin.qq.com",),
    "xhs": (
        "xiaohongshu.com",
        "xiaohongshu.cn",
        "xhslink.com",
        "xhslink.cn",
        "rednote.com",
        "rednote.cn",
    ),
    "xiaoheihe": ("xiaoheihe.cn",),
    "youtube": ("youtube.com", "youtu.be"),
    "zuiyou": ("xiaochuankeji.cn", "izuiyou.com"),
    "snapchat": ("snapchat.com",),
    "zhihu": ("zhihu.com",),
    "pixiv": ("pixiv.net",),
}

# 裸 BV 号（无链接）：上游 _is_bvid 对任何 bv 开头文本都认，这里收紧为
# BV + 至少 10 位字母数字（get_bvid 的提取下限），可带后续分享文案，
# 但文本里只要出现链接就按链接的 host 判断，不走裸 BV 特例。
_BARE_BVID_RE = re.compile(r"^BV[0-9A-Za-z]{10,}(?:\s.*)?$", re.DOTALL)


def _is_bare_bvid(text: str) -> bool:
    stripped = text.strip()
    return "://" not in stripped and bool(_BARE_BVID_RE.match(stripped))


def _url_host(url: str) -> str | None:
    """提取 URL 的 hostname；形态可疑（非 http(s)、带 userinfo、
    非标准端口、无 host）一律返回 None，调用方按不匹配处理。"""
    candidate = match_url(url) or url.strip()
    if "://" not in candidate:
        candidate = f"https://{candidate}"
    try:
        parts = urlsplit(candidate)
        port = parts.port
    except ValueError:
        return None
    if parts.scheme not in ("http", "https"):
        return None
    if parts.username or parts.password:
        return None
    if port is not None and port not in (80, 443):
        return None
    host = (parts.hostname or "").lower().rstrip(".")
    return host or None


def host_allowed(platform_id: str, url: str) -> bool:
    """URL 的 host 是否属于该平台（裸 BV 号对 bilibili 特例放行）。"""
    if platform_id == "bilibili" and _is_bare_bvid(url):
        return True
    suffixes = PLATFORM_HOSTS.get(platform_id)
    if not suffixes:
        return False
    host = _url_host(url)
    if not host:
        return False
    return any(host == suffix or host.endswith(f".{suffix}") for suffix in suffixes)


