"""parsehub B 站解析风控修复与短链文案剥离修复。

1. parsehub 2.3.17 / 2.4.x 的 BiliAPI.get_video_info 请求
   https://api.bilibili.com/x/web-interface/view/detail 时未带 buvid3 cookie,
   B 站对无匿名指纹的请求返回 HTTP 412 (安全风控), 导致 API 与 yt-dlp 两条回退全失败。
   参考 telegram-bili-feed-helper (simonsmh) 的做法: 请求前现取一枚匿名 buvid3/buvid4
   指纹并随请求带上, 即可正常通过。

2. parsehub.utils.helpers.match_url 使用 URLExtract 提取链接时,
   若分享文本形如 "https://b23.tv/Q3UlTZ3【视频标题】" (链接与中文/全角符号无空格粘连),
   URLExtract 会将后缀中文一并视为 IRI 路径, 导致 b23.tv 返回 HTTP 200 的 -404 JSON,
   进而被 yt-dlp 下载为 43 字节的 .unknown_video 并在媒体处理阶段抛
   ValueError: Unsupported media type: .../*.unknown_video。
   在此将非 ASCII 可见字符 ([^\x21-\x7e]+) 统一视作分隔空白, 从根源剥离粘连文案。
"""

from __future__ import annotations

import re
from typing import Any

import parsehub.parsers.base.base as _base_mod
import parsehub.utils.helpers as _helpers_mod
from log import logger
from parsehub.provider_api.bilibili import BiliAPI

logger = logger.bind(name="BiliPatch")

_patched = False
_NON_ASCII_URL_CHARS = re.compile(r"[^!-~]+")
_HTTP_PROTO = re.compile(r"(https?://)")


def _match_url_ascii(text: str) -> str:
    """从文本中提取纯 ASCII URL, 自动剥离粘连的中文/全角标点。"""
    if not text:
        return ""
    cleaned = _NON_ASCII_URL_CHARS.sub(" ", text)
    cleaned = _HTTP_PROTO.sub(r" \g<1>", cleaned)
    urls = _helpers_mod._url_extractor.find_urls(cleaned, only_unique=True)
    return urls[0] if urls else ""


async def _get_video_info_with_buvid(self: BiliAPI, url: str) -> dict[str, Any]:
    """带 buvid3/buvid4 指纹请求视频详情, 绕过 B 站 412 风控。"""
    bvid = self.get_bvid(url)
    if not bvid:
        raise ValueError(f"Invalid url: {url}")

    b3, b4 = await self.get_buvid()
    response = await self._get_client().get(
        "https://api.bilibili.com/x/web-interface/view/detail",
        params={"bvid": bvid},
        cookies={"buvid3": b3, "buvid4": b4},
    )
    if response.status_code == 412:
        raise Exception("由于触发哔哩哔哩安全风控策略，该次访问请求被拒绝。")
    response.raise_for_status()
    return response.json()


def apply() -> None:
    """幂等: 给 BiliAPI.get_video_info 注入 buvid3 指纹, 并修复 match_url 中文粘连。"""
    global _patched
    if _patched:
        return
    BiliAPI.get_video_info = _get_video_info_with_buvid  # type: ignore[method-assign]
    _helpers_mod.match_url = _match_url_ascii
    _base_mod.match_url = _match_url_ascii
    _patched = True
    logger.info("已启用 B 站解析风控修复与 match_url 中文粘连剥离补丁")
