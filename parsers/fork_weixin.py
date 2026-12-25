"""项目自有的微信解析器（永久实现，不是临时补丁）。

上游 parsehub 的 _collect_photos 优先取 watermark_info.cdn_url，
那是带水印版（注释误写为"原始图"），导致图文消息每张图都带
水印（用户 2026-12-18 反馈，生产实测：cdn_url 无水印约
0.55MB、watermark_info 带水印、original_info 原图 31.8MB）。

fork 取图顺序（用户选原图优先）：original_info.cdn_url（原图，
需 html.unescape，&amp; 不还原会 400）> cdn_url（无水印压缩图），
永不取 watermark_info。普通模式走 Telegram 图片通道会压到
2560 长边，/raw 发文件则保留原图。

只改 IMAGE（图文）形态的取图；ARTICLE/TEXT 沿用上游 WX.parse。
"""

from __future__ import annotations

from html import unescape
from typing import Any

import httpx
from parsehub.errors import ContentUnavailableError, ParseError, UnsupportedError
from parsehub.parsers.parser.weixin import WXParser
from parsehub.provider_api.weixin import WX, WXItemShowType, _load_payload
from parsehub.types import AnyParseResult, ImageParseResult, ImageRef, RichTextParseResult
from parsehub.utils.helpers import UA

from utils.url_safety import safe_media_ext, sanitize_ext

from .hosts import host_allowed

_ALLOWED_EXTS = ("jpg", "jpeg", "png", "gif", "webp", "heic", "heif", "avif", "bmp", "tiff")


def collect_photos_original(data: dict[str, Any]) -> list[str]:
    """图文消息图片地址：原图 > 无水印压缩图，不取带水印版。"""
    entries = data.get("picture_page_info_list") or []
    urls = []
    for e in entries:
        if not isinstance(e, dict):
            continue
        original = e.get("original_info")
        url = (original.get("cdn_url") if isinstance(original, dict) else None) or e.get("cdn_url")
        if isinstance(url, str) and url:
            urls.append(unescape(url))
    return urls


# 微信验证/风控页标记：命中算可重试（出口恢复后能过），与真删除
# 的空正文永久失败区分（审查复核 E4）。
_VERIFY_MARKERS = (
    "环境异常",
    "完成验证后即可继续访问",
    "请输入验证码",
    "安全验证",
    "访问过于频繁",
    "wappoc_appmsgcaptcha",
)


def _is_verify_page(html: str) -> bool:
    return any(marker in html for marker in _VERIFY_MARKERS)


class ForkWeixinParser(WXParser, register=False):
    """register=False：不进 parsehub 全局 registry，由 ForkParseHub 显式优先选用。"""

    @staticmethod
    def _refs(urls: list[str]) -> list[ImageRef]:
        """ext 白名单：wx_fmt 原样进文件名有路径穿越面（批次 E #17）；
        wx_fmt 合法时用它，否则按 URL path 后缀，再不行 jpg。"""
        refs = []
        for url in urls:
            fmt = url.partition("wx_fmt=")[2].partition("&")[0]
            ext = sanitize_ext(fmt, allowed=_ALLOWED_EXTS, default="") or safe_media_ext(
                url, allowed=_ALLOWED_EXTS
            )
            refs.append(ImageRef(url=url, ext=ext))
        return refs

    async def _fetch_html(self, raw_url: str) -> str:
        """单次抓取（批次 E #11）：此前先抓判类型、非图文再 super()
        重抓一遍；且无 timeout（httpx 默认 5s）、不跟重定向。
        手工逐跳跟重定向并校验 host 落在微信域名内。"""
        from urllib.parse import urljoin

        url = raw_url
        async with httpx.AsyncClient(proxy=self.proxy, follow_redirects=False, timeout=30) as client:
            for _ in range(6):
                if not host_allowed("weixin", url):
                    raise ParseError("链接无效: 重定向到不支持的主机")
                response = await client.get(url, headers={"User-Agent": UA})
                location = response.headers.get("location")
                if response.status_code not in (301, 302, 303, 307, 308) or not location:
                    break
                url = urljoin(url, location)
            else:
                raise ParseError("微信页面请求失败: 重定向次数过多")
        # 不用 raise_for_status：其异常文本带完整 URL（含 __biz/sn/chksm
        # 等查询串），会进日志与用户可见的错误消息。
        if response.status_code >= 400:
            # 404/410 作品不存在、403 登录/风控门禁：分类供上层判永久
            if response.status_code in (404, 410):
                raise ContentUnavailableError(f"微信页面请求失败: HTTP {response.status_code}")
            raise ParseError(f"微信页面请求失败: HTTP {response.status_code}")
        return response.text

    async def _do_parse(self, raw_url: str) -> AnyParseResult:
        html = await self._fetch_html(raw_url)
        if _is_verify_page(html):
            raise ParseError("微信页面触发验证（环境异常），稍后重试")
        data = _load_payload(html)
        raw_type = data.get("item_show_type")
        try:
            item_show_type = WXItemShowType(int(raw_type))  # type: ignore[arg-type]
        except (TypeError, ValueError) as e:
            raise UnsupportedError(f"内容类型: {raw_type!r}") from e
        if item_show_type == WXItemShowType.IMAGE:
            wx = WX._parse_data(html)
            photos = collect_photos_original(data)
            if not photos:
                # 只有水印图/无图：不用水印版是对的，但要明确报错，
                # 不能空媒体假成功（批次 E #8）。
                raise ContentUnavailableError("微信图文没有可下载的原图")
            return ImageParseResult(
                title=wx.title,
                photo=self._refs(photos),
                content=wx.text_content,
            )
        # ARTICLE/TEXT 用同一份 html 分发，不再 super() 重抓
        wx = WX._parse_data(html)
        if wx.item_show_type == WXItemShowType.ARTICLE:
            if not (wx.markdown_content or "").strip() and not wx.imgs:
                # 被删/违规/验证页形态：空正文不能假成功写缓存
                raise ContentUnavailableError("微信文章正文为空")
            return RichTextParseResult(
                title=wx.title,
                media=self._refs(wx.imgs),
                markdown_content=wx.markdown_content,
            )
        if not (wx.text_content or "").strip() and not wx.photos:
            raise ContentUnavailableError("微信文本正文为空")
        return ImageParseResult(
            title=wx.title,
            photo=self._refs(wx.photos),
            content=wx.text_content,
        )
