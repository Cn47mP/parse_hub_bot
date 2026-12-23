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
from parsehub.errors import ParseError
from parsehub.parsers.parser.weixin import WXParser
from parsehub.provider_api.weixin import WX, WXItemShowType, _load_payload
from parsehub.types import AnyParseResult, ImageParseResult
from parsehub.utils.helpers import UA


def collect_photos_original(data: dict[str, Any]) -> list[str]:
    """图文消息图片地址：原图 > 无水印压缩图，不取带水印版。"""
    entries = data.get("picture_page_info_list") or []
    urls = []
    for e in entries:
        if not isinstance(e, dict):
            continue
        url = (e.get("original_info") or {}).get("cdn_url") or e.get("cdn_url")
        if url:
            urls.append(unescape(url))
    return urls


class ForkWeixinParser(WXParser, register=False):
    """register=False：不进 parsehub 全局 registry，由 ForkParseHub 显式优先选用。"""

    async def _do_parse(self, raw_url: str) -> AnyParseResult:
        async with httpx.AsyncClient(proxy=self.proxy) as client:
            response = await client.get(raw_url, headers={"User-Agent": UA})
        # 不用 raise_for_status：其异常文本带完整 URL（含 __biz/sn/chksm
        # 等查询串），会进日志与用户可见的错误消息。
        if response.status_code >= 400:
            raise ParseError(f"微信页面请求失败: HTTP {response.status_code}")
        data = _load_payload(response.text)
        if int(data.get("item_show_type") or -1) == WXItemShowType.IMAGE:
            wx = WX._parse_data(response.text)
            return ImageParseResult(
                title=wx.title,
                photo=self._refs(collect_photos_original(data)),
                content=wx.text_content,
            )
        return await super()._do_parse(raw_url)
