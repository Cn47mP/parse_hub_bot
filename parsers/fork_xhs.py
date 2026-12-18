"""项目自有的小红书解析器（永久实现，不是临时补丁）。

上游 XHSParser 对视频笔记只返回视频流，丢弃 imageList。轮播视频
笔记（图片做成低帧率视频上传）的 imageList 是原图列表，拆帧会
丢图且质量差（2026-12-18 实测：imageList 15 张，拆帧去重剩
13 张）。fork 在视频结果上附带 slideshow_image_urls，流水线在
「轮播视频保留音乐」关闭时改走图片发送；开启时仍走视频补帧。
"""

from __future__ import annotations

from typing import Any

from parsehub.parsers.parser.xhs import XHSParser
from parsehub.provider_api.xhs import PC_HEADERS, XHSAPI
from parsehub.types import AnyParseResult, VideoParseResult


def _note_from_data(data: dict[str, Any]) -> dict[str, Any] | None:
    if h5_data := data.get("noteData"):
        return (h5_data.get("data") or {}).get("noteData")
    pc_data = data.get("note") or {}
    detail_map = pc_data.get("noteDetailMap") or {}
    return (detail_map.get(pc_data.get("firstNoteId")) or {}).get("note")


class ForkXhsParser(XHSParser, register=False):
    """register=False：不进 parsehub 全局 registry，由 ForkParseHub 显式优先选用。"""

    async def _do_parse(self, raw_url: str) -> AnyParseResult:
        result = await super()._do_parse(raw_url)
        if isinstance(result, VideoParseResult):
            try:
                urls = await self._slideshow_image_urls(raw_url)
            except Exception:
                urls = []
            if len(urls) >= 3:
                result.slideshow_image_urls = urls  # type: ignore[attr-defined]
        return result

    async def _slideshow_image_urls(self, raw_url: str) -> list[str]:
        api = XHSAPI(proxy=self.proxy)
        cookie = self.cookie.get_value()
        html = await api._XHSAPI__fetch_html(raw_url, PC_HEADERS, cookie)  # type: ignore[attr-defined]
        note = _note_from_data(await api._XHSAPI__extract_data(html))  # type: ignore[attr-defined]
        if not note:
            return []
        urls = []
        for image in note.get("imageList") or []:
            if not isinstance(image, dict):
                continue
            url = image.get("urlDefault") or image.get("url")
            if url:
                urls.append(api.get_raw_image_url(url))
        return urls
