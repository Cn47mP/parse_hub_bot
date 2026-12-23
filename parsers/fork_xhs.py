"""项目自有的小红书解析器（永久实现，不是临时补丁）。

上游 XHSParser 对视频笔记只返回视频流，丢弃 imageList。轮播视频
笔记（图片做成低帧率视频上传）的 imageList 是原图列表，拆帧会
丢图且质量差（2026-12-18 实测：imageList 15 张，拆帧去重剩
13 张）。fork 在视频结果上附带 slideshow_image_urls，流水线在
「轮播视频保留音乐」关闭时改走图片发送；开启时仍走视频补帧。

imageList 提取是项目自有实现（httpx 抓页 + 解析
window.__INITIAL_STATE__），不调用上游 name-mangled 私有方法，
上游改名不会静默坏掉（审计第四批 #23）。结果用子类
ForkXhsVideoParseResult 承载正式字段，不再动态挂属性（#27）。
"""

from __future__ import annotations

import json
import re
from typing import Any
from urllib.parse import urljoin, urlsplit

import httpx
from parsehub.parsers.parser.xhs import XHSParser
from parsehub.types import AnyParseResult, VideoParseResult, VideoRef

from log import logger, redact_text

from .hosts import host_allowed

logger = logger.bind(name="ForkXhs")

_PC_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/144.0.0.0 Safari/537.36"
    ),
    "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}

_INITIAL_STATE_RE = re.compile(r"window\.__INITIAL_STATE__\s*=\s*(\{.*)", re.DOTALL)


class ForkXhsVideoParseResult(VideoParseResult):
    """带轮播原图列表的视频结果（imageList >= 3 时才用这个子类）。"""

    def __init__(
        self,
        title: str = "",
        video: str | VideoRef | None = None,
        content: str = "",
        slideshow_image_urls: list[str] | None = None,
    ) -> None:
        super().__init__(title=title, video=video, content=content)
        self.slideshow_image_urls: list[str] = slideshow_image_urls or []


def extract_initial_state(html: str) -> dict[str, Any]:
    """从页面 HTML 提取 window.__INITIAL_STATE__ 的 JSON 对象。"""
    match = _INITIAL_STATE_RE.search(html)
    if not match:
        raise ValueError("页面无 __INITIAL_STATE__")
    text = match.group(1).strip()
    # script 块之后可能跟 </script> 等尾巴；用 raw_decode 只取第一个 JSON 对象
    text = re.sub(r"\bundefined\b", "null", text)
    text = re.sub(r"new Set\((\[[^\]]*\])\)", r"\1", text)
    data, _ = json.JSONDecoder().raw_decode(text)
    if not isinstance(data, dict):
        raise ValueError("__INITIAL_STATE__ 不是对象")
    return data


def _note_from_data(data: dict[str, Any]) -> dict[str, Any] | None:
    if h5_data := data.get("noteData"):
        return (h5_data.get("data") or {}).get("noteData")
    pc_data = data.get("note") or {}
    detail_map = pc_data.get("noteDetailMap") or {}
    return (detail_map.get(pc_data.get("firstNoteId")) or {}).get("note")


def raw_image_url(image_url: str) -> str:
    """由带处理参数的图片 URL 拼无水印原图 URL（项目自有实现）。"""
    path = urlsplit(image_url).path.split("!", 1)[0]
    match = re.search(r"/[a-f0-9]{32}/(.+)", path)
    trace_id = match.group(1) if match else path.lstrip("/")
    return f"https://sns-img-hw.xhscdn.com/{trace_id}?imageView2/format/jpg"


def slideshow_urls_from_note(note: dict[str, Any] | None) -> list[str]:
    if not note:
        return []
    urls = []
    for image in note.get("imageList") or []:
        if not isinstance(image, dict):
            continue
        url = image.get("urlDefault") or image.get("url")
        if url:
            urls.append(raw_image_url(url))
    return urls


class ForkXhsParser(XHSParser, register=False):
    """register=False：不进 parsehub 全局 registry，由 ForkParseHub 显式优先选用。"""

    async def _do_parse(self, raw_url: str) -> AnyParseResult:
        result = await super()._do_parse(raw_url)
        if isinstance(result, VideoParseResult):
            try:
                urls = await self._slideshow_image_urls(raw_url)
            except Exception as e:
                # 提取失败只降级为普通视频（拆帧路径），但要留痕可排查
                logger.warning(f"轮播 imageList 提取失败，降级普通视频: {type(e).__name__}: {redact_text(str(e))}")
                urls = []
            if len(urls) >= 3:
                converted = ForkXhsVideoParseResult(
                    title=result.title,
                    video=result.media,
                    content=result.content,
                    slideshow_image_urls=urls,
                )
                converted.raw_url = result.raw_url
                converted.platform = result.platform
                return converted
        return result

    async def _slideshow_image_urls(self, raw_url: str) -> list[str]:
        cookie = self.cookie.get_value()
        # 手工跟重定向并逐跳校验 host：带 cookie 的请求不能被
        # 开放重定向带到任意主机（httpx 的无域 cookie 会跟过去）。
        url = raw_url
        async with httpx.AsyncClient(
            proxy=self.proxy, cookies=cookie, follow_redirects=False, timeout=30
        ) as client:
            for _ in range(6):
                if not host_allowed("xhs", url):
                    raise ValueError("页面被拦截: 重定向到不支持的主机")
                response = await client.get(url, headers=_PC_HEADERS)
                location = response.headers.get("location")
                if response.status_code not in (301, 302, 303, 307, 308) or not location:
                    break
                url = urljoin(url, location)
            else:
                raise ValueError("页面被拦截: 重定向次数过多")
        final_url = str(response.url)
        if "/login" in final_url or "/404" in final_url:
            raise ValueError(f"页面被拦截: {urlsplit(final_url).path}")
        note = _note_from_data(extract_initial_state(response.text))
        return slideshow_urls_from_note(note)
