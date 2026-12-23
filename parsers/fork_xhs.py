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
from urllib.parse import parse_qsl, quote, urljoin, urlsplit, urlunsplit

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
    """带轮播原图列表的视频结果（imageList >= 2 时才用这个子类）。"""

    def __init__(
        self,
        title: str = "",
        video: str | VideoRef | None = None,
        content: str = "",
        slideshow_image_urls: list[str] | None = None,
    ) -> None:
        super().__init__(title=title, video=video, content=content)
        self.slideshow_image_urls: list[str] = slideshow_image_urls or []


def _clean_js_literal(text: str) -> str:
    """字符串外清理 undefined/new Set([...])，不改字符串内容。

    此前全局正则替换会把正文里的 "undefined"/"new Set([..])"
    一起改掉（批次 E #9）。
    """
    out: list[str] = []
    i, n = 0, len(text)
    in_string = False
    while i < n:
        ch = text[i]
        if in_string:
            out.append(ch)
            if ch == "\\" and i + 1 < n:
                out.append(text[i + 1])
                i += 2
                continue
            if ch == '"':
                in_string = False
            i += 1
            continue
        if ch == '"':
            in_string = True
            out.append(ch)
            i += 1
            continue
        if text.startswith("undefined", i) and not (
            (i > 0 and (text[i - 1].isalnum() or text[i - 1] in "_$"))
            or (i + 9 < n and (text[i + 9].isalnum() or text[i + 9] in "_$"))
        ):
            out.append("null")
            i += 9
            continue
        if text.startswith("new Set(", i):
            # 找到匹配的 )（计括号深度、跳过字符串）
            depth, j, inner_string = 0, i + 7, False
            while j < n:
                c = text[j]
                if inner_string:
                    if c == "\\":
                        j += 1
                    elif c == '"':
                        inner_string = False
                elif c == '"':
                    inner_string = True
                elif c in "([{":
                    depth += 1
                elif c in ")]}":
                    depth -= 1
                    if depth == 0:
                        break
                j += 1
            if j < n and depth == 0:
                out.append(_clean_js_literal(text[i + 8 : j]))
                i = j + 1
                continue
        out.append(ch)
        i += 1
    return "".join(out)


def extract_initial_state(html: str) -> dict[str, Any]:
    """从页面 HTML 提取 window.__INITIAL_STATE__ 的 JSON 对象。"""
    match = _INITIAL_STATE_RE.search(html)
    if not match:
        raise ValueError("页面无 __INITIAL_STATE__")
    text = _clean_js_literal(match.group(1).strip())
    data, _ = json.JSONDecoder().raw_decode(text)
    if not isinstance(data, dict):
        raise ValueError("__INITIAL_STATE__ 不是对象")
    return data


def _note_id_from_url(url: str) -> str | None:
    match = re.search(r"/(?:explore|discovery/item)/([A-Za-z0-9]+)", urlsplit(url).path)
    return match.group(1) if match else None


def _note_from_data(
    data: dict[str, Any], note_id: str | None = None
) -> dict[str, Any] | None:
    """按 URL note id 取笔记并核对身份，不拿 firstNoteId 错位附图。"""
    if not isinstance(data, dict):
        return None
    h5_data = data.get("noteData")
    if isinstance(h5_data, dict):
        inner = h5_data.get("data")
        note = inner.get("noteData") if isinstance(inner, dict) else None
        if isinstance(note, dict):
            found_id = note.get("noteId") or note.get("id")
            if note_id and found_id and str(found_id) != note_id:
                return None
            return note
        return None
    pc_data = data.get("note")
    if not isinstance(pc_data, dict):
        return None
    detail_map = pc_data.get("noteDetailMap")
    if not isinstance(detail_map, dict):
        return None
    key = note_id or pc_data.get("firstNoteId")
    entry = detail_map.get(key) if isinstance(key, str) else None
    note = entry.get("note") if isinstance(entry, dict) else None
    return note if isinstance(note, dict) else None


def raw_image_url(image_url: str) -> str:
    """由带处理参数的图片 URL 拼无水印原图 URL。

    trace hex 大小写不敏感；签名 query 保留（丢弃会 403），
    imageView2 format 按原后缀而非强制 jpg（批次 E #9）。
    """
    parts = urlsplit(image_url)
    path = parts.path.split("!", 1)[0]
    match = re.search(r"/[0-9a-fA-F]{32}/(.+)", path)
    trace_id = match.group(1) if match else path.lstrip("/")
    suffix = trace_id.rsplit(".", 1)[-1].lower() if "." in trace_id else ""
    fmt = suffix if suffix in ("jpg", "jpeg", "png", "webp", "heic", "avif") else "jpg"
    params = [
        (k, v)
        for k, v in parse_qsl(parts.query, keep_blank_values=True)
        if not k.startswith("imageView2")
    ]
    query = "&".join(f"{quote(k, safe='/')}={quote(v, safe='')}" for k, v in params)
    query = f"{query}&imageView2/format/{fmt}" if query else f"imageView2/format/{fmt}"
    return urlunsplit(("https", "sns-img-hw.xhscdn.com", f"/{trace_id}", query, ""))


def slideshow_urls_from_note(note: dict[str, Any] | None) -> list[str]:
    if not isinstance(note, dict):
        return []
    urls: list[str] = []
    images = note.get("imageList")
    for image in images if isinstance(images, list) else []:
        if not isinstance(image, dict):
            continue
        url = image.get("urlDefault") or image.get("url")
        if isinstance(url, str) and url:
            raw = raw_image_url(url)
            if raw not in urls:
                urls.append(raw)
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
            # >=2 即轮播：普通视频笔记 imageList 只有 1 张封面，
            # 2 张起是轮播原图（审查残余 2026-12-23，原 >=3 把
            # 2 图轮播挡在原图路径外、降级拆帧丢图）。
            if len(urls) >= 2:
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
        """三阶段抓 imageList：配置 cookie → 游客 session → 移动端。

        与上游 _do_parse 的 fallback 阶段一致；此前只用配置 cookie
        重抓，上游靠游客/移动端成功时轮播必降级拆帧（批次 E #9）。
        """
        from parsehub.provider_api.xhs import MOBILE_HEADERS, XHSAPI

        stages: list[tuple[dict[str, str], dict[str, str] | None]] = []
        if cookie := self.cookie.get_value():
            stages.append((_PC_HEADERS, cookie))
        stages.append((_PC_HEADERS, None))  # 游客 session 占位，抓前现取
        stages.append((dict(MOBILE_HEADERS), None))
        last_error: Exception | None = None
        for index, (headers, cookie) in enumerate(stages):
            try:
                if index == (1 if self.cookie.get_value() else 0) and cookie is None:
                    cookie = await XHSAPI(proxy=self.proxy).new_session()
                return await self._fetch_slideshow_once(raw_url, headers, cookie)
            except Exception as e:  # noqa: BLE001 - 逐阶段回退
                last_error = e
                logger.debug(f"轮播 imageList 阶段{index}失败: {type(e).__name__}")
        if last_error is not None:
            raise last_error
        return []

    async def _fetch_slideshow_once(
        self, raw_url: str, headers: dict[str, str], cookie: dict[str, str] | None
    ) -> list[str]:
        url = raw_url
        async with httpx.AsyncClient(
            proxy=self.proxy, cookies=cookie, follow_redirects=False, timeout=30
        ) as client:
            for _ in range(6):
                if not host_allowed("xhs", url):
                    raise ValueError("页面被拦截: 重定向到不支持的主机")
                response = await client.get(url, headers=headers)
                location = response.headers.get("location")
                if response.status_code not in (301, 302, 303, 307, 308) or not location:
                    break
                url = urljoin(url, location)
            else:
                raise ValueError("页面被拦截: 重定向次数过多")
        final_path = urlsplit(str(response.url)).path
        segments = [s for s in final_path.split("/") if s]
        if "login" in segments or "website-login" in segments or "404" in segments:
            raise ValueError(f"页面被拦截: {final_path}")
        note_id = _note_id_from_url(str(response.url)) or _note_id_from_url(raw_url)
        note = _note_from_data(extract_initial_state(response.text), note_id)
        if note is None:
            raise ValueError("页面无目标笔记")
        return slideshow_urls_from_note(note)
