"""下载 URL 的 SSRF 基础校验与扩展名白名单（审查批次 E #17/#19）。

平台 API 返回的媒体 URL 多数可信，但文章正文等作者可控内容能把
任意 http(s) 地址塞进 ImageRef；下载入口统一拦截私网/回环/
链路本地/保留地址字面量与本地域名，避免 bot 去请求内网服务。

边界说明：这里不做 DNS 解析校验（CDN 域名多、解析结果随线路
变化，逐 URL 解析既慢又可能误杀），域名指向内网的 DNS rebinding
不在本层防护内；重定向后复查由能手工跟跳的下载路径负责。
"""

from __future__ import annotations

import ipaddress
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from urllib.parse import urljoin, urlsplit

_LOCAL_SUFFIXES = (".local", ".internal", ".lan", ".home", ".intranet", ".corp")
_EXT_RE = re.compile(r"^[a-z0-9]{1,10}$")


def is_public_http_url(url: object) -> bool:
    """URL 是否为可下载的公网 http(s) 地址。"""
    if not isinstance(url, str) or not url.strip():
        return False
    try:
        parts = urlsplit(url.strip())
        port = parts.port
    except ValueError:
        return False
    if parts.scheme.lower() not in ("http", "https"):
        return False
    if parts.username or parts.password:
        return False
    if port is not None and port not in (80, 443):
        return False
    host = (parts.hostname or "").lower().rstrip(".")
    if not host or host == "localhost" or host.endswith(_LOCAL_SUFFIXES):
        return False
    try:
        addr = ipaddress.ip_address(host)
    except ValueError:
        return True  # 普通域名
    return addr.is_global and not (
        addr.is_private
        or addr.is_loopback
        or addr.is_link_local
        or addr.is_multicast
        or addr.is_reserved
        or addr.is_unspecified
    )


def sanitize_ref_urls(ref: Any) -> bool:
    """过滤式 SSRF 清洗单个媒体 ref（审查复核 E1）。

    主 URL（url/video_url/dash_audio_url）不合规时先看对应备用列表，
    有合规备用就提升为该主 URL；无可救才返回 False 由调用方硬拦截。
    备用列表只保留合规项；封面不合规只丢封面，不拖死媒体本体。
    """
    for primary_attr, backup_attr in (
        ("url", "backup_urls"),
        ("video_url", "backup_urls"),
        ("dash_audio_url", "dash_audio_backup_urls"),
    ):
        primary = getattr(ref, primary_attr, None)
        if not primary:
            continue
        backups = list(getattr(ref, backup_attr, None) or [])
        safe_backups = [u for u in backups if is_public_http_url(str(u))]
        if is_public_http_url(str(primary)):
            if hasattr(ref, backup_attr):
                setattr(ref, backup_attr, safe_backups)
            continue
        if not safe_backups:
            return False
        setattr(ref, primary_attr, safe_backups[0])
        if hasattr(ref, backup_attr):
            setattr(ref, backup_attr, safe_backups[1:])
    thumb = getattr(ref, "thumb_url", None)
    if thumb and not is_public_http_url(str(thumb)):
        ref.thumb_url = None
    return True


def assert_public_http_url(url: object) -> str:
    if not is_public_http_url(url):
        host = ""
        if isinstance(url, str):
            try:
                host = urlsplit(url).hostname or ""
            except ValueError:
                host = ""
        raise ValueError(f"下载地址不安全（非公网 http(s)）: host={host or '-'}")
    return str(url)


def host_matches_suffixes(url: object, suffixes: tuple[str, ...]) -> bool:
    if not isinstance(url, str):
        return False
    try:
        host = (urlsplit(url).hostname or "").lower().rstrip(".")
    except ValueError:
        return False
    normalized = [s.lstrip(".").lower() for s in suffixes]
    return any(host == s or host.endswith(f".{s}") for s in normalized)


def safe_media_ext(
    url: object,
    *,
    allowed: tuple[str, ...] = (
        "jpg",
        "jpeg",
        "png",
        "gif",
        "webp",
        "heic",
        "heif",
        "avif",
        "bmp",
        "tiff",
        "mp4",
        "mov",
    ),
    default: str = "jpg",
) -> str:
    """按 URL path 后缀定扩展名，白名单外回退 default。

    只看 path、不看 query（``a.heic?fmt=.jpeg`` 不误判），且后缀
    必须整体匹配，``wx_fmt=../../evil`` 这类值进不了文件名。
    """
    if not isinstance(url, str):
        return default
    path = urlsplit(url).path.lower()
    suffix = path.rsplit(".", 1)[-1] if "." in path.rsplit("/", 1)[-1] else ""
    if suffix in allowed and _EXT_RE.match(suffix):
        return "jpg" if suffix == "jpeg" else suffix
    return default


def sanitize_ext(value: object, *, allowed: tuple[str, ...], default: str = "jpg") -> str:
    """清洗外部给的 ext 值（如 wx_fmt）：白名单外一律 default。"""
    if not isinstance(value, str):
        return default
    cleaned = value.strip().lower().lstrip(".")
    if cleaned in allowed and _EXT_RE.match(cleaned):
        return "jpg" if cleaned == "jpeg" else cleaned
    return default


@asynccontextmanager
async def stream_public_get(
    client: Any, url: str, *, headers: dict | None = None
) -> AsyncIterator[Any]:
    """手工跟重定向的流式 GET：每一跳都校验公网地址。

    httpx follow_redirects=True 会无校验跟到内网；下载入口统一
    走这里。上游 parsehub 下载器内部的重定向无法在此控制，
    入口预校验只能挡首跳（遗留风险，见批次 E 汇报）。
    """
    current = url
    if not hasattr(client, "build_request"):
        # 测试 fake client 只有 stream()：校验首跳后直接用
        assert_public_http_url(current)
        async with client.stream("GET", current) as response:
            yield response
        return
    for _ in range(6):
        assert_public_http_url(current)
        request = client.build_request("GET", current, headers=headers)
        response = await client.send(request, stream=True)
        location = response.headers.get("location")
        if response.status_code in (301, 302, 303, 307, 308) and location:
            await response.aclose()
            current = urljoin(current, location)
            continue
        try:
            yield response
        finally:
            await response.aclose()
        return
    raise ValueError("重定向次数过多")
