"""项目自有的 Pixiv 解析器（上游 parsehub 没有 Pixiv，这是新增平台）。

做法：调 Pixiv 官方 ajax 接口拿作品信息与原图地址——
- GET /ajax/illust/{id}：标题、作者、页数、类型、xRestrict、原图 URL、标签；
- 多页作品再 GET /ajax/illust/{id}/pages 拿每页原图。
图片下载走结果类的 _do_download 注入 Referer + 专用代理。

为什么必须走代理：图片 CDN i.pximg.net 拒绝数据中心 IP 直连，
2026-12-12 在生产机（Hetzner，NAT64 出口）实测 TCP 连接全部超时，
而 www.pixiv.net 的 ajax 接口直连是通的。生产机装了 Cloudflare WARP
的 proxy 模式（本地 SOCKS5 127.0.0.1:40000，不接管全机流量），
经它下载原图实测成功；代理地址来自 .env 的 PIXIV_PROXY，
默认即本机 WARP，设为空串则直连。ajax 请求也统一走同一代理，
避免直连哪天也被拦时只坏一半。

R-18：ajax 接口对未登录请求不返回 R-18 作品。配了 .env 的
PIXIV_PHPSESSID（登录 cookie，值只放生产机 .env，绝不进代码/日志/
commit）后带上请求即可，前提是账号本身在 Pixiv 设置里开启了
R-18 显示；未配置时 R-18 作品会明确报错，不静默失败。

动图（ugoira，illustType=2）暂不支持，明确报错；以后要做是
/ajax/illust/{id}/ugoira_meta 拿帧包再拼 mp4 的事。

平台标识：上游 Platform 枚举没有 Pixiv，下游只用 .id /
.display_name / str()，这里用同名属性的项目自有对象（见
_PixivPlatform）。与另外三个 fork 解析器不同，本类正常注册进
parsehub registry（register=True）——上游没有同平台解析器，
不会重复列平台，注册后 /help 平台表、设置页、/admin 都能看到
Pixiv；ForkParseHub 仍显式优先选用它。
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx
from parsehub.errors import ParseError
from parsehub.parsers.base import BaseParser
from parsehub.types import DownloadResult, ImageParseResult, ImageRef, ProgressCallback
from parsehub.utils.helpers import UA

from log import logger

from ._guard import check_parsehub_version

logger = logger.bind(name="ForkPixiv")

check_parsehub_version()

_PIXIV_REFERER = "https://www.pixiv.net/"
_ILLUST_ID_PATH_RE = re.compile(r"/(?:artworks|i)/(\d+)")
# illustType: 0=插画 1=漫画 2=动图(ugoira)
_ILLUST_TYPE_UGOIRA = 2


class _PixivPlatform:
    """Pixiv 平台标识：与上游 Platform 枚举同名属性（id/display_name/str）。

    上游枚举没有 Pixiv 成员且运行时不可扩展；下游（filters、
    settings、admin、caption）只读 .id / .display_name / str()，
    不做 isinstance 或枚举构造，所以鸭子类型足够。
    """

    id = "pixiv"
    display_name = "Pixiv"

    def __str__(self) -> str:
        return self.display_name

    __repr__ = __str__

    def __eq__(self, other: object) -> bool:
        return getattr(other, "id", None) == self.id

    def __hash__(self) -> int:
        return hash(self.id)


PIXIV_PLATFORM = _PixivPlatform()


def _pixiv_phpsessid() -> str | None:
    """Pixiv 登录 PHPSESSID（只来自 .env 的 PIXIV_PHPSESSID），未配置返回 None。

    懒加载 core.bs：解析器模块本身不依赖 bot 配置就能 import。
    返回值只在内存里用，绝不写进日志、代码或 commit。
    """
    from core import bs

    secret = bs.pixiv_phpsessid
    value = secret.get_secret_value().strip() if secret else ""
    return value or None


def _pixiv_proxy() -> str | None:
    """Pixiv 专用代理（.env 的 PIXIV_PROXY，默认本机 WARP proxy）。

    懒加载 core.bs，理由同 _pixiv_phpsessid。PIXIV_PROXY= 空串
    在 config 层已转成 None，表示直连。
    """
    from core import bs

    return bs.pixiv_proxy


def _image_ext(url: str) -> str:
    """按原图 URL 后缀定 ext；认不出时回退 jpg。"""
    suffix = urlparse(url).path.rsplit(".", 1)[-1].lower()
    return suffix if suffix in ("jpg", "jpeg", "png", "gif", "webp") else "jpg"


class PixivImageParseResult(ImageParseResult):
    """Pixiv 图片结果：下载必须带 Referer 并走专用代理。

    pximg 不带 Referer 回 403，直连（数据中心 IP）连接超时；
    pipeline 传进来的 proxy 来自 platform_config（通常未配置），
    这里在它为空时回退到 PIXIV_PROXY 配置的 WARP 出口。
    """

    async def _do_download(
        self,
        *,
        output_dir: Path,
        callback: ProgressCallback | None = None,
        callback_args: tuple = (),
        callback_kwargs: dict | None = None,
        proxy: str | None = None,
        headers: dict | None = None,
        connections: int = 4,
        concurrency: int = 4,
    ) -> DownloadResult:
        merged_headers = {"Referer": _PIXIV_REFERER, "User-Agent": UA, **(headers or {})}
        return await super()._do_download(
            output_dir=output_dir,
            callback=callback,
            callback_args=callback_args,
            callback_kwargs=callback_kwargs,
            proxy=proxy or _pixiv_proxy(),
            headers=merged_headers,
            connections=connections,
            concurrency=concurrency,
        )


class ForkPixivParser(BaseParser):
    """Pixiv 作品解析器：插画/漫画原图，多页全发，R-18 需登录 cookie。"""

    __platform__ = PIXIV_PLATFORM  # type: ignore[assignment]
    __supported_type__ = ["插画", "漫画"]
    # artworks / i 短链（可带语言前缀 /en/ 等），以及旧版
    # member_illust.php?illust_id= 链接。
    __match__ = (
        r"https?://(?:www\.)?pixiv\.net/"
        r"(?:(?:[a-z]{2}/)?(?:artworks|i)/\d+|member_illust\.php\?[^#]*\billust_id=\d+)"
    )
    # 旧版链接的作品 id 在 query 里，清洗参数时必须保留。
    __reserved_parameters__ = ["illust_id"]

    @staticmethod
    def _extract_illust_id(raw_url: str) -> str | None:
        if m := _ILLUST_ID_PATH_RE.search(urlparse(raw_url).path):
            return m.group(1)
        values = parse_qs(urlparse(raw_url).query).get("illust_id") or []
        return values[0] if values and values[0].isdigit() else None

    async def _fetch_ajax(self, path: str) -> Any:
        """GET Pixiv ajax 接口，返回 body；接口报错转成可读的 ParseError。"""
        headers = {"User-Agent": UA, "Referer": _PIXIV_REFERER}
        cookies = {}
        if phpsessid := _pixiv_phpsessid():
            cookies["PHPSESSID"] = phpsessid
        # 解析阶段的代理：调用方（platform_config）给了就用它，
        # 否则用 PIXIV_PROXY 配置的 WARP 出口，与下载阶段一致。
        proxy = self.proxy or _pixiv_proxy()
        try:
            async with httpx.AsyncClient(proxy=proxy, timeout=30, headers=headers, cookies=cookies) as client:
                response = await client.get(f"https://www.pixiv.net{path}")
        except httpx.HTTPError as e:
            raise ParseError(f"Pixiv 接口请求失败: {e}") from e
        if response.status_code != 200:
            raise ParseError(f"Pixiv 接口返回 HTTP {response.status_code}")
        try:
            data = response.json()
        except ValueError as e:
            raise ParseError("Pixiv 接口返回的不是 JSON") from e
        if data.get("error"):
            message = str(data.get("message") or "").strip()
            raise ParseError(self._ajax_error_message(message))
        return data.get("body")

    def _ajax_error_message(self, message: str) -> str:
        """把 ajax 的 error message 翻成用户能照着做的话。"""
        # 未登录看 R-18 / 作品不存在或已删除时接口都回 error，
        # message 文案不稳定，按是否配了登录 cookie 给最可能的解释，
        # 并附上接口原文方便排查。
        if _pixiv_phpsessid():
            hint = "作品不存在/已删除，或账号未在 Pixiv 设置里开启 R-18 显示"
        else:
            hint = "作品不存在/已删除，或为 R-18 作品（未配置 Pixiv 登录 cookie）"
        return f"Pixiv 解析失败: {hint}" + (f"（{message}）" if message else "")

    async def _do_parse(self, raw_url: str) -> PixivImageParseResult:
        illust_id = self._extract_illust_id(raw_url)
        if not illust_id:
            raise ParseError(f"无法从链接提取 Pixiv 作品 id: {raw_url}")

        body = await self._fetch_ajax(f"/ajax/illust/{illust_id}")
        if not isinstance(body, dict):
            raise ParseError("Pixiv 接口返回数据异常")

        if body.get("illustType") == _ILLUST_TYPE_UGOIRA:
            raise ParseError("暂不支持 Pixiv 动图（ugoira）")

        page_count = int(body.get("pageCount") or 1)
        if page_count > 1:
            pages = await self._fetch_ajax(f"/ajax/illust/{illust_id}/pages")
            refs = [
                ImageRef(
                    url=page["urls"]["original"],
                    ext=_image_ext(page["urls"]["original"]),
                    width=int(page.get("width") or 0),
                    height=int(page.get("height") or 0),
                )
                for page in pages
                if isinstance(page, dict) and (page.get("urls") or {}).get("original")
            ]
        else:
            original = (body.get("urls") or {}).get("original")
            refs = (
                [
                    ImageRef(
                        url=original,
                        ext=_image_ext(original),
                        width=int(body.get("width") or 0),
                        height=int(body.get("height") or 0),
                    )
                ]
                if original
                else []
            )
        if not refs:
            raise ParseError("Pixiv 作品没有可下载的原图")

        title = str(body.get("illustTitle") or "").strip()
        content = self._build_content(body, page_count)
        logger.debug(f"Pixiv 解析完成: id={illust_id} pages={len(refs)} xRestrict={body.get('xRestrict')}")
        return PixivImageParseResult(title=title, photo=refs, content=content)

    @staticmethod
    def _build_content(body: dict[str, Any], page_count: int) -> str:
        """caption 正文：作者 + 页数/R-18 标注 + 标签。"""
        lines: list[str] = []
        author = str(body.get("userName") or "").strip()
        if author:
            lines.append(f"作者：{author}")
        marks: list[str] = []
        if page_count > 1:
            marks.append(f"共{page_count}P")
        # xRestrict: 0=全年龄 1=R-18 2=R-18G
        x_restrict = int(body.get("xRestrict") or 0)
        if x_restrict == 1:
            marks.append("R-18")
        elif x_restrict >= 2:
            marks.append("R-18G")
        if marks:
            lines.append(" ".join(marks))
        tags = [
            str(tag.get("tag")).strip()
            for tag in ((body.get("tags") or {}).get("tags") or [])
            if isinstance(tag, dict) and str(tag.get("tag") or "").strip()
        ]
        if tags:
            lines.append(" ".join(f"#{tag}" for tag in tags))
        return "\n".join(lines)
