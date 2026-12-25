"""项目自有的 Pixiv 解析器（上游 parsehub 没有 Pixiv，这是新增平台）。

做法：调 Pixiv 官方 ajax 接口拿作品信息与原图地址——
- 插画/漫画：GET /ajax/illust/{id}（多页再 GET /ajax/illust/{id}/pages）；
- 动图（ugoira）：再 GET /ajax/illust/{id}/ugoira_meta 拿帧包 zip
  地址与每帧时长，下载阶段编成无音轨 H.264 mp4，按 TG 动图发送
  （自动播放、无限循环；2026-12-12 与实况照片方案对比后定此方案：
  实况照片不循环且封面帧无从指定，与 ugoira 语义对不上）；
- 小说：GET /ajax/novel/{id} 拿正文，Pixiv 标记转 markdown，
  只走富文本（Telegraph / rich message），不单独发图——正文里嵌的
  pximg 图片在 Telegraph 上无 Referer 会 403，所以嵌图一律转链接。
图片/帧包下载走结果类的 _do_download 注入 Referer + 专用代理。

为什么必须走代理：图片 CDN i.pximg.net 拒绝数据中心 IP 直连，
2026-12-12 在生产机（Hetzner，NAT64 出口）实测 TCP 连接全部超时，
而 www.pixiv.net 的 ajax 接口直连是通的。生产机装了 Cloudflare WARP
的 proxy 模式（本地 SOCKS5 127.0.0.1:40000，不接管全机流量），
经它下载原图实测成功；代理地址来自 .env 的 PIXIV_PROXY，
默认即本机 WARP，设为空串则直连。ajax 请求也统一走同一代理，
避免直连哪天也被拦时只坏一半。

R-18：ajax 接口对未登录请求不返回 R-18 作品（插画与小说同理）。
配了 .env 的 PIXIV_PHPSESSID（登录 cookie，值只放生产机 .env，
绝不进代码/日志/commit）后带上请求即可，前提是账号本身在 Pixiv
设置里开启了 R-18 显示；未配置时 R-18 作品会明确报错，不静默失败。

平台标识：上游 Platform 枚举没有 Pixiv，下游只用 .id /
.display_name / str()，这里用同名属性的项目自有对象（见
_PixivPlatform）。与另外三个 fork 解析器不同，本类正常注册进
parsehub registry（register=True）——上游没有同平台解析器，
不会重复列平台，注册后 /help 平台表、设置页、/admin 都能看到
Pixiv；ForkParseHub 仍显式优先选用它。
"""

from __future__ import annotations

import asyncio
import re
import shutil
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx
from parsehub.errors import (
    ContentUnavailableError,
    DownloadError,
    InvalidUrlError,
    ParseError,
)
from parsehub.parsers.base import BaseParser
from parsehub.types import (
    AniRef,
    DownloadResult,
    ImageParseResult,
    ImageRef,
    ProgressCallback,
    RichTextParseResult,
)
from parsehub.types.media_file import AniFile
from parsehub.utils.helpers import UA

from log import logger
from utils.helpers import run_subprocess
from utils.url_safety import is_public_http_url, safe_media_ext

logger = logger.bind(name="ForkPixiv")


_PIXIV_REFERER = "https://www.pixiv.net/"
_PIXIV_ID = r"[1-9]\d{0,14}"
_ILLUST_ID_PATH_RE = re.compile(rf"/(?:artworks|i)/({_PIXIV_ID})(?![0-9A-Za-z])")
_PIXIV_ID_FULL_RE = re.compile(rf"^{_PIXIV_ID}$")
MAX_UGOIRA_FRAME_DELAY_MS = 60_000
_NOVEL_PATH_RE = re.compile(r"/novel/show\.php$")
# illustType: 0=插画 1=漫画 2=动图(ugoira)
_ILLUST_TYPE_UGOIRA = 2
# ugoira 编码：最高质量（§15.12），参照自动播放最高档（slow/CRF18）再进一档；
# 帧本身已是压缩图，crf 16 近无损。下载阶段编码不占转码槽位。
_UGOIRA_CRF = "16"
_UGOIRA_PRESET = "slow"
_UGOIRA_ENCODE_TIMEOUT = 600

# ugoira 帧包上限（审计第三批 #21）：下载/解压都设限，防异常响应填满磁盘。
MAX_UGOIRA_ZIP_BYTES = 500 * 1024 * 1024
MAX_UGOIRA_FRAMES = 2000
MAX_UGOIRA_EXTRACT_BYTES = 1024 * 1024 * 1024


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
    """按原图 URL path 后缀定 ext（白名单含 heic/avif，认不出回退 jpg）。"""
    return safe_media_ext(
        url, allowed=("jpg", "jpeg", "png", "gif", "webp", "heic", "heif", "avif", "bmp", "tiff")
    )


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return default


def _make_image_ref(url: str, width: Any = 0, height: Any = 0) -> ImageRef | AniRef:
    """gif 原图用 AniRef 保动画，其余 ImageRef（批次 E #17）。"""
    ext = _image_ext(url)
    if ext == "gif":
        return AniRef(url=url, ext="gif", width=_safe_int(width), height=_safe_int(height))
    return ImageRef(url=url, ext=ext, width=_safe_int(width), height=_safe_int(height))


def _download_headers(headers: dict | None) -> dict:
    """pximg 下载头：Referer 必带（不带 403），调用方传入的优先。"""
    return {"Referer": _PIXIV_REFERER, "User-Agent": UA, **(headers or {})}


@dataclass(kw_only=True)
class UgoiraRef(AniRef):
    """ugoira 引用：url 是帧包 zip 地址，frames 是每帧 (文件名, 时长ms)。

    下载阶段（PixivUgoiraParseResult._do_download）下 zip、解帧、
    ffmpeg 编成无音轨 mp4 再往下走，下游看到的是正常动图文件。
    """

    frames: list[tuple[str, int]] = field(default_factory=list)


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
        return await super()._do_download(
            output_dir=output_dir,
            callback=callback,
            callback_args=callback_args,
            callback_kwargs=callback_kwargs,
            proxy=(None if proxy == "direct" else proxy or _pixiv_proxy()),
            headers=_download_headers(headers),
            connections=connections,
            concurrency=concurrency,
        )


class PixivUgoiraParseResult(ImageParseResult):
    """Pixiv 动图结果：帧包 zip 下载后编成无音轨 mp4，按 TG 动图发送。

    上游下载器只会把 url 当单个文件下，这里接管 _do_download：
    经代理下帧包、解帧、ffmpeg 按每帧时长 concat 编码 H.264 mp4
    （无音轨是 TG 动图的标准形态，自动播放、无限循环）。
    任一步失败抛 DownloadError，不静默发坏文件；pipeline 会重试。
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
        refs = [r for r in (self.media or []) if isinstance(r, UgoiraRef)]
        if len(refs) != 1:
            raise DownloadError("ugoira 结果媒体异常")
        ref = refs[0]
        output_dir = Path(output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)
        work_dir = output_dir / "ugoira_frames"
        zip_path = output_dir / "ugoira.zip"
        mp4_path = output_dir / f"001_{self.name}.mp4"
        try:
            await self._download_zip(
                ref.url,
                zip_path,
                proxy=(None if proxy == "direct" else proxy or _pixiv_proxy()),
                headers=_download_headers(headers),
                callback=callback,
                callback_args=callback_args,
                callback_kwargs=callback_kwargs,
            )
            frame_paths = self._extract_frames(zip_path, work_dir, ref.frames)
            await self._encode_mp4(frame_paths, ref.frames, work_dir, mp4_path)
        except DownloadError:
            raise
        except Exception as e:
            raise DownloadError(f"ugoira 处理失败: {e}") from e
        finally:
            zip_path.unlink(missing_ok=True)
            shutil.rmtree(work_dir, ignore_errors=True)
        if callback:
            await callback(1, 1, "count", *callback_args)
        # 不传宽高/时长：illust 的 width/height 是作品标称尺寸，ugoira
        # 帧实际被 Pixiv 压过（实测标称 3375、帧 1080），让 AniFile
        # 自己 ffprobe 产物拿真值。
        ani = AniFile(path=mp4_path)
        return DownloadResult([ani], output_dir, [])

    @staticmethod
    async def _download_zip(
        url: str,
        dest: Path,
        *,
        proxy: str | None,
        headers: dict,
        callback: ProgressCallback | None,
        callback_args: tuple,
        callback_kwargs: dict | None,
    ) -> None:
        try:
            async with httpx.AsyncClient(
                proxy=proxy, timeout=120, headers=headers, follow_redirects=False
            ) as client:
                # 手工跟重定向并逐跳校验公网地址（批次 E #20：此前不跟
                # 302 直接失败；无校验跟跳又可能被带去内网）。
                from urllib.parse import urljoin

                current = url
                for _ in range(6):
                    if not is_public_http_url(current):
                        raise DownloadError("ugoira 帧包下载地址不安全")
                    request = client.build_request("GET", current)
                    response = await client.send(request, stream=True)
                    location = response.headers.get("location")
                    if response.status_code in (301, 302, 303, 307, 308) and location:
                        await response.aclose()
                        current = urljoin(current, location)
                        continue
                    break
                else:
                    raise DownloadError("ugoira 帧包下载失败: 重定向次数过多")
                # httpx.Response 不支持 async with（只有 client.stream 的
                # 上下文管理器），流式响应靠 aclose 关；写成 async with
                # 会在读 body 前直接 TypeError，ugoira 帧包永远下不下来。
                try:
                    if response.status_code != 200:
                        raise DownloadError(f"ugoira 帧包下载失败: HTTP {response.status_code}")
                    try:
                        total = int(response.headers.get("content-length") or 0)
                    except (TypeError, ValueError):
                        total = 0
                    if total > MAX_UGOIRA_ZIP_BYTES:
                        raise DownloadError("ugoira 帧包超过大小上限")
                    downloaded = 0
                    with dest.open("wb") as f:
                        async for chunk in response.aiter_bytes(1024 * 256):
                            downloaded += len(chunk)
                            if downloaded > MAX_UGOIRA_ZIP_BYTES:
                                raise DownloadError("ugoira 帧包超过大小上限")
                            f.write(chunk)
                            if callback and total:
                                await callback(
                                    downloaded, total, "bytes", *callback_args, **(callback_kwargs or {})
                                )
                finally:
                    await response.aclose()
        except httpx.HTTPError as e:
            raise DownloadError(f"ugoira 帧包下载失败: {e}") from e
        if not dest.exists() or dest.stat().st_size == 0:
            raise DownloadError("ugoira 帧包下载为空")

    @staticmethod
    def _extract_frames(zip_path: Path, work_dir: Path, frames: list[tuple[str, int]]) -> list[Path]:
        if len(frames) > MAX_UGOIRA_FRAMES:
            raise DownloadError("ugoira 帧数超过上限")
        work_dir.mkdir(parents=True, exist_ok=True)
        try:
            with zipfile.ZipFile(zip_path) as zf:
                # 解压总量预检（zip 炸弹防护）：按目录声明大小求和
                if sum(info.file_size for info in zf.infolist()) > MAX_UGOIRA_EXTRACT_BYTES:
                    raise DownloadError("ugoira 帧包解压后超过大小上限")
                names = set(zf.namelist())
                missing = [name for name, _ in frames if name not in names]
                if missing:
                    raise DownloadError(f"ugoira 帧包缺帧: {missing[:3]}")
                paths = []
                for index, (name, _delay) in enumerate(frames):
                    # 只按帧名解压到 work_dir，不信任 zip 里的路径；
                    # 落盘名自带序号：同 basename 帧不互相覆盖，帧名
                    # 里的引号/换行也进不了 ffmpeg concat 列表。
                    suffix = Path(name).suffix.lower()
                    if suffix not in (".jpg", ".jpeg", ".png", ".webp", ".gif"):
                        suffix = ".jpg"
                    dest = work_dir / f"{index:05d}{suffix}"
                    dest.write_bytes(zf.read(name))
                    paths.append(dest)
        except zipfile.BadZipFile as e:
            raise DownloadError("ugoira 帧包不是有效 zip") from e
        return paths

    @staticmethod
    async def _encode_mp4(
        frame_paths: list[Path], frames: list[tuple[str, int]], work_dir: Path, mp4_path: Path
    ) -> None:
        # concat demuxer 按每帧 duration 给时间戳（变帧率，时长精确）；
        # 最后一帧要重复一行，否则它的 duration 不生效。
        list_path = work_dir / "frames.txt"
        lines: list[str] = []
        for path, (_, delay_ms) in zip(frame_paths, frames, strict=True):
            lines.append(f"file '{path.name}'")
            lines.append(f"duration {min(max(delay_ms, 1), MAX_UGOIRA_FRAME_DELAY_MS) / 1000:.3f}")
        lines.append(f"file '{frame_paths[-1].name}'")
        list_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

        ffmpeg = shutil.which("ffmpeg") or "ffmpeg"
        cmd = [
            ffmpeg,
            "-y",
            "-f",
            "concat",
            "-safe",
            "0",
            "-i",
            str(list_path),
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            # H.264 要求偶数尺寸，奇数帧裁掉 1px
            "-vf",
            "scale=trunc(iw/2)*2:trunc(ih/2)*2",
            "-crf",
            _UGOIRA_CRF,
            "-preset",
            _UGOIRA_PRESET,
            "-an",
            "-movflags",
            "+faststart",
            str(mp4_path),
        ]
        try:
            rc, _, stderr = await run_subprocess(
                cmd, timeout=_UGOIRA_ENCODE_TIMEOUT, stdout=asyncio.subprocess.DEVNULL
            )
        except TimeoutError:
            raise DownloadError("ugoira 编码超时") from None
        if rc != 0 or not mp4_path.exists() or mp4_path.stat().st_size == 0:
            logger.warning(f"ugoira 编码失败(rc={rc}): {stderr.decode(errors='replace')[-300:]}")
            raise DownloadError("ugoira 编码失败")


# Pixiv 小说正文标记 → markdown。嵌图（uploadedimage/pixivimage）
# 在 Telegraph 上热链 pximg 会 403，一律转链接不嵌图。
def _md_escape_text(text: str) -> str:
    return re.sub(r"([\\\[\]])", r"\\\1", text)


def _jumpuri_repl(match: re.Match[str]) -> str:
    title = _md_escape_text(match.group(1).strip())
    url = match.group(2).strip()
    # scheme 白名单：javascript:/data: 等不做成链接，只留标题文本
    if not re.match(r"https?://", url, re.IGNORECASE):
        return title
    url = url.replace(" ", "%20").replace("(", "%28").replace(")", "%29")
    return f"[{title}]({url})"


_NOVEL_MARKUP_RULES: tuple[tuple[re.Pattern[str], Any], ...] = (
    (re.compile(r"\[newpage\]"), "\n\n---\n\n"),
    (re.compile(r"\[chapter:([^\]]+)\]"), lambda m: f"\n\n## {_md_escape_text(m.group(1).strip())}\n\n"),
    # 标题可含单个 ]（嵌套），以 > 分隔、]] 收尾为准
    (re.compile(r"\[\[jumpuri:(.+?)\s*>\s*([^\]]+?)\]\]"), _jumpuri_repl),
    (re.compile(r"\[\[jump:\d+\]\]"), ""),
    (re.compile(r"\[pixivimage:(\d+)(?:-\d+)?\]"), r"[插图](https://www.pixiv.net/artworks/\1)"),
    (re.compile(r"\[uploadedimage:(\d+)\]"), r"[图片 \1]"),
    (re.compile(r"\[rb:([^>\]]+?)\s*>\s*([^\]]+?)\]"), r"\1（\2）"),
    (re.compile(r"\[\[emphasismark:([^>\]]+?)\s*>\s*[^\]]+?\]\]"), r"\1"),
    (re.compile(r"\[footnote:([^\]]+)\]"), r"（注：\1）"),
)


def novel_markup_to_markdown(content: str) -> str:
    """Pixiv 小说标记转 markdown；每行一段（小说正文一行即一段）。"""
    if not isinstance(content, str):
        raise ParseError("Pixiv 小说正文数据异常")
    text = content.replace("\r\n", "\n")
    for pattern, replacement in _NOVEL_MARKUP_RULES:
        text = pattern.sub(replacement, text)
    paragraphs = [line.strip() for line in text.split("\n")]
    return "\n\n".join(p for p in paragraphs if p)


class ForkPixivParser(BaseParser):
    """Pixiv 解析器：插画/漫画原图、动图转 mp4 动画、小说富文本。"""

    __platform__ = PIXIV_PLATFORM  # type: ignore[assignment]
    __supported_type__ = ["插画", "漫画", "动图", "小说"]
    # artworks / i 短链（可带语言前缀 /en/ 等）、旧版
    # member_illust.php?illust_id=、小说 novel/show.php?id=。
    __match__ = (
        r"https?://(?:www\.)?pixiv\.net/"
        r"(?:(?:[a-z]{2}/)?(?:artworks|i)/[1-9]\d{0,11}(?![0-9A-Za-z])"
        r"|member_illust\.php\?[^#]*\billust_id=[1-9]\d{0,11}(?![0-9A-Za-z])"
        r"|(?:[a-z]{2}/)?novel/show\.php\?[^#]*\bid=[1-9]\d{0,11}(?![0-9A-Za-z]))"
    )
    # 旧版插画与小说的 id 都在 query 里，清洗参数时必须保留。
    __reserved_parameters__ = ["illust_id", "id"]

    @staticmethod
    def _extract_illust_id(raw_url: str) -> str | None:
        if m := _ILLUST_ID_PATH_RE.search(urlparse(raw_url).path):
            return m.group(1)
        values = parse_qs(urlparse(raw_url).query).get("illust_id") or []
        return values[0] if values and _PIXIV_ID_FULL_RE.match(values[0]) else None

    @staticmethod
    def _extract_novel_id(raw_url: str) -> str | None:
        if not _NOVEL_PATH_RE.search(urlparse(raw_url).path):
            return None
        values = parse_qs(urlparse(raw_url).query).get("id") or []
        return values[0] if values and _PIXIV_ID_FULL_RE.match(values[0]) else None

    async def _fetch_ajax(self, path: str) -> Any:
        """GET Pixiv ajax 接口，返回 body；接口报错转成可读的 ParseError。"""
        headers = {"User-Agent": UA, "Referer": _PIXIV_REFERER}
        cookies = {}
        if phpsessid := _pixiv_phpsessid():
            cookies["PHPSESSID"] = phpsessid
        # 解析阶段的代理：调用方（platform_config）给了就用它，
        # 否则用 PIXIV_PROXY 配置的 WARP 出口，与下载阶段一致。
        proxy = None if self.proxy == "direct" else self.proxy or _pixiv_proxy()
        try:
            async with httpx.AsyncClient(proxy=proxy, timeout=30, headers=headers, cookies=cookies) as client:
                response = await client.get(f"https://www.pixiv.net{path}")
        except httpx.HTTPError as e:
            raise ParseError(f"Pixiv 接口请求失败: {type(e).__name__}") from e
        if response.status_code != 200:
            # 按状态码分类：404/410 不存在永久；403 含糊（出口被挡/
            # 登录门禁分不清）给重试机会，不锁死（审查复核 E3）；
            # 429/5xx 可重试。
            if response.status_code in (404, 410):
                raise ContentUnavailableError(f"Pixiv 作品不存在: HTTP {response.status_code}")
            raise ParseError(f"Pixiv 接口返回 HTTP {response.status_code}")
        try:
            data = response.json()
        except ValueError as e:
            raise ParseError("Pixiv 接口返回的不是 JSON") from e
        if not isinstance(data, dict):
            raise ParseError("Pixiv 接口返回数据异常")
        if data.get("error"):
            # ajax error = 不存在/已删/R-18 门禁，重试同结果，判永久
            # 不白重试三轮（审查复核 E3）。
            message = str(data.get("message") or "").strip()
            raise ContentUnavailableError(self._ajax_error_message(message))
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

    async def _do_parse(self, raw_url: str) -> ImageParseResult | RichTextParseResult:
        if novel_id := self._extract_novel_id(raw_url):
            return await self._parse_novel(novel_id)
        illust_id = self._extract_illust_id(raw_url)
        if not illust_id:
            raise InvalidUrlError(f"无法从链接提取 Pixiv 作品 id: {raw_url}")
        return await self._parse_illust(illust_id)

    async def _parse_illust(self, illust_id: str) -> ImageParseResult:
        body = await self._fetch_ajax(f"/ajax/illust/{illust_id}")
        if not isinstance(body, dict):
            raise ParseError("Pixiv 接口返回数据异常")

        title = str(body.get("illustTitle") or "").strip()
        if _safe_int(body.get("illustType"), -1) == _ILLUST_TYPE_UGOIRA:
            return await self._parse_ugoira(illust_id, body, title)

        page_count = _safe_int(body.get("pageCount"), 0)
        if page_count <= 0:
            raise ParseError("Pixiv 接口返回数据异常: pageCount")
        refs: list[ImageRef | AniRef] = []
        if page_count > 1:
            pages = await self._fetch_ajax(f"/ajax/illust/{illust_id}/pages")
            if not isinstance(pages, list):
                raise ParseError("Pixiv 接口返回数据异常: pages")
            for page in pages:
                urls = page.get("urls") if isinstance(page, dict) else None
                original = urls.get("original") if isinstance(urls, dict) else None
                if isinstance(original, str) and original:
                    refs.append(_make_image_ref(original, page.get("width"), page.get("height")))
        else:
            urls = body.get("urls")
            original = urls.get("original") if isinstance(urls, dict) else None
            if isinstance(original, str) and original:
                refs.append(_make_image_ref(original, body.get("width"), body.get("height")))
        if not refs:
            raise ContentUnavailableError("Pixiv 作品没有可下载的原图")
        if len(refs) != page_count:
            # 缺页静默少发、正文还写共NP 是假成功（批次 E #8）
            raise ParseError(f"Pixiv 作品原图不完整: 共{page_count}P 只拿到{len(refs)}P")

        content = self._build_content(body, page_count)
        logger.debug(f"Pixiv 解析完成: id={illust_id} pages={len(refs)} xRestrict={body.get('xRestrict')}")
        return PixivImageParseResult(title=title, photo=refs, content=content)

    async def _parse_ugoira(self, illust_id: str, body: dict[str, Any], title: str) -> PixivUgoiraParseResult:
        meta = await self._fetch_ajax(f"/ajax/illust/{illust_id}/ugoira_meta")
        if not isinstance(meta, dict):
            raise ParseError("Pixiv 动图接口返回数据异常")
        zip_url = meta.get("originalSrc") or meta.get("src")
        raw_frames = meta.get("frames")
        frames = [
            (str(frame["file"]), min(max(_safe_int(frame.get("delay")), 1), MAX_UGOIRA_FRAME_DELAY_MS))
            for frame in (raw_frames if isinstance(raw_frames, list) else [])
            if isinstance(frame, dict) and isinstance(frame.get("file"), str) and frame["file"]
        ]
        if not isinstance(zip_url, str) or not zip_url or not frames:
            raise ContentUnavailableError("Pixiv 动图没有可下载的帧包")
        ref = UgoiraRef(
            url=zip_url,
            ext="mp4",
            width=_safe_int(body.get("width")),
            height=_safe_int(body.get("height")),
            frames=frames,
        )
        content = self._build_content(body, 1, extra_marks=["动图"])
        logger.debug(f"Pixiv 动图解析完成: id={illust_id} frames={len(frames)} xRestrict={body.get('xRestrict')}")
        return PixivUgoiraParseResult(title=title, photo=[ref], content=content)

    async def _parse_novel(self, novel_id: str) -> RichTextParseResult:
        body = await self._fetch_ajax(f"/ajax/novel/{novel_id}")
        if not isinstance(body, dict):
            raise ParseError("Pixiv 接口返回数据异常")
        title = str(body.get("title") or "").strip()
        raw_content = body.get("content")
        if raw_content is not None and not isinstance(raw_content, str):
            raise ParseError("Pixiv 小说正文数据异常")
        markdown_body = novel_markup_to_markdown(raw_content or "")
        if not markdown_body:
            raise ContentUnavailableError("Pixiv 小说正文为空")
        header = self._build_content(body, 1, extra_marks=["小说"])
        markdown_content = f"{header}\n\n---\n\n{markdown_body}" if header else markdown_body
        logger.debug(f"Pixiv 小说解析完成: id={novel_id} chars={len(markdown_body)} xRestrict={body.get('xRestrict')}")
        # 只用富文本：不带媒体，封面/嵌图热链 pximg 在 Telegraph 上
        # 无 Referer 会 403，正文嵌图已在转换时降级为链接。
        return RichTextParseResult(title=title, media=None, markdown_content=markdown_content)

    @staticmethod
    def _build_content(body: dict[str, Any], page_count: int, extra_marks: list[str] | None = None) -> str:
        """caption 正文：作者 + 页数/类型/R-18 标注 + 标签。"""
        lines: list[str] = []
        author = str(body.get("userName") or "").strip()
        if author:
            lines.append(f"作者：{author}")
        marks: list[str] = list(extra_marks or [])
        if page_count > 1:
            marks.append(f"共{page_count}P")
        # xRestrict: 0=全年龄 1=R-18 2=R-18G
        x_restrict = _safe_int(body.get("xRestrict"))
        if x_restrict == 1:
            marks.append("R-18")
        elif x_restrict >= 2:
            marks.append("R-18G")
        if marks:
            lines.append(" ".join(marks))
        raw_tags = body.get("tags")
        tag_items = raw_tags.get("tags") if isinstance(raw_tags, dict) else raw_tags
        tags = [
            str(tag.get("tag")).strip()
            for tag in (tag_items if isinstance(tag_items, list) else [])
            if isinstance(tag, dict) and str(tag.get("tag") or "").strip()
        ]
        if tags:
            lines.append(" ".join(f"#{tag}" for tag in tags))
        return "\n".join(lines)
