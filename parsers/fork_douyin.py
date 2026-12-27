"""项目自有的抖音解析器（永久实现，不是临时补丁）。

parsehub 2.4.9 的 DouyinApiResult._parse_images 在处理“实况照片”时，
把 LivePhotoRef.url 取成 video_info["thumb_url"]（即视频封面，通常只有 540x720），
而 API 返回的 image["url_list"] 里其实有原图（如 1440x1920 q88）。
参考 telegram-bili-feed-helper 的做法：优先使用图片自身的 url_list（挑 jpeg 变体），
封面仅作为兜底。

做法：项目自有的 DouyinApiResult（ForkDouyinApiResult）实现自己的
_parse_images——它是项目自己的抖音图文解析实现（用上游 parse_video_info
算视频信息、自己组装 LivePhotoRef/ImageRef，从不调上游的 _parse_images）；
项目自有的抖音解析器（ForkDouyinParser）只重写构造 DouyinApiResult 的
_fetch_api_result，其余行为全部继承上游。

fork 优先：这是上游的 bug（实况静态图取 540x720 视频封面），fork 修好的
行为是最终生效的标准行为，与上游冲突时以 fork 为准，不要改成“以上游为准”。
上游不可能修这个问题了，就在项目里修——不要等上游，也不要因为上游
改版就删 fork 逻辑。parsehub 跟随上游更新、不钉版本（用户
2026-12-14 决定），上游改版后留意 fork 解析器要不要跟着改。

为什么不把修正搬到项目流程里做事后修正：上游 _parse_images 构造
LivePhotoRef 时就把 image["url_list"] 丢掉了，返回的 DouyinApiResult
只保留 type/video/desc/image_list，不留原始数据——事后修正拿不到原图
地址。把原始响应字典改写了再交给上游解析也试过排除：那要依赖
parse_video_info 内部读哪些字段（cover.url_list[-1]、play_addr 宽高），
比现在这份自包含的实现依赖更深，还要改写视频元数据说谎，不做。
"""

from __future__ import annotations

import asyncio
import json
import re
import time
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Self
from urllib.parse import urlparse

from parsehub.errors import ContentUnavailableError, DownloadError, ParseError
from parsehub.parsers.base.base import FallbackStage
from parsehub.parsers.parser.douyin import (
    DouyinApiResult,
    DouyinMediaType,
    DouyinParser,
    DouyinVideoParseResult,
    parse_video_info,
)
from parsehub.provider_api.douyin import DouyinMobileCrawler, DouyinMobileDevice, DouyinWebCrawler
from parsehub.types import (
    DownloadResult,
    ImageRef,
    LivePhotoRef,
    ProgressCallback,
    RichTextParseResult,
    VideoRef,
)
from parsehub.types.media_file import VideoFile
from parsehub.utils.helpers import UA

from log import logger, redact_text
from utils.helpers import to_list
from utils.url_safety import host_matches_suffixes, is_public_http_url, safe_media_ext

logger = logger.bind(name="ForkDouyin")


# 网页端详情接口限速：批量解析时 8 个 worker 并发打网页端，
# 前 ~9 条成功后整批 HTTP 444（Access Denied），回退移动端后
# 档位只剩 ByteVC2/低分辨率（2026-12-27 生产实测 40 条一批）。
# 网页端请求进程内串行 + 两次开始至少间隔 1s，保住网页端
# H.264 高清档；移动端回退不受此限速影响。
_WEB_FETCH_MIN_INTERVAL = 1.0
_web_fetch_lock = asyncio.Lock()
_web_fetch_last_started = 0.0


@asynccontextmanager
async def _douyin_web_gate():
    global _web_fetch_last_started
    async with _web_fetch_lock:
        wait = _web_fetch_last_started + _WEB_FETCH_MIN_INTERVAL - time.monotonic()
        if wait > 0:
            await asyncio.sleep(wait)
        _web_fetch_last_started = time.monotonic()
        yield


# zjcdn 节点从生产机连上不回 HTTP、下载挂死占名额（2026-12-19 实测），
# 用户要求以后不用：有其他节点时排到最后，只剩它时保留兜底。
_SLOW_CDN_SUFFIX = ".zjcdn.com"


def reorder_download_urls(urls: list[str]) -> list[str]:
    """慢 CDN（zjcdn）沉底，其余保持原顺序；全是慢节点则原样保留。"""
    from urllib.parse import urlparse

    fast = [u for u in urls if not (urlparse(u).hostname or "").endswith(_SLOW_CDN_SUFFIX)]
    slow = [u for u in urls if (urlparse(u).hostname or "").endswith(_SLOW_CDN_SUFFIX)]
    return fast + slow if fast else urls


def _url_list(value: Any) -> list[str]:
    """url_list 类型校验：字符串不是列表（此前取末字符当 URL）。"""
    if isinstance(value, str):
        return [value] if value else []
    if isinstance(value, list):
        return [u for u in value if isinstance(u, str) and u]
    return []


def _safe_int(value: Any) -> int:
    try:
        return int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return 0


def _image_urls(image: dict[str, Any]) -> list[str]:
    """图片候选地址：jpeg 优先（按 path 后缀判，不子串），其余保序。"""
    urls = reorder_download_urls(_url_list(image.get("url_list")))
    jpeg = [u for u in urls if safe_media_ext(u, default="") in ("jpg", "jpeg")]
    return jpeg + [u for u in urls if u not in jpeg]


def _pick_image_url(image: dict[str, Any]) -> str:
    urls = _image_urls(image)
    return urls[0] if urls else ""


def _extract_article(detail: dict) -> tuple[str, str] | None:
    """长文章作品（aweme_type=163）：article_info 里有 markdown 全文。

    上游不认识文章形态，会把空壳 video（duration=0、play_addr 是
    封面图）当视频解析，下载必失败（2026-12-19 生产实测）。有
    markdown 就按富文本处理，和微信公众号文章同一条路。
    """
    info = detail.get("article_info")
    if not isinstance(info, dict):
        return None
    raw_content = info.get("article_content")
    if isinstance(raw_content, dict):
        content = raw_content
    else:
        try:
            content = json.loads(raw_content or "{}")
        except (ValueError, TypeError):
            return None
    if not isinstance(content, dict):
        return None
    markdown = content.get("markdown")
    markdown = markdown.strip() if isinstance(markdown, str) else ""
    if not markdown:
        return None
    title = str(info.get("article_title") or "").strip()
    return title, markdown


_video_quality_ctx: ContextVar[str] = ContextVar("video_quality", default="ultra")


@contextmanager
def video_quality_context(quality: str):
    token = _video_quality_ctx.set(str(quality or "ultra"))
    try:
        yield
    finally:
        _video_quality_ctx.reset(token)


def _is_hevc_entry(entry: dict) -> bool:
    return bool(entry.get("is_h265") or entry.get("is_bytevc1"))


def _is_bytevc2_entry(entry: dict) -> bool:
    """ByteVC2 档：is_h265/is_bytevc1=2（0=H.264，1=ByteVC1/HEVC）。

    ByteVC2 是字节自研的类 H.266 编码（mp4 codec_tag=bvc2），
    生产机 ffmpeg 与 Telegram 都解不了：下载下来只有音频能播、
    画面停在封面一帧（2026-12-27 生产实测一批）。移动端接口的
    bit_rate 列表常只有 ByteVC2 档，但同一响应里 play_addr_h264 /
    play_addr_265 还留着可播地址，必须把它们纳入候选。
    """
    return _safe_int(entry.get("is_h265")) >= 2 or _safe_int(entry.get("is_bytevc1")) >= 2


def _synthetic_entries(video_data: dict) -> list[dict]:
    """bit_rate 之外的可播地址合成候选档：play_addr_h264 / play_addr_265，
    以及（前两者缺失时）顶层 play_addr。"""
    entries: list[dict] = []
    for key, is_h265 in (("play_addr_h264", 0), ("play_addr_265", 1)):
        pa = video_data.get(key)
        if isinstance(pa, dict) and _url_list(pa.get("url_list")):
            entries.append(
                {
                    "gear_name": key,
                    "is_h265": is_h265,
                    "is_bytevc1": is_h265,
                    "quality_type": None,
                    "bit_rate": 0,
                    "play_addr": pa,
                }
            )
    if not entries:
        pa = video_data.get("play_addr")
        if isinstance(pa, dict) and _url_list(pa.get("url_list")):
            # 顶层 play_addr 的编码看 video 级 is_h265/is_bytevc1；
            # 标成 ByteVC2 时同样会被下面的可播过滤排除。
            entries.append(
                {
                    "gear_name": "play_addr",
                    "is_h265": _safe_int(video_data.get("is_h265")),
                    "is_bytevc1": _safe_int(video_data.get("is_bytevc1")),
                    "quality_type": None,
                    "bit_rate": 0,
                    "play_addr": pa,
                }
            )
    return entries


def select_video_entry(video_data: dict) -> dict | None:
    """最高分辨率优先；同分辨率优先 H.264（免转码），再比体积/码率。

    上游只按像素×体积×码率排序、不看编码，同档常选到 HEVC，
    下游只能整段转码（2026-12-25 生产实测一批 HEVC 排队转码）。
    最高档只有 HEVC 时仍取最高档（全分辨率优先），照常转码。
    ByteVC2 档（is_h265/is_bytevc1=2）解不了、发出去只有音频，
    有任何可播候选（bit_rate 内的 H.264/HEVC 档，或合成的
    play_addr_h264/play_addr_265）时一律排除，哪怕分辨率更低；
    全部候选都是 ByteVC2 时才保留（无可播地址时的最后兜底，
    下游未知编码守卫会拦下而不是静默发送）。
    """
    entries = [e for e in (video_data.get("bit_rate") or []) if isinstance(e, dict)]
    entries = [e for e in entries if _url_list((e.get("play_addr") or {}).get("url_list"))]
    seen = {
        (e.get("play_addr") or {}).get("url_key")
        or _url_list((e.get("play_addr") or {}).get("url_list"))[0]
        for e in entries
    }
    for synthetic in _synthetic_entries(video_data):
        pa = synthetic["play_addr"]
        key = pa.get("url_key") or _url_list(pa.get("url_list"))[0]
        if key not in seen:
            entries.append(synthetic)
            seen.add(key)
    playable = [e for e in entries if not _is_bytevc2_entry(e)]
    if playable:
        entries = playable
    if not entries:
        return None

    def pixels(e: dict) -> int:
        pa = e.get("play_addr") or {}
        return _safe_int(pa.get("width")) * _safe_int(pa.get("height"))

    cap = {"high": 1080, "normal": 720}.get(_video_quality_ctx.get())
    if cap:
        def short_side(e: dict) -> int:
            pa = e.get("play_addr") or {}
            return min(_safe_int(pa.get("width")), _safe_int(pa.get("height"))) or 10**9

        under = [e for e in entries if short_side(e) <= cap]
        entries = under or [min(entries, key=short_side)]
    top = max(pixels(e) for e in entries)
    same = [e for e in entries if pixels(e) == top]
    same.sort(
        key=lambda e: (
            0 if _is_hevc_entry(e) else 1,
            _safe_int((e.get("play_addr") or {}).get("data_size")),
            _safe_int(e.get("bit_rate")),
        ),
        reverse=True,
    )
    logger.info(
        "[ForkDouyin] 选流档位: {}",
        [
            (
                _safe_int((e.get("play_addr") or {}).get("width")),
                _safe_int((e.get("play_addr") or {}).get("height")),
                e.get("gear_name"),
                e.get("is_h265"),
                e.get("is_bytevc1"),
                e.get("quality_type"),
            )
            for e in entries
        ],
    )
    return same[0]


@dataclass
class ForkDouyinApiResult(DouyinApiResult):
    """项目自有的抖音 API 解析结果：实况照片用原图 url_list，长文章带 markdown。"""

    article_title: str = ""
    article_markdown: str = ""

    @classmethod
    def parse(cls, json_dict: dict) -> Self:
        if not isinstance(json_dict, dict):
            raise ParseError("抖音接口返回数据异常")
        detail = json_dict.get("aweme_detail")
        if detail is not None and not isinstance(detail, dict):
            raise ParseError("抖音接口返回数据异常")
        detail = detail or {}
        if article := _extract_article(detail):
            title, markdown = article
            return cls(
                type=DouyinMediaType.VIDEO,
                desc=str(detail.get("desc") or ""),
                article_title=title,
                article_markdown=markdown,
            )
        return super().parse(json_dict)

    @classmethod
    def _parse_video(cls, data: dict, desc: str) -> Self:
        video_data = data.get("video") if isinstance(data, dict) else None
        # bit_rate 空时上游 _p_bit_rates 下标崩（批次 E #7）；
        # select_video_entry 会把 play_addr_h264/play_addr_265/顶层
        # play_addr 合成为候选，空 bit_rate 也走同一条选流。
        entry = select_video_entry(video_data) if isinstance(video_data, dict) else None
        if entry is None and isinstance(video_data, dict) and not video_data.get("bit_rate"):
            raise ContentUnavailableError("未获取到视频数据")
        if entry is not None:
            pa = entry.get("play_addr") or {}
            urls = reorder_download_urls(_url_list(pa.get("url_list")))
            cover = video_data.get("cover")
            thumb_list = _url_list(cover.get("url_list")) if isinstance(cover, dict) else []
            return cls(
                type=DouyinMediaType.VIDEO,
                desc=desc,
                video=VideoRef(
                    url=urls[0],
                    backup_urls=urls[1:],
                    thumb_url=thumb_list[-1] if thumb_list else None,
                    width=_safe_int(pa.get("width")),
                    height=_safe_int(pa.get("height")),
                    duration=_safe_int(video_data.get("duration")),
                ),
            )
        result = super()._parse_video(data, desc)
        if result.video is not None:
            urls = reorder_download_urls([result.video.url, *result.video.backup_urls])
            result.video.url, result.video.backup_urls = urls[0], urls[1:]
        return result

    @classmethod
    def _parse_images(cls, images: list[dict], desc: str) -> Self:
        """项目自己的抖音图文解析：实况原图、选图/ext/备用/尺寸归一。

        单条实况 video 结构坏（bit_rate 空等）降级静态图，不整册失败；
        全无可用 URL 抛错不空成功（批次 E #7/#8）。
        """
        image_list: list[ImageRef | LivePhotoRef] = []
        for image in images if isinstance(images, list) else []:
            if not isinstance(image, dict):
                continue
            urls = _image_urls(image)
            hi_res = urls[0] if urls else ""
            backups = urls[1:]
            width, height = _safe_int(image.get("width")), _safe_int(image.get("height"))
            video = image.get("video")
            if isinstance(video, dict) and video:
                try:
                    video_info = parse_video_info(video)
                    video_url = video_info.get("video_url")
                    if not isinstance(video_url, str) or not video_url:
                        raise ValueError("实况视频地址为空")
                except Exception:
                    video_info = None
                if video_info is not None:
                    static = hi_res or video_info.get("thumb_url") or ""
                    if static:
                        image_list.append(
                            LivePhotoRef(
                                url=static,
                                ext=safe_media_ext(static),
                                backup_urls=backups or None,
                                video_url=video_url,
                                width=width or _safe_int(video_info.get("width")),
                                height=height or _safe_int(video_info.get("height")),
                                duration=_safe_int(video_info.get("duration")) or 3,
                            )
                        )
                        continue
                # 降级静态图
            if hi_res:
                image_list.append(
                    ImageRef(
                        url=hi_res,
                        ext=safe_media_ext(hi_res),
                        backup_urls=backups or None,
                        width=width,
                        height=height,
                    )
                )
        if not image_list:
            raise ContentUnavailableError("抖音图文没有可下载的图片")
        return cls(type=DouyinMediaType.IMAGE, image_list=image_list, desc=desc)

    @classmethod
    def _parse_image_post_info(cls, image_post_info: dict, desc: str) -> Self:
        """新版 image_post_info 复用 _parse_images 的选图修正。

        此前走上游实现：取 url_list 末个（常是 zjcdn heic）、
        实况丢弃、ext 默认 jpg（批次 E #10）。
        """
        images = image_post_info.get("images") if isinstance(image_post_info, dict) else None
        normalized: list[dict] = []
        for image in images if isinstance(images, list) else []:
            if not isinstance(image, dict):
                continue
            display = image.get("display_image")
            display = display if isinstance(display, dict) else {}
            normalized.append(
                {
                    "url_list": display.get("url_list") or image.get("url_list"),
                    "width": display.get("width") or image.get("width"),
                    "height": display.get("height") or image.get("height"),
                    "video": image.get("video"),
                }
            )
        return cls._parse_images(normalized, desc)


# 抖音视频 Range 分片：上游下载器 ≥10MB 才多连接分片，抖音视频多半
# 小于这个门槛走单连接，NAT64 到 zjcdn 滴速时整条队列陪葬
#（2026-12-19 实测）。自有下载路径一律 4 路 Range 并行（1MB 分片，
# 小视频也能拆开），复用 B站的 _download_range_file；任一地址失败
# 换备用地址，全失败回退上游下载。
_DOUYIN_RANGE_CHUNK = 1024 * 1024
_DOUYIN_RANGE_CONCURRENCY = 4


def _douyin_range_headers() -> dict[str, str]:
    return {
        "Referer": "https://www.douyin.com/",
        "User-Agent": UA,
        "Accept-Encoding": "identity",
    }


# 签名 URL 换 host 备选节点（2026-12-19 生产机实测：zjcdn 签名
# URL 同路径换 v3-web/v3.douyinvod.com 回 206 可下载，
# v26-web/v5/v9 回 403 不可用）。只放实测可用的。
_DOUYIN_SWAP_HOSTS = ("v3-web.douyinvod.com", "v3.douyinvod.com")


def _order_douyin_urls(urls: list[str]) -> list[str]:
    """Range 下载的地址顺序：直连 CDN 在前，跳转地址垫底。

    解析结果的主地址是 www.douyin.com/aweme/v1/play/，只回 302 跳到
    zjcdn，分片下载不跟跳转、探活必失败（2026-12-19 生产机实测）；
    backup_urls 里的 zjcdn 直连地址才是能下的。去重保序，跳转地址
    保留垫底（全失败后还有上游下载跟跳转兜底）。
    """
    from urllib.parse import urlparse

    unique = list(dict.fromkeys(urls))
    direct = [u for u in unique if "/aweme/v1/play" not in urlparse(u).path]
    redirect = [u for u in unique if "/aweme/v1/play" in urlparse(u).path]
    return direct + redirect


async def _douyin_download_attempts(
    url: str, proxy: str | None
) -> list[tuple[str, dict[str, str], dict | None]]:
    """一个下载地址的尝试顺序：原host v6直连 → 换节点 v6直连 →
    换节点原域名 → 原域名。走代理时只原域名（不钉 IP、不换节点）。"""
    import asyncio
    from urllib.parse import urlparse, urlunparse

    if proxy:
        return [(url, _douyin_range_headers(), None)]

    from utils.doh_ipv6 import pinned_url, resolve_aaaa

    parsed = urlparse(url)
    host = parsed.hostname or ""
    candidates = [url]
    if host.endswith(_SLOW_CDN_SUFFIX):
        candidates += [urlunparse(parsed._replace(netloc=h)) for h in _DOUYIN_SWAP_HOSTS]

    # 三个候选 host 的 DoH 并行查（串行每个 0.4~0.7s，首任务/缓存
    # 过期时白等）；每 host 只钉第一个 IP——同节点第二个 IP 挂死时
    # 很少能救，换节点才是真多样性，尝试总数也少一半。
    resolved = await asyncio.gather(
        *(resolve_aaaa(urlparse(c).hostname or "") for c in candidates)
    )
    pinned: list[tuple[str, dict[str, str], dict | None]] = []
    plain: list[tuple[str, dict[str, str], dict | None]] = []
    for candidate, ipv6_list in zip(candidates, resolved, strict=True):
        if ipv6_list:
            new_url, orig_host, extensions = pinned_url(candidate, ipv6_list[0])
            pinned.append((new_url, {**_douyin_range_headers(), "Host": orig_host}, extensions))
        plain.append((candidate, _douyin_range_headers(), None))
    # 换节点原域名排在原域名之前（zjcdn 原域名 NAT64 最慢，垫底）
    return pinned + plain[1:] + plain[:1]


async def _probe_douyin_attempt(
    url: str, headers: dict[str, str], extensions: dict | None, proxy: str | None
) -> bool:
    """下载前探活一个尝试地址：Range 0-0，10s（连接 5s）内回
    200/206 才算活。挂死的 CDN 节点（TCP 连上不回 HTTP，
    2026-12-19 zjcdn 实测）在这里快速失败换下一个尝试，不能拖到
    下载看门狗 60s 无进展才掐——掐掉的是整步重试，还会从同一个
    坏节点重来。只做在抖音侧，不动 B站共用的分片下载函数。"""
    import httpx

    try:
        async with httpx.AsyncClient(
            proxy=proxy, timeout=httpx.Timeout(10.0, connect=5.0)
        ) as client:
            async with client.stream(
                "GET",
                url,
                headers={**headers, "Range": "bytes=0-0"},
                **({"extensions": extensions} if extensions else {}),
            ) as response:
                if response.status_code not in (200, 206):
                    return False
                # 200 错误页不算活：Content-Type 明确非媒体拒绝；
                # 总量可知且 ≤1KB 是错误响应（与 ≤1KB 守卫一致）
                content_type = (response.headers.get("content-type") or "").lower()
                if content_type.startswith(("text/html", "application/json", "text/plain")):
                    return False
                content_range = response.headers.get("content-range") or ""
                total = content_range.rsplit("/", 1)[-1]
                if total.isdigit() and int(total) <= 1024:
                    return False
                return True
    except Exception:
        return False


class ForkDouyinVideoParseResult(DouyinVideoParseResult):
    """抖音视频解析结果（项目自有）：视频 Range 分片并行下载。"""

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
        refs = to_list(self.media)
        if len(refs) == 1 and isinstance(refs[0], VideoRef):
            try:
                return await self._do_download_range(
                    refs[0],
                    output_dir=Path(output_dir),
                    callback=callback,
                    callback_args=callback_args,
                    callback_kwargs=callback_kwargs,
                    proxy=proxy,
                )
            except Exception as e:
                logger.warning(f"抖音 Range 分片下载失败，回退上游下载: {type(e).__name__}: {redact_text(str(e))}")
        return await super()._do_download(
            output_dir=output_dir,
            callback=callback,
            callback_args=callback_args,
            callback_kwargs=callback_kwargs,
            proxy=proxy,
            headers=headers,
            connections=connections,
            concurrency=concurrency,
        )

    async def _do_download_range(
        self,
        ref: VideoRef,
        *,
        output_dir: Path,
        callback: ProgressCallback | None,
        callback_args: tuple,
        callback_kwargs: dict | None,
        proxy: str | None,
    ) -> DownloadResult:
        from parsers.fork_bilibili import _download_range_file

        output_dir.mkdir(parents=True, exist_ok=True)
        dest = output_dir / f"{self.name}.{ref.ext or 'mp4'}"

        async def dl_progress(current: int, total: int) -> None:
            if callback is not None:
                await callback(current, total, "bytes", *callback_args, **(callback_kwargs or {}))

        urls = _order_douyin_urls([ref.url, *ref.backup_urls])
        last_error: Exception | None = None
        tried = 0
        # 跨 URL 去重 + 整轮探活预算：两备用展开的重复尝试不重复探
        # （每探最长 10s，坏节点此前能占满下载名额，批次 E #12）
        seen_attempts: set[tuple[str, str, str]] = set()
        import time as _time

        deadline = _time.monotonic() + 90
        for url in urls:
            # IPv6 直连优先：国内 DoH 查真实 AAAA 指定 IP 下载
            # （NAT64 到 zjcdn 22KB/s vs v6 直连 1.69MB/s，2026-12-19
            # 实测）；查不到/直连失败回退换节点/原域名路径。
            attempts = await _douyin_download_attempts(url, proxy)
            for attempt_url, attempt_headers, attempt_extensions in attempts:
                key = (
                    attempt_url,
                    attempt_headers.get("Host") or "",
                    str((attempt_extensions or {}).get("sni_hostname") or ""),
                )
                if key in seen_attempts:
                    continue
                seen_attempts.add(key)
                if _time.monotonic() > deadline:
                    last_error = DownloadError("抖音下载尝试超过整轮预算")
                    break
                tried += 1
                # 只记 host 不记完整 URL（签名参数不进日志）；没有这行
                # 日志时钉 IP 生没生效只能靠猜（2026-12-19 教训）。
                via = attempt_headers.get("Host") or urlparse(attempt_url).hostname
                pinned = "Host" in attempt_headers
                if not await _probe_douyin_attempt(
                    attempt_url, attempt_headers, attempt_extensions, proxy
                ):
                    last_error = DownloadError(f"抖音下载探活失败 host={via}")
                    logger.warning(
                        f"抖音下载探活失败 host={via} pinned={pinned} 第{tried}次，换下一个尝试"
                    )
                    continue
                try:
                    await _download_range_file(
                        attempt_url,
                        dest,
                        proxy=proxy,
                        progress=dl_progress,
                        chunk_size=_DOUYIN_RANGE_CHUNK,
                        concurrency=_DOUYIN_RANGE_CONCURRENCY,
                        headers=attempt_headers,
                        extensions=attempt_extensions,
                    )
                except Exception as e:
                    last_error = e
                    logger.warning(
                        f"抖音下载尝试失败 host={via} pinned={pinned} "
                        f"第{tried}次: {type(e).__name__}: {redact_text(str(e))}"
                    )
                    dest.unlink(missing_ok=True)
                    continue
                logger.info(
                    f"抖音下载完成 host={via} pinned={pinned} 尝试={tried}次 "
                    f"大小={dest.stat().st_size / 1e6:.2f}MB"
                )
                break
            else:
                continue
            break
        else:
            raise DownloadError(
                f"抖音 Range 分片下载全部地址失败: {type(last_error).__name__}: {redact_text(str(last_error))}"
            )
        mf = VideoFile(path=dest, width=ref.width, height=ref.height, duration=ref.duration)
        return DownloadResult(mf, output_dir, [])


# 文章配图只认抖音/ByteDance CDN host（作者可控 markdown 不能把
# 任意/内网地址塞进 ImageRef，批次 E #19）
_ARTICLE_IMAGE_HOST_SUFFIXES = (
    ".douyinpic.com",
    ".douyinvod.com",
    ".zjcdn.com",
    ".byteimg.com",
    ".bytedance.com",
    ".douyin.com",
    ".iesdouyin.com",
    ".snssdk.com",
    ".pstatp.com",
    ".bytecdn.com",
    ".douyinstatic.com",
    ".ibytedtos.com",
)


def _article_image_refs(markdown: str) -> list[ImageRef]:
    """提取文章配图：尺寸顺序/标题可有可无、URL 含括号、按 URL 去重。"""
    refs: list[ImageRef] = []
    seen: set[str] = set()
    pattern = re.compile(
        r"!\[[^\]]*\]\(\s*(https?://(?:[^\s()]+|\([^\s()]*\))+)"
        r"(?:\s+[^)]*)?\)"
    )
    for match in pattern.finditer(markdown):
        url = match.group(1)
        tail = match.group(0)
        if url in seen:
            continue
        if not is_public_http_url(url) or not host_matches_suffixes(
            url, _ARTICLE_IMAGE_HOST_SUFFIXES
        ):
            logger.warning(f"抖音文章配图 host 不在白名单，丢弃: {(urlparse(url).hostname or '')}")
            continue
        seen.add(url)
        width = re.search(r"width=(\d+)", tail)
        height = re.search(r"height=(\d+)", tail)
        refs.append(
            ImageRef(
                url=url,
                ext=safe_media_ext(url),
                width=int(width.group(1)) if width else 0,
                height=int(height.group(1)) if height else 0,
            )
        )
    return refs


class ForkDouyinParser(DouyinParser, register=False):
    """项目自有的抖音解析器，用项目自有的 DouyinApiResult 解析，其余行为与上游一致。

    register=False：不进 parsehub 的全局 registry，由 ForkParseHub 显式优先选用，
    这样 ParseHub().get_platforms() 不会把抖音列两遍。
    """

    async def get_raw_url(
        self, url: str, *, clean_all: bool = False, headers: dict | None = None
    ) -> str:
        # v.douyin.com 短链经 WARP 解析（环境专属已验证路径）；
        # 展开的 note/article 保留原形态拼 Source，不统一改 /video/
        # （批次 E #10：Source/cache 形态错位）。
        if not self.proxy and (urlparse(url).hostname or "") == "v.douyin.com":
            resolved = await self._resolve_short_url_via_warp(url)
            if resolved:
                parts = urlparse(resolved)
                match = re.match(r"/(?:share/)?(video|note|article)/(\d+)", parts.path)
                if match:
                    return f"https://www.douyin.com/{match.group(1)}/{match.group(2)}"
                url = resolved
        # 长文章链接：上游只认 video/note/modal_id 提取 aweme_id。
        # 按 hostname+path 校验后改写（query 嵌套/notdouyin 不劫持）；
        # note 形态上游可提取，原样保留。
        parts = urlparse(url if "://" in url else f"https://{url}")
        host = (parts.hostname or "").lower()
        if host == "douyin.com" or host.endswith(".douyin.com"):
            match = re.match(r"/(?:share/)?article/(\d+)(?:/|$)", parts.path)
            if match:
                return f"https://www.douyin.com/video/{match.group(1)}"
        return await super().get_raw_url(url, clean_all=clean_all, headers=headers)

    async def _do_parse(self, raw_url: str):
        result = await self._fetch_api_result(raw_url)
        if result.article_markdown:
            refs = _article_image_refs(result.article_markdown)
            return RichTextParseResult(
                title=result.article_title or result.desc,
                media=refs or None,
                markdown_content=result.article_markdown,
            )
        match result.type:
            case DouyinMediaType.VIDEO:
                return self._build_video_result(result)
            case DouyinMediaType.IMAGE:
                if not result.image_list:
                    raise ContentUnavailableError("抖音图文没有可下载的图片")
                return self._build_image_result(result)
            case _:
                raise ParseError("不支持的抖音作品类型")

    @staticmethod
    async def _resolve_short_url_via_warp(url: str) -> str | None:
        import httpx

        from parsers.fork_pixiv import _pixiv_proxy

        proxy = _pixiv_proxy()
        if not proxy:
            return None
        try:
            async with httpx.AsyncClient(proxy=proxy, timeout=15) as client:
                response = await client.get(
                    url, follow_redirects=False, headers={"User-Agent": UA}
                )
            location = response.headers.get("location")
            host = (urlparse(location).hostname or "").lower() if location else ""
            if location and (
                host in ("douyin.com", "iesdouyin.com") or host.endswith((".douyin.com", ".iesdouyin.com"))
            ):
                return location
        except Exception as e:  # WARP 不可用回退原路径
            logger.debug(f"抖音短链 WARP 解析失败，回退直连: {type(e).__name__}: {redact_text(str(e))}")
        return None

    @staticmethod
    def _build_video_result(result: ForkDouyinApiResult) -> ForkDouyinVideoParseResult:
        if result.video is None:
            from parsehub.types import ContentUnavailableError

            raise ContentUnavailableError("未获取到视频")
        return ForkDouyinVideoParseResult(title=result.desc, video=result.video)

    async def _fetch_api_result(self, raw_url: str) -> ForkDouyinApiResult:
        # 项目自己的取数流程：与上游 _fetch_api_result 一致的回退级联
        #（网页端 → 移动端），仅把解析结果换成项目自有的 ForkDouyinApiResult。
        web_cookie = self.cookie.get_value() or {}

        async def fetch_web() -> ForkDouyinApiResult:
            web_crawler = DouyinWebCrawler(proxy=self.proxy, cookie=web_cookie)
            async with _douyin_web_gate():
                response = await web_crawler.parse(raw_url)
            return ForkDouyinApiResult.parse(response)

        async def fetch_mobile() -> ForkDouyinApiResult:
            mobile_device = DouyinMobileDevice.resolve()
            app_crawler = DouyinMobileCrawler(proxy=self.proxy, device=mobile_device)
            response = await app_crawler.parse(raw_url)
            return ForkDouyinApiResult.parse(response)

        stages: list[FallbackStage[ForkDouyinApiResult]] = []
        if web_cookie:
            stages.append(FallbackStage("网页端", fetch_web, cookie=True))
        stages.append(FallbackStage("移动端", fetch_mobile))
        return await self._fallback(*stages)
