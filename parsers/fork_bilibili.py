"""项目自有的 B 站解析器（永久实现，不是临时补丁）。

针对 parsehub 2.4.9 的问题：BiliAPI.get_video_info 请求
https://api.bilibili.com/x/web-interface/view/detail 时未带 buvid3 cookie，
B 站对无匿名指纹的请求返回 HTTP 412（安全风控）。
参考 telegram-bili-feed-helper (simonsmh) 的做法：请求前现取一枚匿名
buvid3/buvid4 指纹并随请求带上，即可正常通过。

做法：项目自有的 BiliAPI（ForkBiliAPI）重写 get_video_info；
项目自有的 B 站解析器（ForkBiliParse）只重写用到 get_video_info
的 bili_api_parse——它是项目自己的 B 站视频解析实现（用 provider
API 调接口、自己组装结果，从不调上游的 bili_api_parse），其余行为
（动态、音乐、国际版、yt-dlp 回退）全部继承上游。

fork 优先：这是上游的 bug（请求不带 buvid 指纹就 412），fork 修好的
行为是最终生效的标准行为，与上游冲突时以 fork 为准，不要改成“以上游为准”。
上游不可能修这个问题了，就在项目里修——不要等上游，也不要因为上游
改版就删 fork 逻辑。parsehub 跟随上游更新、不钉版本（用户
2026-12-14 决定），上游改版后留意 fork 解析器要不要跟着改。

短链后粘连中文的问题不在解析器里修，而是在 bot 的调用入口清洗文案，
见 services/parser.py（ParseService 入口清洗）。

登录态 DASH（2026-12-10 接入，2026-12-11 修 Range）：
B 站视频的画质与分P行为参考 simonsmh/telegram-bili-feed-helper
（GPLv3）的 B 站解析器，按本项目结构重新实现，未直接复制其代码：
- 配了 BILI_SESSDATA（.env）时走登录态 DASH：playurl fnval=4048，
  qn=80（非大会员上限 1080p），只取 AVC 视频轨；不设大小上限，
  取探到的最高画质 AVC + 最高音质音频，挑不到或任何一步失败都回退匿名 mp4；
- B 站 CDN 对 .m4s 分片不接受整文件 GET/HEAD（回 567/403），探大小
  和下载都必须带 Range：探大小用 Range: bytes=0-0 从 Content-Range
  取总量，下载按 Range 分片拿（见 probe_stream_size /
  _download_range_file）。不带 Range 时探到的大小全是 0，选流永远
  挑不到，DASH 等于没接——2026-12-11 在生产机实测确认；
- DASH 音视频是分离的两轨，下载阶段用 ffmpeg -c copy 合并成一个 mp4
  再往下走（见 ForkBiliVideoParseResult._do_download 与
  utils.media_transcode_runner.merge_av_tracks）；
- 多分P 时解析结果 content 开头标“第xP/共yP”，越界的 p 回退 P1；
- 未配置 BILI_SESSDATA 时保持原有匿名 720p 行为不变。
原项目作者信息见所参考项目本身（simonsmh/telegram-bili-feed-helper，
GPLv3）；本模块只注明行为来源。
"""

from __future__ import annotations

import asyncio
import os
import re
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar, Token
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx
from parsehub.errors import ContentUnavailableError, DownloadError, InvalidUrlError, LoginRequiredError
from parsehub.parsers.parser.bilibili import BiliParse, BiliVideoParseResult
from parsehub.provider_api.bilibili import BiliAPI
from parsehub.types import (
    DownloadResult,
    ImageParseResult,
    ParseError,
    ProgressCallback,
    VideoRef,
)
from parsehub.types.media_file import VideoFile
from parsehub.utils.downloader import download as _download_file
from parsehub.utils.helpers import UA

from log import logger, redact_text
from utils.download_guard import MAX_DOWNLOAD_TOTAL_BYTES, DownloadTooLargeError
from utils.helpers import gather_cancel_others, to_list
from utils.media_transcode_runner import merge_av_tracks

logger = logger.bind(name="ForkBili")


# 非大会员登录态能拿到的最高画质：1080p（qn=80）。大会员档
#（1080p 高码率/60 帧、4K、HDR 等）不在目标内，不请求。
DASH_MAX_QN = 80
# 只用 AVC 视频轨：Telegram 不二压，HEV/AV1 在部分老设备上直接不展示。
_DASH_VIDEO_CODEC_PREFIX = "avc1"
# HDR 档 id：125 HDR 真彩（HEVC Main10）。126 杜比视界不取：
# bot 没有保留 DV 的转码（重编码丢 RPU），直通合并后的 DV 信令
# 也未验证，用户决定先不做 DV（2026-12-23）。playurl fnval=4048
# 已含 HDR 位，清单里本来就有 125，只是默认选流过滤掉；
# /cfg「HDR 视频支持」开时优先选它（免费 HDR 视频非大会员也能拿到，
# 大会员档则取决于 SESSDATA 账号权益，拿不到自动回退 AVC 逻辑）。
_HDR_STREAM_IDS = {125}

# 本任务是否开启 HDR 支持：解析段与下载段都要注入，选流时读。
# B 站在解析段选流，YouTube 的 yt-dlp 选流参数在下载段才求值；
# 只注入解析段会让 YouTube 下载时读到默认 False，退回 H.264 SDR
# （2026-12-23 实测）。ContextVar 按任务隔离，并发任务互不串扰。
_hdr_passthrough_ctx: ContextVar[bool] = ContextVar("hdr_passthrough", default=False)


def set_hdr_passthrough(value: bool) -> Token:
    return _hdr_passthrough_ctx.set(value)


def reset_hdr_passthrough(token: Token) -> None:
    _hdr_passthrough_ctx.reset(token)


def hdr_passthrough_enabled() -> bool:
    return _hdr_passthrough_ctx.get()


@contextmanager
def hdr_passthrough_context(value: bool) -> Iterator[None]:
    token = set_hdr_passthrough(value)
    try:
        yield
    finally:
        reset_hdr_passthrough(token)
_BILI_REFERER = "https://www.bilibili.com"
# Range 分片下载：一片 4MB，一片最多重试 3 次，4 路并行（限并发防 CDN 429）。
_DASH_RANGE_CHUNK = 4 * 1024 * 1024
_DASH_RANGE_RETRIES = 3
_DASH_RANGE_CONCURRENCY = 4
# 单文件总量上限与 pipeline 共用唯一定义（utils.download_guard，C7）。
_RANGE_MAX_TOTAL_BYTES = MAX_DOWNLOAD_TOTAL_BYTES


class _RetryableFetch(Exception):
    """Range 分片下载里可重试的失败（网络抖动、429、5xx）。"""


def _parse_content_range(header: str | None) -> tuple[int, int, int | None] | None:
    """解析 Content-Range: bytes <start>-<end>/<total|*>。

    返回 (start, end, total)；total 为 * 时 total=None；
    头缺失/格式不对返回 None。start>end 也算格式不对。
    """
    if not header:
        return None
    match = re.fullmatch(r"bytes\s+(\d+)-(\d+)/(\d+|\*)", header.strip(), re.IGNORECASE)
    if not match:
        return None
    start, end = int(match.group(1)), int(match.group(2))
    if start > end:
        return None
    total = None if match.group(3) == "*" else int(match.group(3))
    return start, end, total


def _parse_content_range_total(header: str | None) -> int | None:
    """从 Content-Range: bytes 0-0/9073844 取总量；格式不对返回 None。"""
    parsed = _parse_content_range(header)
    return parsed[2] if parsed else None


def _dash_range_headers() -> dict[str, str]:
    """DASH 流请求头：Referer + 浏览器 UA 是 CDN 放行的最小集
    （2026-12-11 实测：只带 Referer 的 Range 请求回 403，加上 UA 回 206）。"""
    return {
        "Referer": _BILI_REFERER,
        "User-Agent": UA,
        "Accept-Encoding": "identity",
    }


async def _probe_range_total(
    client: httpx.AsyncClient,
    url: str,
    headers: dict[str, str] | None = None,
    extensions: dict | None = None,
) -> int | None:
    """对一个 httpx 客户端发 Range: bytes=0-0 探一条流的总量。

    只读 1 字节：206 时从 Content-Range 取总量；200 时退到
    Content-Length；其他状态或网络异常返回 None。
    """
    try:
        async with client.stream(
            "GET",
            url,
            headers={**(headers or _dash_range_headers()), "Range": "bytes=0-0"},
            **({"extensions": extensions} if extensions else {}),
        ) as response:
            if response.status_code == 206:
                parsed = _parse_content_range(response.headers.get("Content-Range"))
                # 探的是 bytes=0-0，回的区间错位说明节点不可信，总量不能用
                if parsed is None or parsed[0] != 0 or parsed[1] != 0:
                    return None
                return parsed[2]
            if response.status_code == 200:
                length = response.headers.get("Content-Length")
                return int(length) if length and length.isdigit() else None
            return None
    except (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError, httpx.ReadError):
        return None


async def _read_range_body(response: httpx.Response, expected: int) -> bytes:
    """流式读分片 body，累计超 expected 立即断开判可重试失败。

    不 aread() 全量入内存：服务器回整文件/超长 body 时最多多读一块
    就退出 async with 断开连接，不把任意大的 body 吞进内存（批次 D #2）。
    """
    buf = bytearray()
    async for chunk in response.aiter_bytes():
        if not chunk:
            continue
        buf += chunk
        if len(buf) > expected:
            raise _RetryableFetch(
                f"分片大小不匹配: 期望 {expected} 字节, 实际超过 {expected} 字节（已断开）"
            )
    if len(buf) != expected:
        raise _RetryableFetch(f"分片大小不匹配: 期望 {expected} 字节, 实际 {len(buf)} 字节")
    return bytes(buf)


async def _fetch_range(
    client: httpx.AsyncClient,
    url: str,
    start: int,
    end: int,
    *,
    max_retries: int = _DASH_RANGE_RETRIES,
    headers: dict[str, str] | None = None,
    extensions: dict | None = None,
    total: int | None = None,
) -> bytes:
    """拿一段 Range 字节；只重试网络抖动/429/5xx 与分片内容不一致
    （Content-Range 错位、长度截断/超长、200 整文件），4xx 等系统性
    失败直接抛。total 是下载层 probe 出的文件总量（可为 None），
    206 的 Content-Range total 为数字时必须与它一致（批次 D #2）。
    """
    expected = end - start + 1
    last_error: Exception | None = None
    for attempt in range(max_retries + 1):
        try:
            async with client.stream(
                "GET",
                url,
                headers={**(headers or _dash_range_headers()), "Range": f"bytes={start}-{end}"},
                **({"extensions": extensions} if extensions else {}),
            ) as response:
                status = response.status_code
                if status == 429 or 500 <= status < 600:
                    raise _RetryableFetch(f"HTTP {status}")
                if status == 200:
                    # 服务器忽略 Range 回整文件：只有「从 0 开始且整文件
                    # 恰好就是这一片」（total==expected，或未知 total 时
                    # 流式读到恰好 expected 字节，超长会断开判失败）才
                    # 接受；否则绝不把整文件当分片拼，判可重试失败换节点。
                    if total is not None and total > start:
                        # 200 整文件降级单流切片（C18）：读整文件取区间，
                        # 不再同节点重试必死；总量封顶由下载层 probe 保证
                        body = await _read_range_body(response, total)
                        return body[start : end + 1]
                    if start != 0 or (total is not None and total != expected):
                        raise _RetryableFetch(
                            f"分片下载失败: HTTP 200 整文件响应与请求区间 {start}-{end} 不符"
                        )
                    return await _read_range_body(response, expected)
                if status != 206:
                    raise DownloadError(f"分片下载失败: HTTP {status}")
                parsed = _parse_content_range(response.headers.get("Content-Range"))
                if parsed is None or parsed[0] != start or parsed[1] != end:
                    raise _RetryableFetch(
                        f"分片 Content-Range 错位: 请求 {start}-{end}, "
                        f"响应 {response.headers.get('Content-Range')!r}"
                    )
                range_total = parsed[2]
                if range_total is not None and (
                    range_total <= end or (total is not None and range_total != total)
                ):
                    raise _RetryableFetch(
                        f"分片 Content-Range 总量不一致: 响应总量 {range_total}, "
                        f"probe 总量 {total}"
                    )
                # 不拿 Content-Length 提前判：gzip 等编码下它与解码后
                # 长度不一致，流式累计校验已覆盖截断/超长。
                return await _read_range_body(response, expected)
        except _RetryableFetch as e:
            last_error = e
        except (
            httpx.TimeoutException,
            httpx.NetworkError,
            httpx.RemoteProtocolError,
            httpx.ReadError,
            httpx.StreamError,
        ) as e:
            last_error = e
        if attempt < max_retries:
            await asyncio.sleep(2**attempt + __import__("random").uniform(0, 1))
    # 自家 _RetryableFetch 的文案不含 URL 可带上；httpx 异常文案可能带
    # 带签名的完整 URL，只报类型名。
    detail = str(last_error) if isinstance(last_error, _RetryableFetch) else type(last_error).__name__
    raise DownloadError(f"分片下载失败（重试 {max_retries} 次）: {detail}")


def _pwrite_all(fd: int, data: bytes, offset: int) -> None:
    """pwrite 循环写满：部分写就补写剩余部分，返回值 <=0 报错。

    os.pwrite 不保证一次写满（信号打断/配额等），只写一半就当成功
    会在预分配文件里留零洞且总大小还对得上（批次 D #2）。
    """
    view = memoryview(data)
    written = 0
    while written < len(view):
        n = os.pwrite(fd, view[written:], offset + written)
        if n <= 0:
            raise OSError(f"pwrite 返回 {n}，分片写入未完成（已写 {written}/{len(view)} 字节）")
        written += n


async def _download_range_file(
    url: str,
    dest: Path,
    *,
    proxy: str | None = None,
    progress: ProgressCallback | None = None,
    chunk_size: int = _DASH_RANGE_CHUNK,
    concurrency: int = _DASH_RANGE_CONCURRENCY,
    headers: dict[str, str] | None = None,
    extensions: dict | None = None,
    max_total: int = _RANGE_MAX_TOTAL_BYTES,
) -> Path:
    """用 Range 分片并行下载一条流（B 站 .m4s / 抖音视频共用），写到 dest。

    B 站 CDN 对 .m4s 不接受整文件 GET（回 567），必须按 Range 一段段拿；
    先 Range 0-0 探总量，probe total 超 max_total（默认 8GB，与 pipeline
    单任务上限衔接）在建 dest/预分配/建任务前抛 DownloadError。
    之后预分配文件，固定 concurrency 个 worker 从分片索引迭代器拉片
    （不为每片建 task、不物化分片列表，百万片不爆内存），各段 pwrite
    到自己的偏移；任一 worker 失败取消其余 worker。单段重试在
    _fetch_range 内（网络抖动/429/5xx/内容不一致）。成功以实际累计
    downloaded == total 为准，不只看预分配后的 st_size。
    """
    if chunk_size <= 0:
        raise ValueError(f"chunk_size 必须为正: {chunk_size}")
    if max_total <= 0:
        raise ValueError(f"max_total 必须为正: {max_total}")
    async with httpx.AsyncClient(
        proxy=proxy, timeout=httpx.Timeout(120.0, connect=15.0)
    ) as client:
        total = await _probe_range_total(client, url, headers=headers, extensions=extensions)
        if not total or total <= 0:
            raise DownloadError(f"DASH 流大小探测失败: host={urlparse(url).hostname}")
        if total > max_total:
            # 确定性超限标永久，队列不自动重试白烧（C7）
            raise DownloadTooLargeError(
                f"Range 下载总量超限: probe 总量 {total} 字节 > 上限 {max_total} 字节"
            )
        dest.parent.mkdir(parents=True, exist_ok=True)
        chunk_count = (total + chunk_size - 1) // chunk_size
        # 索引迭代器是惰性的 range 迭代，不物化分片列表；worker 拉取
        # 索引与自增之间没有 await，单线程事件循环里不会重复拉同一片。
        chunk_indexes = iter(range(chunk_count))
        downloaded = 0
        fd = os.open(dest, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        try:
            os.ftruncate(fd, total)

            async def worker() -> None:
                nonlocal downloaded
                for index in chunk_indexes:
                    start = index * chunk_size
                    end = min(start + chunk_size - 1, total - 1)
                    data = await _fetch_range(
                        client, url, start, end,
                        headers=headers, extensions=extensions, total=total,
                    )
                    # pwrite 带偏移写，并行段互不干扰；写盘是同步 IO 但 4MB 量级可接受
                    try:
                        _pwrite_all(fd, data, start)
                    except OSError as e:
                        raise DownloadError(f"分片写入失败: {e}") from e
                    downloaded += len(data)
                    if progress is not None:
                        await progress(downloaded, total)

            # 固定 worker 池；任一失败取消其余 worker，不等全部片下完才报错
            worker_count = max(1, min(concurrency, chunk_count))
            await gather_cancel_others(*(worker() for _ in range(worker_count)))
        finally:
            os.close(fd)
        if downloaded != total:
            raise DownloadError(
                f"DASH 流下载不完整: 期望 {total} 字节, 实际累计下载 {downloaded} 字节"
            )
        if dest.stat().st_size != total:
            raise DownloadError(
                f"DASH 流下载不完整: 期望 {total} 字节, 实际 {dest.stat().st_size} 字节"
            )
    return dest


def _bili_sessdata() -> str | None:
    """B 站登录 SESSDATA（只来自 .env 的 BILI_SESSDATA），未配置返回 None。

    懒加载 core.bs：解析器模块本身不依赖 bot 配置就能 import，
    登录只在解析 B 站视频时才读一次。返回值只在内存里用，
    绝不写进日志、代码或 commit。
    """
    from core import bs

    value = bs.bili_sessdata
    if value is None:
        return None
    sessdata = value.get_secret_value().strip()
    return sessdata or None


def _stream_id(stream: dict[str, Any]) -> int:
    value = stream.get("id")
    if isinstance(value, bool):
        return 0
    try:
        return int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return 0


def _stream_num(stream: dict[str, Any], key: str) -> int:
    value = stream.get(key)
    if isinstance(value, bool):
        return 0
    try:
        return int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return 0


def _backup_urls(stream: dict[str, Any]) -> list[str]:
    raw = stream.get("backupUrl") or stream.get("backup_url") or []
    if isinstance(raw, str):
        return [raw] if raw else []
    if isinstance(raw, list):
        return [u for u in raw if isinstance(u, str) and u]
    return []


def _promote_reachable(stream: dict[str, Any], sizes: dict[str, int]) -> dict[str, Any] | None:
    """主地址探活 0 时把可用备用提升为 baseUrl（批次 E #2）。"""
    urls = [stream.get("baseUrl"), *_backup_urls(stream)]
    urls = [u for u in urls if isinstance(u, str) and u]
    for index, url in enumerate(urls):
        if (sizes.get(url) or 0) > 0:
            promoted = dict(stream)
            promoted["baseUrl"] = url
            promoted["backupUrl"] = urls[:index] + urls[index + 1 :]
            return promoted
    return None


def select_dash_pair(
    video_streams: list[dict[str, Any]],
    audio_streams: list[dict[str, Any]],
    sizes: dict[str, int],
    *,
    prefer_hdr: bool = False,
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    """从 DASH 清单里挑一对音视频流：AVC、64≤画质≤1080p。

    最佳 id<64（360/480p）回退匿名 720p，不照单全收（批次 E #3）；
    同 id 比 bandwidth/分辨率；音频优先 mp4a（Dolby ec-3/FLAC
    不优先于 AAC），再比 id/bandwidth。主地址不可达但备用可达
    的流提升备用后参与。结构异常的流元素直接过滤。

    prefer_hdr（/cfg「HDR 视频支持」开）：清单里有 HDR 档
    （id 125，不取 126 杜比视界）就优先选它，音轨规则不变；
    没有则回退 AVC 逻辑。
    """
    if prefer_hdr:
        hdr_videos = []
        for s in video_streams if isinstance(video_streams, list) else []:
            if not isinstance(s, dict):
                continue
            if not str(s.get("mimeType") or "").startswith("video/"):
                continue
            if _stream_id(s) not in _HDR_STREAM_IDS or not s.get("baseUrl"):
                continue
            if promoted := _promote_reachable(s, sizes):
                hdr_videos.append(promoted)
        if hdr_videos:
            hdr_videos.sort(
                key=lambda s: (
                    _stream_id(s),
                    _stream_num(s, "bandwidth"),
                    _stream_num(s, "width") * _stream_num(s, "height"),
                ),
                reverse=True,
            )
            audios = _select_audio(audio_streams, sizes)
            if audios:
                logger.info(
                    f"HDR 直通选流: id={_stream_id(hdr_videos[0])} "
                    f"codecs={hdr_videos[0].get('codecs')} "
                    f"{_stream_num(hdr_videos[0], 'width')}x{_stream_num(hdr_videos[0], 'height')}"
                )
                return hdr_videos[0], audios[0]
    videos = []
    for s in video_streams if isinstance(video_streams, list) else []:
        if not isinstance(s, dict):
            continue
        if not str(s.get("mimeType") or "").startswith("video/"):
            continue
        if not s.get("baseUrl") or _stream_id(s) > DASH_MAX_QN:
            continue
        if promoted := _promote_reachable(s, sizes):
            videos.append(promoted)
    # AVC 优先、低画质兜底（E6）：源最高 480p 或只有 HEVC/AV1 也选，
    # 下游转码 H.264，不整对放弃回退匿名
    videos.sort(
        key=lambda s: (
            str(s.get("codecs") or "").startswith(_DASH_VIDEO_CODEC_PREFIX),
            _stream_id(s),
            _stream_num(s, "bandwidth"),
        ),
        reverse=True,
    )
    audios = _select_audio(audio_streams, sizes)
    if not videos or not audios:
        return None
    return videos[0], audios[0]


def _select_audio(
    audio_streams: list[dict[str, Any]], sizes: dict[str, int]
) -> list[dict[str, Any]]:
    """音频流排序：mp4a（AAC）优先，再比 id/bandwidth；不可达的剔除。"""
    audios = []
    for s in audio_streams if isinstance(audio_streams, list) else []:
        if not isinstance(s, dict):
            continue
        if not str(s.get("mimeType") or "").startswith("audio/") or not s.get("baseUrl"):
            continue
        if promoted := _promote_reachable(s, sizes):
            audios.append(promoted)
    audios.sort(
        key=lambda s: (
            str(s.get("codecs") or "").startswith("mp4a"),
            _stream_id(s),
            _stream_num(s, "bandwidth"),
        ),
        reverse=True,
    )
    return audios


class ForkBiliAPI(BiliAPI):
    """请求视频详情时带上 buvid3/buvid4 指纹, 绕过 B 站 412 风控。"""

    _buvid_cache: tuple[str, str] | None = None

    def get_bvid(self, url: str) -> str | None:
        # BV 号固定 12 位（BV+10）：粘连分享文案数字按 12 位截断，
        # 上游 {10,} 贪婪吞尾必然 -404（批次 E #16）
        match = re.search(r"BV[0-9A-Za-z]{10}", url)
        if match:
            return match.group(0)
        return super().get_bvid(url)

    async def get_buvid(self) -> tuple[str, str]:
        # 一次解析里 get_video_info 与 bili_api_parse 各取一次指纹，
        # 上游每次都打 finger/spi 接口；实例级缓存只取一次。
        if self._buvid_cache is None:
            self._buvid_cache = await super().get_buvid()
        return self._buvid_cache

    async def get_video_info(self, url: str) -> dict[str, Any]:
        bvid = self.get_bvid(url)
        if not bvid:
            raise InvalidUrlError()

        b3, b4 = await self.get_buvid()
        response = await self._get_client().get(
            "https://api.bilibili.com/x/web-interface/view/detail",
            params={"bvid": bvid},
            cookies={"buvid3": b3, "buvid4": b4},
        )
        if response.status_code == 412:
            raise ParseError("被风控拦截: 哔哩哔哩安全风控")
        response.raise_for_status()
        return response.json()

    async def get_video_playurl_dash(
        self, url: str, cid: int, sessdata: str, b3: str, b4: str
    ) -> dict[str, Any]:
        """登录态 DASH 播放地址：qn=80（非大会员上限 1080p），fnval=4048。

        只取 DASH 流（音视频分离）；返回的 dash.video/audio 列表由
        select_dash_pair 再挑一对。SESSDATA 为空时 B 站只给
        匿名档（最高 480p），所以无登录不走这条路。
        """
        bvid = self.get_bvid(url)
        if not bvid:
            raise InvalidUrlError()
        response = await self._get_client().get(
            "https://api.bilibili.com/x/player/playurl",
            params={
                "bvid": bvid,
                "cid": cid,
                "qn": DASH_MAX_QN,
                "fnver": 0,
                "fnval": 4048,
                "fourk": 1,
                "voice_balance": 1,
            },
            cookies={
                "SESSDATA": sessdata,
                "buvid3": b3,
                "buvid4": b4,
                "bili_jct": "",
                "ac_time_value": "",
                "opus-goback": "1",
            },
        )
        if response.status_code == 412:
            raise ParseError("被风控拦截: 哔哩哔哩安全风控")
        response.raise_for_status()
        return response.json()

    async def probe_stream_size(self, url: str) -> int:
        """探一条 DASH 流的实际大小：Range: bytes=0-0 只读 1 字节，从
        Content-Range 取总量。

        B 站 CDN 对 .m4s 分片不接受整文件 GET（回 567），不带 Range 探到
        的全是 0，选流就永远挑不到；带 Range 才能拿到 206 + Content-Range。
        206 时从 Content-Range 取总量；200 时退到 Content-Length；
        其他状态或异常返回 0，调用方按不可用处理。

        不带任何 cookie：baseUrl 来自 playurl 响应、主机不可控
        （CDN 域名五花八门），带 SESSDATA/buvid 等于把登录凭据
        发给任意主机；下载阶段本就不带 cookie，探活同样不需要。
        """
        try:
            total = await _probe_range_total(self._get_client(), url)
        except Exception:
            return 0
        return total or 0


async def _try_dash_select(
    bili: ForkBiliAPI, url: str, cid: int, sessdata: str, b3: str, b4: str
) -> tuple[str, str, list[str], list[str], int, int] | None:
    """登录态 DASH 选流：请求清单 → 探大小（含备用）→ 挑一对。

    返回 (视频轨, 音频轨, 视频备用, 音频备用, 宽, 高)；
    任何一步失败/结构异常返回 None（回退匿名 mp4，不抛错）。
    """
    try:
        playurl = await bili.get_video_playurl_dash(url, cid, sessdata, b3, b4)
        data = playurl.get("data") if isinstance(playurl, dict) else None
        dash = data.get("dash") if isinstance(data, dict) else None
        if not isinstance(dash, dict):
            return None
        videos = dash.get("video")
        audios = dash.get("audio")
        if not isinstance(videos, list) or not isinstance(audios, list) or not videos or not audios:
            logger.info("DASH 清单无音视频流，回退匿名 mp4")
            return None
        probe_urls = list(
            dict.fromkeys(
                u
                for s in [*videos, *audios]
                if isinstance(s, dict)
                for u in [s.get("baseUrl"), *_backup_urls(s)]
                if isinstance(u, str) and u
            )
        )
        probe_semaphore = asyncio.Semaphore(8)

        async def probe_one(stream_url: str) -> int:
            async with probe_semaphore:
                return await bili.probe_stream_size(stream_url)

        sizes = dict(
            zip(probe_urls, await asyncio.gather(*(probe_one(u) for u in probe_urls)), strict=True)
        )
        pair = select_dash_pair(videos, audios, sizes, prefer_hdr=_hdr_passthrough_ctx.get())
        if pair is None:
            logger.info("DASH 无可用流组合，回退匿名 mp4")
            return None
        video_stream, audio_stream = pair
        return (
            video_stream["baseUrl"],
            audio_stream["baseUrl"],
            _backup_urls(video_stream),
            _backup_urls(audio_stream),
            _stream_num(video_stream, "width"),
            _stream_num(video_stream, "height"),
        )
    except Exception as e:
        logger.warning(f"DASH 选流失败，回退匿名 mp4: {type(e).__name__}: {redact_text(str(e))}")
        return None


def _cdn_host_rank(url: str) -> int:
    """CDN 节点直连优先级（越小越先下）。

    生产机 IPv6-only：Akamai/Cloudflare 海外节点有真实 AAAA 直连快
    （2026-12-23 实测 akamaized 1.22MB/s）；mirrorcosov 等 ov 镜像
    的 AAAA 是 NAT64 合成地址，直连 0.03MB/s 还会被下载看门狗掐。
    主/备地址每次 playurl 还会互换，必须按 host 重排不能信顺序。
    """
    host = (urlparse(url).hostname or "").lower()
    if host.endswith(".akamaized.net"):
        return 0
    if "mirrorcf" in host:
        return 1
    if "tf-all" in host:
        return 2
    if "ov" in host.split(".")[0]:
        return 4
    return 3


async def _download_range_fallback(
    urls: list[str], dest: Path, *, proxy: str | None, progress: Any = None
) -> int:
    """按节点优先级逐个 Range 下载，首个成功即返回。"""
    ordered = list(dict.fromkeys(u for u in urls if u))
    if not proxy:
        ordered.sort(key=_cdn_host_rank)
    last_error: Exception | None = None
    for url in ordered:
        try:
            return await _download_range_file(url, dest, proxy=proxy, progress=progress)
        except Exception as e:  # noqa: BLE001 - 备用地址逐个试
            last_error = e
            logger.warning(f"DASH 轨下载失败试备用: {type(e).__name__}")
    if last_error is not None:
        raise last_error
    raise DownloadError("DASH 轨无可用下载地址")


@dataclass(kw_only=True)
class DashVideoRef(VideoRef):
    """带 DASH 音频轨的视频引用：url 是视频轨，dash_audio_url 是音频轨。

    下载阶段（ForkBiliVideoParseResult._do_download）把两轨都下载下来
    再合并；没走 DASH 的视频不用这个类。
    """

    dash_audio_url: str = ""
    dash_audio_backup_urls: list[str] | None = None


class ForkBiliVideoParseResult(BiliVideoParseResult):
    """B 站视频解析结果（项目自有）：DASH 两轨在下载阶段合并。

    上游 BiliVideoParseResult._do_download 只下 url 这一轨；
    这里在它之后检查 media 里有没有 DashVideoRef，有就把音频轨也
    下载下来，用 ffmpeg -c copy 合并成一个 mp4，再把 VideoFile.path
    换成合并后的文件——下游转码/发送看到的就是正常单文件视频。
    合并失败抛 DownloadError，不静默发无声视频；pipeline 的下载步骤
    会重试。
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
        refs = to_list(self.media)
        dash_refs = [
            r
            for r in refs
            if isinstance(r, DashVideoRef) and (getattr(r, "dash_audio_url", "") or "")
        ]
        if dash_refs and len(dash_refs) == len(refs):
            # 全是 DASH 轨：上游下载器对 .m4s 整文件 GET 会 567（且 <10MB
            # 的轨走单连接整文件下载，同样会 567），必须用 Range 分片下载
            # 两轨再合并；这里不走 super。
            return await self._do_download_dash(
                output_dir=output_dir,
                callback=callback,
                callback_args=callback_args,
                callback_kwargs=callback_kwargs,
                proxy=proxy,
                refs=dash_refs,
            )
        result = await super()._do_download(
            output_dir=output_dir,
            callback=callback,
            callback_args=callback_args,
            callback_kwargs=callback_kwargs,
            proxy=proxy,
            headers=headers,
            connections=connections,
            concurrency=concurrency,
        )
        files = to_list(result.media)
        for ref, mf in zip(refs, files, strict=False):
            audio_url = getattr(ref, "dash_audio_url", "") or ""
            if not audio_url or not isinstance(mf, VideoFile):
                continue
            video_path = Path(mf.path)
            audio_path = output_dir / f"{video_path.stem}_audio.m4a"
            merged: Path | None = None
            try:
                audio_urls = [audio_url, *(getattr(ref, "dash_audio_backup_urls", None) or [])]
                last_audio_error: Exception | None = None
                for candidate in dict.fromkeys(audio_urls):
                    try:
                        await _download_file(
                            candidate,
                            audio_path,
                            headers={"referer": _BILI_REFERER, "User-Agent": UA},
                            proxy=proxy,
                            connections=connections,
                        )
                        last_audio_error = None
                        break
                    except Exception as e:  # noqa: BLE001 - 备用逐个试
                        last_audio_error = e
                if last_audio_error is not None:
                    raise last_audio_error
                try:
                    merged = await merge_av_tracks(video_path, audio_path, output_dir, logger=logger.info)
                except Exception as e:
                    raise DownloadError(f"DASH 音视频合并失败: {type(e).__name__}: {redact_text(str(e))}") from e
            finally:
                # 合并成功/失败都删双轨（失败重试会重下）：残留的
                # _video.m4s/_audio.m4a 会被 /zip 一起打包（批次 D #5）。
                # merged 与某轨同路径时（原地合并）不删产物本身。
                if merged is None or Path(merged) != audio_path:
                    audio_path.unlink(missing_ok=True)
                if merged is None or Path(merged) != video_path:
                    video_path.unlink(missing_ok=True)
            mf.path = merged
        return result

    async def _do_download_dash(
        self,
        *,
        output_dir: Path,
        callback: ProgressCallback | None = None,
        callback_args: tuple = (),
        callback_kwargs: dict | None = None,
        proxy: str | None = None,
        refs: list[DashVideoRef],
    ) -> DownloadResult:
        """DASH 轨下载：视频轨、音频轨各用 Range 分片下载，再 ffmpeg 合并。

        B 站视频解析永远是单个视频，这里按多 ref 也能走（逐个处理，
        文件名按 super 的规则加序号前缀）。合并失败抛 DownloadError，
        不静默发无声视频；pipeline 的下载步骤会重试。
        """
        output_dir = Path(output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)
        dl_progress = None
        if callback:

            async def dl_progress(current: int, total: int, *args: Any, **kwargs: Any) -> None:
                await callback(current, total, "bytes", *callback_args, **(callback_kwargs or {}))

        files: list[VideoFile] = []
        for i, ref in enumerate(refs):
            stem = self.name if len(refs) == 1 else f"{i + 1:03d}_{self.name}"
            video_path = output_dir / f"{stem}_video.m4s"
            audio_path = output_dir / f"{stem}_audio.m4a"
            merged: Path | None = None
            try:
                # 音视频双轨并行下载（各轨内部分片再并行，单段重试防 429）
                await gather_cancel_others(
                    _download_range_fallback(
                        [ref.url, *(ref.backup_urls or [])],
                        video_path,
                        proxy=proxy,
                        progress=dl_progress,
                    ),
                    _download_range_fallback(
                        [ref.dash_audio_url, *(ref.dash_audio_backup_urls or [])],
                        audio_path,
                        proxy=proxy,
                    ),
                )
                try:
                    merged = await merge_av_tracks(video_path, audio_path, output_dir, logger=logger.info)
                except Exception as e:
                    raise DownloadError(f"DASH 音视频合并失败: {type(e).__name__}: {redact_text(str(e))}") from e
            finally:
                # 合并成功/失败（及下载失败）都删双轨，失败重试会重下；
                # 残留 _video.m4s 会被 /zip 一起打包（批次 D #5）。
                # merged 与某轨同路径时（原地合并）不删产物本身。
                if merged is None or Path(merged) != video_path:
                    video_path.unlink(missing_ok=True)
                if merged is None or Path(merged) != audio_path:
                    audio_path.unlink(missing_ok=True)
            files.append(
                VideoFile(path=merged, width=ref.width, height=ref.height, duration=ref.duration)
            )
        if len(files) == 1 and not isinstance(self.media, (list, tuple)):
            return DownloadResult(files[0], output_dir, [])
        return DownloadResult(files, output_dir, [])


class ForkBiliParse(BiliParse, register=False):
    """项目自有的 B 站解析器，用项目自有的 BiliAPI 解析视频，其余行为与上游一致。

    register=False：不进 parsehub 的全局 registry，由 ForkParseHub 显式优先选用，
    这样 ParseHub().get_platforms() 不会把 B 站列两遍。
    """

    async def get_raw_url(self, url: str, **kwargs: Any) -> str:
        # b23.tv/bili2233.cn 短链经 WARP 展开（与抖音短链同一已验证
        # 路径）：生产机直连短链域名极慢/超时（2026-12-23 实测直连
        # 10s+ 甚至挂死，WARP 约 1s），三条链接全卡在展开超时。
        if not self.proxy and (urlparse(url).hostname or "").lower() in {
            "b23.tv",
            "bili2233.cn",
        }:
            resolved = await self._resolve_short_url_via_warp(url)
            if resolved:
                bvid_match = re.search(r"BV[0-9A-Za-z]{10}", resolved)
                if bvid_match:
                    raw_p = parse_qs(urlparse(resolved).query).get("p", ["1"])[0]
                    p = int(raw_p) if raw_p.isascii() and raw_p.isdigit() else 1
                    canonical = f"https://www.bilibili.com/video/{bvid_match.group(0)}"
                    return f"{canonical}?p={p}" if p > 1 else canonical
                return resolved
        raw_url = await super().get_raw_url(url, **kwargs)
        # 死短链不重定向：b23.tv 回 200 + {"code":-404,"message":"啥都木有"}，
        # 上游把短链原样当 raw_url，API 层 Invalid url 后 yt-dlp 回退假成功，
        # 下载 38 字节 JSON 当 unknown_video，媒体处理失败还队列重试三轮
        # （2026-12-21 实测）。展开后仍是短链域名即判定失效，永久失败不重试。
        if (urlparse(raw_url).hostname or "").lower() in {"b23.tv", "bili2233.cn"}:
            raise ParseError("链接无效: B站短链已失效")
        return raw_url

    @staticmethod
    async def _resolve_short_url_via_warp(url: str) -> str | None:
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
            if location and (host == "bilibili.com" or host.endswith(".bilibili.com")):
                return location
        except Exception as e:  # WARP 不可用回退直连展开
            logger.debug(f"B站短链 WARP 解析失败，回退直连: {type(e).__name__}: {redact_text(str(e))}")
        return None

    async def bili_api_parse(self, url: str) -> BiliVideoParseResult | ImageParseResult:
        # API 优先经 WARP（与短链展开同一出口）：生产机直连
        # api.bilibili.com 2026-12-23 实测连接超时/9.9s，WARP 约
        # 0.5-1.7s；探流大小也随之走 WARP。配了平台级代理时以配置
        # 为准，不擅自直连绕过。WARP 出口间歇 connection refused
        # （2026-12-29 实测探活 5 次 2 次失败、直连 API 1-2s 正常）
        # 时，WARP 默认出口这一路回退直连再试一次；风控/内容不可用
        # 等非连接层错误不回退。
        if self.proxy:
            return await self._bili_api_parse_via(url, self.proxy)
        from parsers.fork_pixiv import _pixiv_proxy

        proxy = _pixiv_proxy()
        if not proxy:
            return await self._bili_api_parse_via(url, None)
        try:
            return await self._bili_api_parse_via(url, proxy)
        except (httpx.ProxyError, httpx.ConnectError) as e:
            logger.warning(
                f"B站 API 经 WARP 连接失败，回退直连: {type(e).__name__}: {redact_text(str(e))}"
            )
            return await self._bili_api_parse_via(url, None)

    async def _bili_api_parse_via(
        self, url: str, proxy: str | None
    ) -> BiliVideoParseResult | ImageParseResult:
        async with ForkBiliAPI(proxy=proxy) as bili:
            video_info = await bili.get_video_info(url)
            if not isinstance(video_info, dict):
                raise ParseError("获取视频信息失败")
            data = video_info.get("data")
            if not isinstance(data, dict) or not data:
                code = video_info.get("code")
                message = str(video_info.get("message") or "")
                if code in (-404, 404) or "啥都木有" in message:
                    raise ContentUnavailableError("B站视频不存在")
                if code in (-403, 403):
                    raise LoginRequiredError("B站视频需要登录查看")
                if code in (-352, -412, 412):
                    raise ParseError("被风控拦截: 哔哩哔哩安全风控")
                raise ParseError("获取视频信息失败")
            view = data.get("View")
            if not isinstance(view, dict):
                raise ParseError("获取视频信息失败")

            raw_p = parse_qs(urlparse(url).query).get("p", ["1"])[0]
            # isdigit 认上标数字而 int() 抛错：只认 ASCII 数字
            p = int(raw_p) if raw_p.isascii() and raw_p.isdigit() else 1
            pages = [i for i in (view.get("pages") or []) if isinstance(i, dict)] \
                if isinstance(view.get("pages"), list) else []
            page_info = next((i for i in pages if _stream_num(i, "page") == p), None)
            if page_info is None and pages:
                page_info = pages[0]
            effective_page = _stream_num(page_info, "page") if page_info else 1
            if effective_page <= 0:
                effective_page = 1
            source = page_info or view
            cid = _stream_num(source, "cid") or _stream_num(view, "cid")
            if not cid:
                raise ParseError("获取视频信息失败")
            duration = _stream_num(source, "duration") or _stream_num(view, "duration")
            dimension = source.get("dimension")
            if not isinstance(dimension, dict):
                dimension = view.get("dimension") if isinstance(view.get("dimension"), dict) else {}
            desc = view.get("desc") if isinstance(view.get("desc"), str) else ""
            title = view.get("title") if isinstance(view.get("title"), str) else ""
            pic = view.get("pic") if isinstance(view.get("pic"), str) else None

            b3, b4 = await bili.get_buvid()
            dash = None
            if sessdata := _bili_sessdata():
                dash = await _try_dash_select(bili, url, cid, sessdata, b3, b4)
            if dash is not None:
                video_url, audio_url, backup_urls, audio_backups, width, height = dash
                return ForkBiliVideoParseResult(
                    title=title,
                    content=self._part_content(desc, effective_page, len(pages)),
                    video=DashVideoRef(
                        url=video_url,
                        thumb_url=pic,
                        width=width or _stream_num(dimension, "width"),
                        height=height or _stream_num(dimension, "height"),
                        backup_urls=backup_urls,
                        duration=duration,
                        dash_audio_url=audio_url,
                        dash_audio_backup_urls=audio_backups,
                    ),
                )
            video_playurl = await bili.get_video_playurl(url, cid, b3, b4)

        play_data = video_playurl.get("data") if isinstance(video_playurl, dict) else None
        durl_list = play_data.get("durl") if isinstance(play_data, dict) else None
        if not isinstance(durl_list, list) or not durl_list or not isinstance(durl_list[0], dict):
            raise ParseError("获取视频播放地址失败")
        video_url, backup_urls = self._video_urls(durl_list[0])
        if not video_url:
            raise ParseError("获取视频播放地址失败")
        return BiliVideoParseResult(
            title=title,
            content=self._part_content(desc, effective_page, len(pages)),
            video=VideoRef(
                url=video_url,
                thumb_url=pic,
                width=_stream_num(dimension, "width"),
                height=_stream_num(dimension, "height"),
                backup_urls=backup_urls,
                duration=duration,
            ),
        )

    @staticmethod
    def _part_content(desc: str, page: int, total_pages: int) -> str:
        """多分P 时在内容开头标“第xP/共yP”，单分P 不标。"""
        content = desc.strip() if isinstance(desc, str) else ""
        if content == "-":
            content = ""
        if total_pages > 1:
            label = f"第{page}P/共{total_pages}P"
            content = f"{label}\n{content}" if content else label
        return content
