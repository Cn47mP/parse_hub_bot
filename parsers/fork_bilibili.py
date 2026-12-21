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
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx
from parsehub.errors import DownloadError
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

from log import logger
from utils.helpers import gather_cancel_others, to_list
from utils.media_transcode_runner import merge_av_tracks

logger = logger.bind(name="ForkBili")


# 非大会员登录态能拿到的最高画质：1080p（qn=80）。大会员档
#（1080p 高码率/60 帧、4K、HDR 等）不在目标内，不请求。
DASH_MAX_QN = 80
# 只用 AVC 视频轨：Telegram 不二压，HEV/AV1 在部分老设备上直接不展示。
_DASH_VIDEO_CODEC_PREFIX = "avc1"
_BILI_REFERER = "https://www.bilibili.com"
# Range 分片下载：一片 4MB，一片最多重试 3 次，4 路并行（限并发防 CDN 429）。
_DASH_RANGE_CHUNK = 4 * 1024 * 1024
_DASH_RANGE_RETRIES = 3
_DASH_RANGE_CONCURRENCY = 4


class _RetryableFetch(Exception):
    """Range 分片下载里可重试的失败（网络抖动、429、5xx）。"""


def _parse_content_range_total(header: str | None) -> int | None:
    """从 Content-Range: bytes 0-0/9073844 取总量；格式不对返回 None。"""
    if not header:
        return None
    match = re.fullmatch(r"bytes\s+\d+-\d+/(\d+)", header.strip(), re.IGNORECASE)
    return int(match.group(1)) if match else None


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
    cookies: dict[str, str] | None = None,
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
            cookies=cookies,
            **({"extensions": extensions} if extensions else {}),
        ) as response:
            if response.status_code == 206:
                return _parse_content_range_total(response.headers.get("Content-Range"))
            if response.status_code == 200:
                length = response.headers.get("Content-Length")
                return int(length) if length and length.isdigit() else None
            return None
    except (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError, httpx.ReadError):
        return None


async def _fetch_range(
    client: httpx.AsyncClient,
    url: str,
    start: int,
    end: int,
    *,
    max_retries: int = _DASH_RANGE_RETRIES,
    headers: dict[str, str] | None = None,
    extensions: dict | None = None,
) -> bytes:
    """拿一段 Range 字节；只重试网络抖动/429/5xx，4xx 等系统性失败直接抛。"""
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
                if status != 206:
                    raise DownloadError(f"分片下载失败: HTTP {status}")
                data = await response.aread()
            if len(data) != expected:
                raise DownloadError(f"分片大小不匹配: 期望 {expected} 字节, 实际 {len(data)} 字节")
            return data
        except _RetryableFetch as e:
            last_error = e
        except (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError, httpx.ReadError) as e:
            last_error = e
        if attempt < max_retries:
            await asyncio.sleep(2**attempt)
    raise DownloadError(f"分片下载失败（重试 {max_retries} 次）: {last_error}")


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
) -> Path:
    """用 Range 分片并行下载一条 DASH 流（.m4s），写到 dest。

    B 站 CDN 对 .m4s 不接受整文件 GET（回 567），必须按 Range 一段段拿；
    先 Range 0-0 探总量，预分配文件后按 chunk_size 分段、限并发并行拿，
    各段 pwrite 到自己的偏移，拿完校验总字节数。单段重试在 _fetch_range
    内（网络抖动/429/5xx）；任一段系统性失败等全部段收尾后抛
    DownloadError，不静默产出坏文件。
    """
    async with httpx.AsyncClient(
        proxy=proxy, timeout=httpx.Timeout(120.0, connect=15.0)
    ) as client:
        total = await _probe_range_total(client, url, headers=headers, extensions=extensions)
        if not total:
            raise DownloadError(f"DASH 流大小探测失败: {url}")
        dest.parent.mkdir(parents=True, exist_ok=True)
        ranges = [
            (start, min(start + chunk_size - 1, total - 1))
            for start in range(0, total, chunk_size)
        ]
        semaphore = asyncio.Semaphore(max(1, concurrency))
        downloaded = 0
        fd = os.open(dest, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        try:
            os.ftruncate(fd, total)

            async def fetch_one(start: int, end: int) -> None:
                nonlocal downloaded
                async with semaphore:
                    data = await _fetch_range(client, url, start, end, headers=headers, extensions=extensions)
                # pwrite 带偏移写，并行段互不干扰；写盘是同步 IO 但 4MB 量级可接受
                os.pwrite(fd, data, start)
                downloaded += len(data)
                if progress is not None:
                    await progress(downloaded, total)

            # 任一段失败取消其余段，不再等全部段下完才报错（审计第五批 #4）
            await gather_cancel_others(*(fetch_one(start, end) for start, end in ranges))
        finally:
            os.close(fd)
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


def select_dash_pair(
    video_streams: list[dict[str, Any]],
    audio_streams: list[dict[str, Any]],
    sizes: dict[str, int],
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    """从 DASH 清单里挑一对音视频流：AVC、画质 ≤1080p，不设大小上限。

    video_streams/audio_streams 是 playurl 返回的 dash.video/audio 原样；
    sizes 是 {baseUrl: 实际字节数}（调用方先探过，探不到记 0 当不可用）。
    返回 (视频流, 音频流)，挑不到返回 None（调用方回退匿名 mp4）。
    视频取探到的最高画质 AVC，音频取探到的最高音质；大小只用来判断
    流是否可达（>0 才算可用），不设上限——2026-12-11 起用户决定不要上限。
    """
    videos = [
        s
        for s in video_streams
        if (s.get("mimeType") or "").startswith("video/")
        and (s.get("codecs") or "").startswith(_DASH_VIDEO_CODEC_PREFIX)
        and isinstance(s.get("id"), int)
        and s["id"] <= DASH_MAX_QN
        and s.get("baseUrl")
    ]
    videos.sort(key=lambda s: s["id"], reverse=True)
    audios = [
        s
        for s in audio_streams
        if (s.get("mimeType") or "").startswith("audio/") and s.get("baseUrl")
    ]
    audios.sort(key=lambda s: s.get("id") or 0, reverse=True)
    audio_stream = None
    for a in audios:
        if (sizes.get(a["baseUrl"]) or 0) > 0:
            audio_stream = a
            break
    if audio_stream is None:
        return None
    for v in videos:
        if (sizes.get(v["baseUrl"]) or 0) > 0:
            return v, audio_stream
    return None


class ForkBiliAPI(BiliAPI):
    """请求视频详情时带上 buvid3/buvid4 指纹, 绕过 B 站 412 风控。"""

    _buvid_cache: tuple[str, str] | None = None

    async def get_buvid(self) -> tuple[str, str]:
        # 一次解析里 get_video_info 与 bili_api_parse 各取一次指纹，
        # 上游每次都打 finger/spi 接口；实例级缓存只取一次。
        if self._buvid_cache is None:
            self._buvid_cache = await super().get_buvid()
        return self._buvid_cache

    async def get_video_info(self, url: str) -> dict[str, Any]:
        bvid = self.get_bvid(url)
        if not bvid:
            raise ValueError(f"Invalid url: {url}")

        b3, b4 = await self.get_buvid()
        response = await self._get_client().get(
            "https://api.bilibili.com/x/web-interface/view/detail",
            params={"bvid": bvid},
            cookies={"buvid3": b3, "buvid4": b4},
        )
        if response.status_code == 412:
            raise Exception("由于触发哔哩哔哩安全风控策略，该次访问请求被拒绝。")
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
            raise ValueError(f"Invalid url: {url}")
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
            raise Exception("由于触发哔哩哔哩安全风控策略，该次访问请求被拒绝。")
        response.raise_for_status()
        return response.json()

    async def probe_stream_size(
        self, url: str, sessdata: str | None = None, b3: str = "", b4: str = ""
    ) -> int:
        """探一条 DASH 流的实际大小：Range: bytes=0-0 只读 1 字节，从
        Content-Range 取总量。

        B 站 CDN 对 .m4s 分片不接受整文件 GET（回 567），不带 Range 探到
        的全是 0，选流就永远挑不到；带 Range 才能拿到 206 + Content-Range。
        206 时从 Content-Range 取总量；200 时退到 Content-Length；
        其他状态或异常返回 0，调用方按不可用处理。
        """
        cookies = (
            {"SESSDATA": sessdata, "buvid3": b3, "buvid4": b4} if sessdata else None
        )
        try:
            total = await _probe_range_total(self._get_client(), url, cookies=cookies)
        except Exception:
            return 0
        return total or 0


async def _try_dash_select(
    bili: ForkBiliAPI, url: str, cid: int, sessdata: str, b3: str, b4: str
) -> tuple[str, str, list[str], int, int] | None:
    """登录态 DASH 选流：请求清单 → 探大小 → 挑一对。

    返回 (视频轨 url, 音频轨 url, 视频轨备用 url, 视频宽, 视频高)；
    任何一步失败返回 None（调用方回退匿名 mp4，不抛错）。
    """
    try:
        playurl = await bili.get_video_playurl_dash(url, cid, sessdata, b3, b4)
    except Exception as e:
        logger.warning(f"DASH 播放地址获取失败，回退匿名 mp4: {e}")
        return None
    dash = (playurl.get("data") or {}).get("dash") or {}
    videos = dash.get("video") or []
    audios = dash.get("audio") or []
    if not videos or not audios:
        logger.info("DASH 清单无音视频流，回退匿名 mp4")
        return None
    # 各流大小并行探测（限 8 路），不再逐个 await
    probe_urls = list(
        dict.fromkeys(
            stream_url
            for s in [*videos, *audios]
            if (stream_url := s.get("baseUrl"))
        )
    )
    probe_semaphore = asyncio.Semaphore(8)

    async def probe_one(stream_url: str) -> int:
        async with probe_semaphore:
            return await bili.probe_stream_size(stream_url, sessdata, b3, b4)

    sizes = dict(zip(probe_urls, await asyncio.gather(*(probe_one(u) for u in probe_urls)), strict=True))
    pair = select_dash_pair(videos, audios, sizes)
    if pair is None:
        logger.info("DASH 无可用流组合（无可用 AVC/音频），回退匿名 mp4")
        return None
    video_stream, audio_stream = pair
    width = int(video_stream.get("width") or 0)
    height = int(video_stream.get("height") or 0)
    backup_urls = [u for u in (video_stream.get("backupUrl") or []) if isinstance(u, str)]
    return video_stream["baseUrl"], audio_stream["baseUrl"], backup_urls, width, height


@dataclass(kw_only=True)
class DashVideoRef(VideoRef):
    """带 DASH 音频轨的视频引用：url 是视频轨，dash_audio_url 是音频轨。

    下载阶段（ForkBiliVideoParseResult._do_download）把两轨都下载下来
    再合并；没走 DASH 的视频不用这个类。
    """

    dash_audio_url: str = ""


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
            await _download_file(
                audio_url,
                audio_path,
                headers={"referer": _BILI_REFERER, "User-Agent": UA},
                proxy=proxy,
                connections=connections,
            )
            try:
                merged = await merge_av_tracks(video_path, audio_path, output_dir, logger=logger.info)
            except Exception as e:
                raise DownloadError(f"DASH 音视频合并失败: {e}") from e
            finally:
                audio_path.unlink(missing_ok=True)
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
            # 音视频双轨并行下载（各轨内部分片再并行，单段重试防 429）
            await gather_cancel_others(
                _download_range_file(ref.url, video_path, proxy=proxy, progress=dl_progress),
                _download_range_file(ref.dash_audio_url, audio_path, proxy=proxy),
            )
            try:
                merged = await merge_av_tracks(video_path, audio_path, output_dir, logger=logger.info)
            except Exception as e:
                raise DownloadError(f"DASH 音视频合并失败: {e}") from e
            finally:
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
        raw_url = await super().get_raw_url(url, **kwargs)
        # 死短链不重定向：b23.tv 回 200 + {"code":-404,"message":"啥都木有"}，
        # 上游把短链原样当 raw_url，API 层 Invalid url 后 yt-dlp 回退假成功，
        # 下载 38 字节 JSON 当 unknown_video，媒体处理失败还队列重试三轮
        # （2026-12-21 实测）。展开后仍是短链域名即判定失效，永久失败不重试。
        if (urlparse(raw_url).hostname or "").lower() in {"b23.tv", "bili2233.cn"}:
            raise ParseError("链接无效: B站短链已失效")
        return raw_url

    async def bili_api_parse(self, url: str) -> BiliVideoParseResult | ImageParseResult:
        # 项目自己的 B 站视频解析实现：调 ForkBiliAPI 取视频详情与播放地址，
        # 自己组装结果。写成项目代码而不是“上游方法改两行”，这样它不依赖
        # 上游 bili_api_parse 的内部结构，上游改版也不会让它悄悄失效。
        async with ForkBiliAPI(proxy=self.proxy) as bili:
            video_info = await bili.get_video_info(url)

            if not (data := video_info.get("data")):
                raise ParseError("获取视频信息失败")

            raw_p = parse_qs(urlparse(url).query).get("p", ["1"])[0]
            p = int(raw_p) if raw_p.isdigit() else 1  # 非数字 p 当 P1，不抛错
            view = data["View"]

            pages = view.get("pages") or []
            page_info = next((i for i in pages if i["page"] == p), None)
            if page_info is None and pages:
                page_info = pages[0]  # p 越界时回退默认P
            effective_page = page_info["page"] if page_info else 1

            cid = page_info["cid"] if page_info else view["cid"]
            duration = page_info["duration"] if page_info else view["duration"]
            dimension = page_info["dimension"] if page_info else view["dimension"]
            desc = view["desc"]

            b3, b4 = await bili.get_buvid()
            dash = None
            if sessdata := _bili_sessdata():
                dash = await _try_dash_select(bili, url, cid, sessdata, b3, b4)
            if dash is not None:
                video_url, audio_url, backup_urls, width, height = dash
                content = self._part_content(desc, effective_page, len(pages))
                return ForkBiliVideoParseResult(
                    title=data["View"]["title"],
                    content=content,
                    video=DashVideoRef(
                        url=video_url,
                        thumb_url=data["View"]["pic"],
                        width=width or dimension.get("width", 0),
                        height=height or dimension.get("height", 0),
                        backup_urls=backup_urls,
                        duration=duration,
                        dash_audio_url=audio_url,
                    ),
                )

            video_playurl = await bili.get_video_playurl(url, cid, b3, b4)

        durl = video_playurl["data"]["durl"][0]
        video_url, backup_urls = self._video_urls(durl)
        content = self._part_content(desc, effective_page, len(pages))
        return BiliVideoParseResult(
            title=data["View"]["title"],
            content=content,
            video=VideoRef(
                url=video_url,
                thumb_url=data["View"]["pic"],
                width=dimension.get("width", 0),
                height=dimension.get("height", 0),
                backup_urls=backup_urls,
                duration=duration,
            ),
        )

    @staticmethod
    def _part_content(desc: str, page: int, total_pages: int) -> str:
        """多分P 时在内容开头标“第xP/共yP”，单分P 不标。"""
        content = desc.strip()
        if content == "-":
            content = ""
        if total_pages > 1:
            label = f"第{page}P/共{total_pages}P"
            content = f"{label}\n{content}" if content else label
        return content
