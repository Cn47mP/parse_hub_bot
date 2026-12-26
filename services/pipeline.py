import asyncio
import copy
import inspect
import shutil
import stat
import tempfile
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from types import TracebackType
from typing import Any, Protocol

from easy_ai18n import PreLocaleSelector
from parsehub import DownloadResult
from parsehub.types import (
    AniRef,
    AnyParseResult,
    ImageRef,
    LivePhotoFile,
    LivePhotoRef,
    MultimediaParseResult,
    PostType,
    ProgressUnit,
    VideoRef,
)

from core import bs, pl_cfg
from log import logger
from parsers.fork_bilibili import hdr_passthrough_context
from parsers.fork_xhs import ForkXhsVideoParseResult
from services import ParseService
from services.cache import parse_cache
from services.covers import prefetch_covers
from services.lanes import Lane, classify_lane, lanes, url_parse_priority
from services.media import ProcessedMedia, is_tiny_non_media, process_media_files, process_slideshow_only
from services.media import progress as fmt_progress
from utils.download_guard import MAX_DOWNLOAD_TOTAL_BYTES, DownloadTooLargeError
from utils.helpers import to_list
from utils.media_probe import probe_file
from utils.media_video import is_hdr_video
from utils.retry import extract_retry_after, is_retryable_error, retry_async
from utils.url_safety import sanitize_ref_urls

logger = logger.bind(name="Pipeline")

# HDR 开关关、源视频只有 HDR（或下载后才探测到 HDR）时的状态提示。
# 不写「转码为 SDR」：现行转码不做色调映射，准确说法是 HDR 效果丢失。
# 写 /jxjx 是因为普通重发会被已完成跳过拦住。
HDR_ONLY_NOTICE = (
    "\n\n源视频仅有 HDR 版本，「HDR 视频支持」未开启，"
    "本次转码后 HDR 效果会丢失。如需保留，请在 /cfg 开启后使用 /jxjx 重新解析。"
)
HDR_DETECTED_NOTICE = (
    "\n\n检测到 HDR 视频，「HDR 视频支持」未开启，"
    "本次转码后 HDR 效果会丢失。如需保留，请在 /cfg 开启后使用 /jxjx 重新解析。"
)

# 各步总超时（审计第三批 #20）：解析/媒体处理此前无超时，平台挂死
# 或 ffmpeg 挂住能把请求无限期吊住。媒体处理含转码（上限 3h），
# 给 4h；解析给 5 分钟（内部已有重试+退避）。
PARSE_STEP_TIMEOUT = 300.0
MEDIA_STEP_TIMEOUT = 4 * 3600.0
# singleflight 等待上限：owner 异常挂死时等待者不无限等。
SINGLEFLIGHT_WAIT_TIMEOUT = 1800.0
# 主下载总量上限见 utils.download_guard（唯一定义，C7）。
# 下载无进展看门狗：CDN TCP 连上不回 HTTP 时单次下载能挂约 2 分钟、
# 重试 2 次共 6 分钟，下载名额全被挂死任务占住、队列塞死而机器
# 空转（2026-12-19 抖音 zjcdn 实测）。60 秒无任何进展（进度回调 /
# 落盘文件大小或 mtime 变化）即取消本次下载按可重试错误处理；
# 有进展的大文件不受影响，总超时仍为 30 分钟。
DOWNLOAD_STALL_TIMEOUT = 60.0
DOWNLOAD_STALL_POLL_INTERVAL = 5.0
# 吞吐看门狗（2026-12-19 追加）：NAT64 到 zjcdn 数据滴着来，有进展
# 所以无进展看门狗不触发，队列 16 条 10 分钟没完成。初版 60 秒窗口
# <100KB/s 把抖音全掐死了——NAT64 正常速率本来就低。放宽为 120 秒
# 窗口平均速率 <20KB/s，只掐真挂死不掐慢；已知总大小且已下载
# ≥90% 时不判（快下完了，掐掉重来更亏），不知总大小直接判。
DOWNLOAD_MIN_RATE_BYTES = 20 * 1024
DOWNLOAD_RATE_WINDOW = 120.0
DOWNLOAD_RATE_NEAR_COMPLETE = 0.9
# ≥90% 豁免的边界（批次 D #3）：剩余量太大时豁免等于放任滴速
# （1GB 的 95% 还剩 50MB，10KB/s 要滴 80 分钟），剩余 ≤10MB
# 才豁免；豁免持续超过 180s 仍滴速同样掐掉，不无限豁免。
DOWNLOAD_RATE_NEAR_COMPLETE_MAX_REMAINING = 10 * 1024**2
DOWNLOAD_RATE_NEAR_COMPLETE_MAX_SECONDS = 180.0


class DownloadStallError(Exception):
    """下载长时间无进展（连接挂死），可重试。"""


# 后台收尾任务强引用（取消竞态下清理转后台时防 GC）
_background_tasks: set[asyncio.Task[Any]] = set()


def _keep_background(task: asyncio.Task[Any]) -> None:
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)


async def _cancel_and_reap(task: asyncio.Task[Any]) -> None:
    """取消任务并等它收尾；等待再被取消时收尾转后台、取消上抛，
    不留孤儿任务。"""
    if task.done():
        return
    task.cancel()
    reap = asyncio.ensure_future(asyncio.gather(task, return_exceptions=True))
    try:
        await asyncio.shield(reap)
    except asyncio.CancelledError:
        _keep_background(reap)
        raise


async def _rmtree_async(path: Path | None) -> None:
    """大目录删除放线程池；debug_skip_cleanup 时保留现场。
    等待被取消时删除转后台继续，取消照常上抛。"""
    if path is None:
        return
    if bs.debug_skip_cleanup:
        logger.debug(f"debug_skip_cleanup=True 跳过清理: {path}")
        return
    task = asyncio.ensure_future(
        asyncio.to_thread(shutil.rmtree, path, ignore_errors=True)
    )
    try:
        await asyncio.shield(task)
    except asyncio.CancelledError:
        _keep_background(task)
        raise


def _dir_progress_snapshot(watch_dir: Path) -> tuple[int, int, int, int]:
    """(文件数, 逻辑总字节, 分配总字节, 最大 mtime_ns)。

    任一变化都算有进展。分配字节取 st_blocks*512：预分配文件
    （B站 DASH fallocate）逻辑大小一开始就是满的，用逻辑大小算
    速率会虚增、掩盖滴速；分配字节随真实写入增长。无 st_blocks
    的平台回退逻辑大小。
    """
    count = total = allocated = latest = 0
    try:
        paths = list(watch_dir.rglob("*"))
    except OSError:
        return 0, 0, 0, 0
    for path in paths:
        try:
            st = path.stat()
        except OSError:
            continue
        if stat.S_ISREG(st.st_mode):
            count += 1
            total += st.st_size
            blocks = getattr(st, "st_blocks", None)
            allocated += blocks * 512 if blocks is not None else st.st_size
            latest = max(latest, st.st_mtime_ns)
    return count, total, allocated, latest


async def run_with_stall_watchdog[T](
    action: Callable[[], Awaitable[T]],
    watch_dir: Path,
    progress_cb: "PipelineProgressCallback | None" = None,
    *,
    stall_timeout: float = DOWNLOAD_STALL_TIMEOUT,
    poll_interval: float = DOWNLOAD_STALL_POLL_INTERVAL,
    rate_window: float = DOWNLOAD_RATE_WINDOW,
    min_rate_bytes: float = DOWNLOAD_MIN_RATE_BYTES,
    max_total_bytes: int = MAX_DOWNLOAD_TOTAL_BYTES,
    near_complete_max_remaining: int = DOWNLOAD_RATE_NEAR_COMPLETE_MAX_REMAINING,
    near_complete_max_seconds: float = 0.0,  # 兼容旧参数，已不设豁免总时长（C6）
) -> T:
    """跑下载协程，stall_timeout 秒无进展则取消并抛 DownloadStallError。

    进展信号：progress_cb 真增长（同值心跳不算，见
    PipelineProgressCallback）、watch_dir 内文件数/大小/mtime 变化。
    吞吐判定：rate_window 秒窗口平均速率 <min_rate_bytes 判定滴速
    卡死同样取消；速率增量优先用回调累计字节（多文件单调化，
    预分配逻辑大小不虚增），无回调字节数据时才用落盘分配字节
    增量。已知总大小、已下载 ≥90% 且剩余 ≤10MB 时豁免，但豁免
    持续 >180s 仍滴速照掐；进度陈旧/换文件时豁免重置。
    staging 分配占用超 max_total_bytes 立即熔断取消并抛
    DownloadTooLargeError（确定性失败，标永久），不等下完再查。
    """
    if progress_cb is not None:
        progress_cb.reset_progress()
    # 初始快照在建任务前取：旧版建任务后 await 快照，取消落在这个
    # 窗口时任务没人管变孤儿（批次 D #3）。
    snapshot = await asyncio.to_thread(_dir_progress_snapshot, watch_dir)
    started_at = last_progress_at = time.monotonic()
    if progress_cb is not None:
        progress_cb.last_progress_at = started_at
    task = asyncio.ensure_future(action())
    # 吞吐采样：(时刻, 分配字节, 回调累计字节)
    samples: list[tuple[float, int, int]] = [(started_at, snapshot[2], 0)]
    last_cb_generation = progress_cb.progress_generation if progress_cb else 0
    last_cb_cumulative = 0
    last_cb_growth_at = started_at
    try:
        while True:
            done, _ = await asyncio.wait({task}, timeout=poll_interval)
            if task in done:
                return task.result()
            current = await asyncio.to_thread(_dir_progress_snapshot, watch_dir)
            # 快照期间任务可能已完成：判定前复查，不误杀已完成的下载
            if task.done():
                return task.result()
            now = time.monotonic()
            if current != snapshot:
                snapshot = current
                last_progress_at = now
            cb_current = progress_cb.last_current if progress_cb is not None else 0
            cb_total = progress_cb.last_total if progress_cb is not None else 0
            cb_cumulative = progress_cb.cumulative_bytes if progress_cb is not None else 0
            if progress_cb is not None:
                if progress_cb.last_progress_at > last_progress_at:
                    last_progress_at = progress_cb.last_progress_at
                if cb_cumulative > last_cb_cumulative:
                    last_cb_cumulative = cb_cumulative
                    last_cb_growth_at = now
                if progress_cb.progress_generation != last_cb_generation:
                    # 换文件/重试重置：旧文件的 near-complete 豁免不带过来
                    last_cb_generation = progress_cb.progress_generation
            # 总量熔断：max(逻辑, 分配) 与下载后校验同口径（C7），
            # 预分配稀疏文件逻辑大小即最终大小，不等下载完成
            if max(current[1], current[2]) > max_total_bytes:
                await _cancel_and_reap(task)
                from services.parser import mark_permanent_failure

                mark_permanent_failure()
                raise DownloadTooLargeError(
                    f"下载内容过大: staging 总量 {max(current[1], current[2]) / 1024**3:.1f}GB 超过上限"
                )
            if now - last_progress_at >= stall_timeout:
                await _cancel_and_reap(task)
                raise DownloadStallError(
                    f"下载 {stall_timeout:.0f}s 无进展，判定连接挂死并取消"
                )
            samples.append((now, current[2], cb_cumulative))
            while len(samples) > 2 and samples[1][0] <= now - rate_window:
                samples.pop(0)
            base_at, base_alloc, base_cb = samples[0]
            elapsed = now - base_at
            if elapsed >= rate_window:
                # 回调字节新鲜时优先回调累计；回调陈旧（换到不回调
                # 的文件）或无回调数据时用分配字节增量。
                cb_fresh = (
                    progress_cb is not None
                    and cb_cumulative > 0
                    and now - last_cb_growth_at <= stall_timeout
                )
                delta = (
                    cb_cumulative - base_cb if cb_fresh else current[2] - base_alloc
                )
                if delta / elapsed >= min_rate_bytes:
                    continue
                remaining = cb_total - cb_current if cb_total > 0 else None
                near_complete = (
                    cb_fresh
                    and remaining is not None
                    and cb_current >= cb_total * DOWNLOAD_RATE_NEAR_COMPLETE
                    and remaining <= near_complete_max_remaining
                )
                if near_complete:
                    # 近完成豁免不设总时长上限（审查复核 C6）：剩余
                    # ≤10MB 滴速尾段掐掉重试从头下永远下不完；只看
                    # 进展——真挂死由 60s 无进展看门狗兜底。
                    continue
                await _cancel_and_reap(task)
                raise DownloadStallError(
                    f"下载 {rate_window:.0f}s 平均速率 {delta / elapsed / 1024:.0f}KB/s"
                    f" 低于 {min_rate_bytes / 1024:.0f}KB/s，判定滴速卡死并取消"
                )
    except BaseException:
        if not task.done():
            await _cancel_and_reap(task)
        raise


@dataclass
class _InflightEntry:
    event: asyncio.Event = field(default_factory=asyncio.Event)
    # owner 结果：True=成功（等待者查缓存即可），False=失败
    # （只允许一个等待者接手重跑，其余继续等新 owner）。
    succeeded: bool = False


_inflight: dict[str, _InflightEntry] = {}


class StatusReporter(Protocol):
    """抽象状态通知，由调用方实现"""

    def set_status_suffix(self, suffix: str) -> None: ...

    async def report(self, text: str) -> None: ...

    async def report_error(self, stage: str, error: Exception) -> None: ...

    async def dismiss(self) -> None: ...


@dataclass
class PipelineResult:
    parse_result: AnyParseResult
    processed_list: list[ProcessedMedia] = field(default_factory=list)
    output_dir: Path | None = None
    # 转换前（如轮播改原图前）的解析结果；解析缓存存它，切换配置后重发
    # 才能按新配置重新转换，而不是拿到旧形态。
    source_parse_result: AnyParseResult | None = None
    # pipeline 期间与下载并行预下载好的封面（媒体下标 -> 本地路径）；
    # None 表示未预下载，发送层按旧路径现下。cover_dir 随 cleanup 清理。
    prepared_covers: dict[int, str] | None = None
    cover_dir: tempfile.TemporaryDirectory | None = None
    # 缺图发送（C2/C10）：原图集缺失下标与 processed 对应原下标
    missing_indices: list[int] = field(default_factory=list)
    media_indices: list[int] = field(default_factory=list)

    def cleanup(self) -> None:
        """同步清理（发送层同步调用，保持接口不变）。

        debug_skip_cleanup 先判：cover_dir 与 output_dir 都尊重，
        跳过时保留引用供排查。封面任务在转交到 result 前已收尾，
        这里删 cover_dir 无竞态（批次 D #18）。
        """
        if bs.debug_skip_cleanup:
            logger.debug("debug_skip_cleanup=True 跳过清理")
            return
        if self.cover_dir is not None:
            self.cover_dir.cleanup()
            self.cover_dir = None
        if self.output_dir:
            logger.debug("清理资源")
            shutil.rmtree(self.output_dir, ignore_errors=True)
            self.output_dir = None

    async def cleanup_async(self) -> None:
        """异步版：大目录删除放线程池，供流水线内部调用。"""
        if bs.debug_skip_cleanup:
            logger.debug("debug_skip_cleanup=True 跳过清理")
            return
        if self.cover_dir is not None:
            cover_dir, self.cover_dir = self.cover_dir, None
            await asyncio.to_thread(cover_dir.cleanup)
        if self.output_dir:
            output_dir, self.output_dir = self.output_dir, None
            logger.debug("清理资源")
            await _rmtree_async(output_dir)

class PipelineProgressCallback:
    """统一的下载进度回调，依赖 StatusReporter。

    看门狗语义（批次 D #3）：只有 current 真增长才记进展，同值
    心跳回调不续命（计数单位同理）；字节进度多文件单调化——
    换文件/重试 current 重置时把新文件已下载量累进
    cumulative_bytes，速率判定用累计值不倒退；last_current/
    last_total 始终是当前文件，供 near-complete 判定，换文件
    时 progress_generation 自增让看门狗重置豁免。
    """

    def __init__(self, reporter: StatusReporter, _t: PreLocaleSelector):
        self._reporter = reporter
        self._last_text: str | None = None
        self._t = _t
        self.reset_progress()

    def reset_progress(self) -> None:
        self.last_progress_at = time.monotonic()
        self.last_current = 0
        self.last_total = 0
        self.cumulative_bytes = 0
        self.last_count = 0
        self.progress_generation = 0
        self._prev_bytes_current = 0
        self._prev_count_current = 0

    async def __call__(self, current: int, total: int, unit: ProgressUnit, *args: Any, **kwargs: Any) -> None:
        grew = False
        if unit == "bytes":
            if current < self._prev_bytes_current:
                # 换文件/同文件重试：current 重置，新文件已下量
                # 整体算新增，累计单调不倒退
                delta = current
                self.progress_generation += 1
            else:
                delta = current - self._prev_bytes_current
                if total and self.last_total and total != self.last_total:
                    # 总量变化 = 换文件（或总量修正）：near-complete
                    # 豁免按新文件重新计时
                    self.progress_generation += 1
            self._prev_bytes_current = current
            self.last_current = current
            self.last_total = total
            if delta > 0:
                self.cumulative_bytes += delta
                grew = True
        else:
            if current < self._prev_count_current:
                delta = current
                self.progress_generation += 1
            else:
                delta = current - self._prev_count_current
            self._prev_count_current = current
            self.last_count = current
            if delta > 0:
                grew = True
        if grew:
            self.last_progress_at = time.monotonic()
        text = fmt_progress(current, total, unit, self._t)
        if not text or text == self._last_text:
            return
        self._last_text = text
        await self._reporter.report(text)

def _download_total_size(output_dir: Path) -> int:
    """output_dir 内全部文件逻辑大小总和（批次 D #5）。

    含 metadata、processed 残留、m4s 分片等不在 media 列表里的
    文件；stat 失败直接抛 OSError 由调用方判下载失败，不静默
    pass 让上限形同虚设。
    """
    if not output_dir.is_dir():
        raise FileNotFoundError(f"下载目录不存在: {output_dir}")
    total = 0
    for path in output_dir.rglob("*"):
        try:
            st = path.stat()
        except OSError as e:
            raise OSError(f"统计下载大小失败 {path}: {e}") from e
        if stat.S_ISREG(st.st_mode):
            total += st.st_size
    return total


def _validate_download_media(download_result: DownloadResult) -> str | None:
    """media 空/任一 path 缺失或 0 字节/实况 video_path 缺失或
    0 字节返回问题描述，正常返回 None（批次 D #5）。"""
    media_files = to_list(download_result.media)
    if not media_files:
        return "下载结果为空（无媒体文件）"
    for media_file in media_files:
        paths: list[tuple[str, Any]] = [("媒体文件", getattr(media_file, "path", None))]
        if isinstance(media_file, LivePhotoFile):
            paths.append(("实况视频段", media_file.video_path))
        elif getattr(media_file, "video_path", None):
            paths.append(("实况视频段", media_file.video_path))
        for label, path in paths:
            if not path:
                return f"{label}路径缺失"
            try:
                st = Path(path).stat()
            except OSError:
                return f"{label}缺失: {path}"
            if not stat.S_ISREG(st.st_mode) or st.st_size == 0:
                return f"{label}为空: {path}"
    return None


class ParsePipeline:
    """
    将 解析 → 下载 → 格式转换 封装为一条流水线。
    上传逻辑仍由调用方负责。

    内置 Singleflight 机制：对同一 URL 的并发调用只会执行一次流水线，
    其余调用等待 Event 完成后返回 None（调用方应重新检查缓存）。
    使用 with 创建实例，退出上下文时会自动 finish() 并清理流水线输出。
    """

    def __init__(
        self,
        url: str,
        raw_url: str,
        reporter: StatusReporter,
        parse_result: AnyParseResult | None = None,
        *,
        singleflight: bool = True,
        skip_media_processing: bool = False,
        skip_download_threshold: int = 0,
        gif_only_skip_download_count_threshold: int = 0,
        richtext_skip_download: bool = True,
        save_metadata: bool = False,
        slideshow_keep_music: bool = False,
        hdr_passthrough: bool = False,
        video_quality: str = "ultra",
        slideshow_to_images: bool = True,
        twitter_live_photo: bool = False,
        prefetch_covers_enabled: bool = False,
        allow_missing_media: bool = False,
        only_media_indices: list[int] | None = None,
        t: PreLocaleSelector,
    ):
        """
        :param url: 未清理的 URL
        :param raw_url: 原始 URL，当做 KEY
        """
        self._url = url
        self._raw_url = raw_url
        self._reporter = reporter
        self._parse_result = parse_result
        self._waited = False
        self._singleflight = singleflight
        self._skip_media_processing = skip_media_processing
        self._skip_download_threshold = skip_download_threshold
        self._gif_only_skip_download_count_threshold = gif_only_skip_download_count_threshold
        self._richtext_skip_download = richtext_skip_download
        self._save_metadata = save_metadata
        self._slideshow_keep_music = slideshow_keep_music
        self._hdr_passthrough = hdr_passthrough
        self._video_quality = video_quality
        self._slideshow_to_images = slideshow_to_images
        self._twitter_live_photo = twitter_live_photo
        self._prefetch_covers_enabled = prefetch_covers_enabled
        self._allow_missing_media = allow_missing_media
        self._only_media_indices = only_media_indices
        self._media_index_map: list[int] | None = None
        self._cover_task: asyncio.Task[dict[int, str]] | None = None
        self._cover_dir: tempfile.TemporaryDirectory | None = None
        self._t = t
        self._result: PipelineResult | None = None
        self._owns_inflight = False
        self._lane: Lane | None = None  # 已占用的处理道
        self._backlog_held = False  # 已占下载存量名额（进道后释放）
        self._staging_dirs: list[Path] = []  # 下载 staging 目录，cleanup 时清
        self._hdr_notice_shown = False

    def __enter__(self) -> "ParsePipeline":
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.finish()
        self.cleanup()

    @property
    def waited(self) -> bool:
        """是否因 singleflight 而等待了其他流水线"""
        return self._waited

    def finish(self, *, succeeded: bool | None = None) -> None:
        """释放等待同一 URL 的 singleflight 调用方，并告知 owner 成败。"""
        if not self._owns_inflight:
            return
        entry = _inflight.pop(self._raw_url, None)
        if entry is not None:
            if succeeded is not None:
                entry.succeeded = succeeded
            entry.event.set()
        self._owns_inflight = False

    def cleanup(self) -> None:
        """清理流水线输出资源（同步版，__exit__/发送层调用）。

        cover 任务未结束时只取消不删 cover_dir：删除转后台任务在
        任务收尾后做，避免与封面下载写目录竞态（批次 D #18）。
        debug_skip_cleanup 时 staging/cover/result 都保留。
        """
        self.release_lane()
        self._release_backlog()
        if self._cover_task is not None and not self._cover_task.done():
            task, cover_dir = self._cover_task, self._cover_dir
            self._cover_task = None
            self._cover_dir = None
            task.cancel()
            try:
                reap = asyncio.ensure_future(self._reap_cover(task, cover_dir))
            except RuntimeError:
                logger.warning("无运行中事件循环，封面目录留待进程清理")
            else:
                _keep_background(reap)
        else:
            self._cover_task = None
            if self._cover_dir is not None and not bs.debug_skip_cleanup:
                self._cover_dir.cleanup()
                self._cover_dir = None
        if self._result is not None:
            self._result.cleanup()
        if bs.debug_skip_cleanup:
            return
        for staging in self._staging_dirs:
            shutil.rmtree(staging, ignore_errors=True)
        self._staging_dirs.clear()

    async def cleanup_async(self) -> None:
        """异步版清理：cover 任务取消后 await 收尾再删目录，
        大目录删除放线程池。"""
        self.release_lane()
        self._release_backlog()
        await self._discard_cover()
        if self._result is not None:
            await self._result.cleanup_async()
        if bs.debug_skip_cleanup:
            return
        staging_dirs, self._staging_dirs = self._staging_dirs, []
        for staging in staging_dirs:
            await _rmtree_async(staging)

    @staticmethod
    async def _reap_cover(
        task: asyncio.Task[dict[int, str]] | None,
        cover_dir: tempfile.TemporaryDirectory | None,
    ) -> None:
        """等 cover 任务收尾后再删 cover_dir（尊重 debug_skip）。"""
        if task is not None:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if cover_dir is not None and not bs.debug_skip_cleanup:
            await asyncio.to_thread(cover_dir.cleanup)

    async def _discard_cover(self) -> None:
        """取消 cover 任务并 await 收尾再删 cover_dir；
        等待被取消时收尾转后台，取消照常上抛。"""
        task, cover_dir = self._cover_task, self._cover_dir
        self._cover_task = None
        self._cover_dir = None
        if task is None and cover_dir is None:
            return
        reap = asyncio.ensure_future(self._reap_cover(task, cover_dir))
        try:
            await asyncio.shield(reap)
        except asyncio.CancelledError:
            _keep_background(reap)
            raise

    def release_lane(self) -> None:
        """释放处理道名额（发送前调用，发送由发送锁串行，不占道）。"""
        if self._lane is not None:
            lanes.release(self._lane)
            self._lane = None

    def _release_backlog(self) -> None:
        if self._backlog_held:
            lanes.release_backlog()
            self._backlog_held = False

    def _set_hdr_notice(self, notice: str) -> None:
        """HDR 开关关时给状态消息挂固定提示后缀（只挂一次）。

        后缀跟随每条状态/进度编辑，下载进度刷新不会把它覆盖掉。
        """
        if self._hdr_passthrough or self._hdr_notice_shown:
            return
        self._hdr_notice_shown = True
        setter = getattr(self._reporter, "set_status_suffix", None)
        if callable(setter):
            setter(self._t(notice))
        logger.info("HDR 开关未开启，状态消息已添加 HDR 提示")

    async def _maybe_hdr_notice_after_download(self, download_result: DownloadResult) -> None:
        """单 URL 平台解析时不知道是不是 HDR：下载后探测兜底提示。

        raw/zip 不转码、超阈值跳过转码直发原文件时 HDR 还在，不提示。
        """
        if self._hdr_passthrough or self._hdr_notice_shown or self._skip_media_processing:
            return
        if not bs.autoplay_safe_transcode:
            return
        for media_file in to_list(download_result.media):
            paths = [getattr(media_file, "path", None)]
            if getattr(media_file, "video_path", None):
                paths.append(media_file.video_path)
            for raw_path in paths:
                if not raw_path:
                    continue
                path = Path(raw_path)
                try:
                    if path.stat().st_size > bs.autoplay_skip_transcode_max_size:
                        continue
                    probe = await probe_file(path)
                except Exception:
                    continue
                if not probe.has_video or not is_hdr_video(probe):
                    continue
                if (probe.duration or 0) > bs.autoplay_skip_transcode_max_duration:
                    continue
                self._set_hdr_notice(HDR_DETECTED_NOTICE)
                return

    async def run(self) -> PipelineResult | None:
        """执行流水线，返回 PipelineResult 或 None（失败时已通知）"""
        if self._singleflight:
            key = self._raw_url
            while True:
                existing = _inflight.get(key)
                if existing is None:
                    _inflight[key] = _InflightEntry()
                    self._owns_inflight = True
                    break
                # 等待者：等 owner 结束（有上限）；owner 成功则返回 None
                # 让调用方查缓存；owner 失败只允许一个等待者接手成为
                # 新 owner 重跑，其余继续等——不再 N 个等待者各全量重跑。
                self._waited = True
                logger.debug(f"Singleflight 命中, 等待已有流水线: url={key}")
                await self._reporter.report(self._t("已有相同任务正在解析, 等待解析完成..."))
                try:
                    await asyncio.wait_for(existing.event.wait(), timeout=SINGLEFLIGHT_WAIT_TIMEOUT)
                except TimeoutError:
                    logger.warning(f"Singleflight 等待超时, 放弃等待: url={key}")
                    await self._reporter.dismiss()
                    return None
                if existing.succeeded:
                    await self._reporter.dismiss()
                    return None
                # owner 失败：尝试接手（无 await 的检查+占位是原子的）
                if key not in _inflight:
                    _inflight[key] = _InflightEntry()
                    self._owns_inflight = True
                    logger.debug(f"Singleflight owner 失败, 接手重跑: url={key}")
                    break
                # 已有其他等待者接手，继续等新 owner

        try:
            result = await self._execute()
            self._result = result
            if result is None:
                logger.debug("流水线失败, 立即释放等待者")
                self.finish(succeeded=False)
            else:
                # 成功结果先不释放：等 dispatch 写完缓存再 finish，
                # 等待者醒来查缓存才查得到（调用方 with 退出时 finish）。
                entry = _inflight.get(self._raw_url)
                if entry is not None:
                    entry.succeeded = True
            return result
        except BaseException:
            logger.debug("流水线异常, 立即释放等待者")
            self.finish(succeeded=False)
            raise

    async def _execute(self) -> PipelineResult | None:
        """实际执行流水线：解析 → 轮播转换 → 跳过判定 → 下载 → 占道 → 处理。

        封面预下载在解析出结果后立即启动，与下载/处理并行（第六批）；
        各段耗时 info 日志，便于看瓶颈在哪一段。
        """
        logger.debug(f"流水线启动: url={self._url}, has_cached_result={self._parse_result is not None}")
        ps = ParseService()
        t0 = time.monotonic()
        parse_result = await self._parse_step(ps)
        t_parse = time.monotonic() - t0
        if parse_result is None:
            logger.info(f"分段耗时: 解析={t_parse:.2f}s (失败)")
            return None
        source_parse_result = parse_result
        parse_result = self._maybe_convert_slideshow(parse_result)
        parse_result = self._maybe_convert_twitter_live_photos(parse_result)
        # 解析器已知源视频只有 HDR（如 YouTube 格式全是 HDR 档）：
        # 下载开始前就把提示挂上，「下载中」消息里能看到。
        if self._only_media_indices is not None:
            # 补图重试：只下载缺失下标（重新解析拿新签名）
            refs = to_list(parse_result.media)
            self._media_index_map = [i for i in self._only_media_indices if 0 <= i < len(refs)]
            parse_result = copy.copy(parse_result)
            parse_result.media = [refs[i] for i in self._media_index_map]
        if getattr(parse_result, "hdr_only", False):
            self._set_hdr_notice(HDR_ONLY_NOTICE)

        if self._should_skip_download(parse_result):
            logger.info(f"分段耗时: 解析={t_parse:.2f}s (跳过下载)")
            return PipelineResult(parse_result=parse_result, source_parse_result=source_parse_result)

        self._start_cover_prefetch(parse_result)
        try:
            t1 = time.monotonic()
            download_result = await self._download_step(ps, parse_result)
            t_download = time.monotonic() - t1
            if download_result is None:
                logger.info(f"分段耗时: 解析={t_parse:.2f}s 下载={t_download:.2f}s (失败)")
                return None
            t2 = time.monotonic()
            result = await self._process_step(parse_result, source_parse_result, download_result)
            t_process = time.monotonic() - t2
            logger.info(
                f"分段耗时: 解析={t_parse:.2f}s 下载={t_download:.2f}s 处理={t_process:.2f}s"
                + ("" if result is not None else " (处理失败)")
            )
            return result
        finally:
            # 成功时封面已在 _process_step 收进 result（_cover_task
            # 已清）；失败/取消时取消并 await 收尾再删 cover_dir，
            # 不与封面下载写目录竞态（批次 D #18）。
            if self._cover_task is not None:
                await self._discard_cover()

    def _start_cover_prefetch(self, parse_result: AnyParseResult) -> None:
        """有带封面的视频时启动封面预下载任务，与下载/处理重叠。"""
        if not self._prefetch_covers_enabled:
            return
        refs = to_list(parse_result.media)
        if not any(isinstance(r, VideoRef) and getattr(r, "thumb_url", None) for r in refs):
            return
        self._cover_dir = tempfile.TemporaryDirectory(prefix="tgcover_")
        self._cover_task = asyncio.create_task(
            prefetch_covers(refs, [], Path(self._cover_dir.name))
        )

    async def _await_covers(self) -> dict[int, str] | None:
        """收封面预下载结果；未启动返回 None（发送层走旧路径）。"""
        if self._cover_task is None:
            return None
        task = self._cover_task
        try:
            return await task
        except asyncio.CancelledError:
            # 外层取消：cover 任务收尾+删目录转后台，不留孤儿/竞态
            cover_dir = self._cover_dir
            self._cover_dir = None
            reap = asyncio.ensure_future(self._reap_cover(task, cover_dir))
            _keep_background(reap)
            raise
        except Exception as e:
            logger.warning(f"封面预下载失败, 发送时改用 TG 抽首帧: {e}")
            return {}
        finally:
            if self._cover_task is task:
                self._cover_task = None

    async def _parse_step(self, ps: ParseService) -> AnyParseResult | None:
        if self._parse_result:
            logger.debug("使用缓存的解析结果")
            return self._parse_result
        await self._reporter.report(self._t("解 析 中..."))

        # 先占解析名额再进带超时的步骤：排队等名额不计入超时，
        # 批量链接后面的任务不会还没开始干活就超时（审计第五批 #2）。
        await lanes.acquire_parse(priority=url_parse_priority(self._url))
        try:
            return await self._step(
                "解析",
                lambda: ps.parse(self._url, hdr_passthrough=self._hdr_passthrough, video_quality=self._video_quality),
                timeout=PARSE_STEP_TIMEOUT,
            )
        finally:
            lanes.release_parse()

    def _maybe_convert_slideshow(self, parse_result: AnyParseResult) -> AnyParseResult:
        """小红书轮播视频笔记：不保留音乐时改走 imageList 原图，不拆帧。"""
        if not isinstance(parse_result, ForkXhsVideoParseResult):
            return parse_result
        if self._slideshow_keep_music or not self._slideshow_to_images:
            return parse_result
        from parsehub.types import ImageParseResult

        urls = parse_result.slideshow_image_urls
        logger.debug(f"轮播视频改走原图: {len(urls)} 张")
        converted = ImageParseResult(
            photo=[ImageRef(url=u, ext="jpg") for u in urls],
            title=parse_result.title,
            content=parse_result.content,
        )
        converted.raw_url = parse_result.raw_url
        converted.platform = parse_result.platform
        return converted

    def _maybe_convert_twitter_live_photos(self, parse_result: AnyParseResult) -> AnyParseResult:
        """推特短视频启发式转实况（/cfg「推特短视频转实况」，默认开）。

        X 没有原生动态照片类型，作者只能把实况当短视频发。判定从严，
        只认特征齐全的一类：推特普通帖子、图片与视频混排、帖内每个
        视频都 ≤3 秒且带全尺寸封面。单条短视频、>3 秒、混有 GIF/音乐
        或任一视频缺封面时整帖不转，避免把正常短视频误判成实况；
        raw/zip（skip_media_processing）不转，保留原始视频文件。
        静态图用视频封面（实测为视频完整尺寸），视频段用原 mp4，
        下游走既有实况下载/发送通道。

        这是 X 不支持实况期间的过渡层：将来 X 官方支持动态照片后，
        删掉本转换，改在 fork 推特解析器里把官方类型映射为
        LivePhotoRef，不要指望上游先做。
        """
        if not self._twitter_live_photo or self._skip_media_processing:
            return parse_result
        if getattr(parse_result.platform, "id", None) != "twitter":
            return parse_result
        if not isinstance(parse_result, MultimediaParseResult):
            return parse_result
        media = to_list(parse_result.media)
        if not any(isinstance(m, ImageRef) for m in media):
            return parse_result
        if not any(isinstance(m, VideoRef) for m in media):
            return parse_result
        if not all(isinstance(m, ImageRef | VideoRef) for m in media):
            return parse_result
        videos = [m for m in media if isinstance(m, VideoRef)]
        if any(
            not (1 <= (m.duration or 0) <= 3) or not m.thumb_url or not m.width or not m.height
            for m in videos
        ):
            return parse_result

        converted_media = [
            LivePhotoRef(
                url=str(m.thumb_url),
                ext="jpg",
                thumb_url=m.thumb_url,
                width=m.width,
                height=m.height,
                video_url=m.url,
                video_ext=m.ext or "mp4",
                duration=m.duration,
            )
            if isinstance(m, VideoRef)
            else m
            for m in media
        ]
        logger.info(f"推特短视频转实况: {len(videos)} 条视频 -> 实况照片")
        converted = MultimediaParseResult(
            title=parse_result.title,
            media=converted_media,
            content=parse_result.content,
        )
        converted.raw_url = parse_result.raw_url
        converted.platform = parse_result.platform
        converted.fallback_errors = list(parse_result.fallback_errors)
        return converted

    def _should_skip_download(self, parse_result: AnyParseResult) -> bool:
        if self._richtext_skip_download and parse_result.type == PostType.RICHTEXT:
            logger.debug("富文本跳过下载")
            return True
        media_count = len(to_list(parse_result.media))
        if media_count == 0 and self._only_media_indices is None:
            # 解析结果本身无媒体（纯文本帖、文章无配图、平台只给
            # 卡片链接等）：只发文本，不进下载。否则下载层返回空
            # media 被校验判失败，队列按瞬时错误 1/5/15min 重试，
            # 每轮结果都一样（2026-12-26 推特直播回放卡片实测）。
            # 补图重试（only_media_indices）除外：那是已有图集缺
            # 图待补，重新解析无媒体不能假装补齐发文本结算。
            logger.debug("解析结果无媒体, 跳过下载只发文本")
            return True
        if self._skip_download_threshold and media_count > self._skip_download_threshold:
            logger.debug(f"媒体数量({media_count})大于设定值({self._skip_download_threshold}), 跳过下载")
            return True
        gif_count = len([i for i in to_list(parse_result.media) if isinstance(i, AniRef)])
        if (
            self._gif_only_skip_download_count_threshold
            and gif_count > self._gif_only_skip_download_count_threshold
            and gif_count == media_count
        ):
            logger.debug(f"GIF ({gif_count})大于设定值({self._gif_only_skip_download_count_threshold}), 跳过下载")
            return True
        return False

    async def _download_step(
        self, ps: ParseService, parse_result: AnyParseResult
    ) -> DownloadResult | None:
        """下载（占道之前，单独限并发）：下载与转码流水线化，
        一个转码一个等槽时第三个视频也能先下载，网络不闲置。"""
        await self._reporter.report(self._t("下 载 中..."))
        platform = ps.get_platform_or_none(self._url)
        progress_cb = PipelineProgressCallback(self._reporter, _t=self._t)

        async def download_once() -> DownloadResult:
            # SSRF 入口校验：媒体 URL 来自平台响应/文章 markdown。
            # 过滤式拦截（审查复核 E1）：备用/封面不合规只过滤/丢弃，
            # 主 URL 不合规且无合规备用可提升才整任务永久失败。
            for ref in to_list(parse_result.media):
                if not sanitize_ref_urls(ref):
                    from parsehub.types import ContentUnavailableError

                    raise ContentUnavailableError("媒体下载地址不安全")
            proxy = pl_cfg.roll_downloader_proxy(platform.id)
            logger.debug(f"使用配置: proxy={proxy}")
            # 每尝试一个独立 staging 目录：看门狗只盯本任务落盘变化，
            # 不被其他并发下载的进展误导；失败即删，成功 cleanup 时清。
            staging = bs.download_dir / f".dl-{uuid.uuid4().hex[:12]}"
            staging.mkdir(parents=True, exist_ok=True)

            async def _download() -> DownloadResult:
                # 小红书纯图片：并行 + 单图重试（CDN 并行会连接重置，上游全有全无）
                from parsehub.types import ImageParseResult

                media_refs = to_list(parse_result.media)
                if (
                    platform.id == "xhs"
                    and isinstance(parse_result, ImageParseResult)
                    and media_refs
                    and all(isinstance(m, ImageRef) for m in media_refs)
                ):
                    from services.image_download import download_images_parallel

                    return await download_images_parallel(
                        media_refs,
                        staging,
                        parse_result.name,
                        proxy=proxy,
                        progress_cb=progress_cb,
                        allow_missing=self._allow_missing_media,
                    )
                # YouTube 的 yt-dlp 选流参数在下载段才求值，HDR 开关
                # 必须在这里再注入一次；只注入解析段会在下载时读到
                # 默认 False，退回 H.264 SDR（2026-12-23 实测）。
                with hdr_passthrough_context(self._hdr_passthrough):
                    return await parse_result.download(
                        staging,
                        callback=progress_cb,
                        callback_args=(),
                        proxy=proxy,
                        save_metadata=self._save_metadata,
                    )

            try:
                result = await run_with_stall_watchdog(_download, staging, progress_cb)
            except BaseException:
                # staging 清理放线程池并尊重 debug_skip_cleanup
                await _rmtree_async(staging)
                raise
            self._staging_dirs.append(staging)
            return result

        # 存量名额先占：已下载等进道的总量封顶，防批量大视频填磁盘；
        # 进处理道后在 _process_step 释放，失败路径这里释放。
        # 非视频内容下载插队：文章配图/相册/笔记不等视频下载名额
        priority = classify_lane(parse_result) is Lane.IMAGE
        await lanes.acquire_backlog(priority=priority)
        self._backlog_held = True
        try:
            # 下载名额同样在超时外等（同解析步）。
            await lanes.acquire_download(priority=priority)
            try:
                download_result = await self._step(
                    "下载", download_once, timeout=60 * 30, retries=2
                )
            finally:
                lanes.release_download()
        except BaseException:
            self._release_backlog()
            raise
        if download_result is None:
            self._release_backlog()
            # 下载失败常见原因是媒体签名 URL 过期：失效解析缓存，
            # 否则队列退避重试仍命中 5 分钟 parse_cache 里的死 URL，
            # 三次重试全烧在同一条死链上（批次 B #12）。
            await parse_cache.pop(self._raw_url)
            return None
        logger.debug(f"下载完成: output_dir={download_result.output_dir}")
        # 下载后校验（批次 D #5）：总量按 output_dir 实际 rglob
        # 统计（含 metadata/processed 残留/m4s 分片，旧版只算
        # media.path+video_path 会漏）；stat 失败不静默 pass，
        # 按下载失败处理。media 空/文件缺失/0 字节/实况视频段
        # 缺失都判下载失败，不假成功进处理/发送。富文本跳过下载
        # 路径不进这里，不会误杀。
        try:
            total_size = await asyncio.to_thread(
                _download_total_size, Path(download_result.output_dir)
            )
        except OSError as e:
            return await self._fail_download(
                download_result, ValueError(f"下载校验失败: {e}")
            )
        if total_size > MAX_DOWNLOAD_TOTAL_BYTES:
            # 同链接重下必然还是超限：确定性失败，队列不要自动重试
            # 白烧带宽/磁盘（批次 B #1 附带）。
            return await self._fail_download(
                download_result,
                DownloadTooLargeError(f"下载内容过大: {total_size / 1024**3:.1f}GB"),
                permanent=True,
            )
        problem = _validate_download_media(download_result)
        if problem is not None:
            return await self._fail_download(download_result, ValueError(problem))
        return download_result

    async def _report_error_safe(self, stage: str, error: Exception) -> None:
        """report_error 抛错不掩盖原错、不跳过后续 cleanup。"""
        try:
            await self._reporter.report_error(stage, error)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning(f"report_error 失败（忽略，原错误已记录）: {e}")

    async def _fail_download(
        self,
        download_result: DownloadResult,
        error: Exception,
        *,
        permanent: bool = False,
    ) -> None:
        """下载校验失败收尾：释放存量、失效解析缓存、清目录、上报。"""
        self._release_backlog()
        if permanent:
            from services.parser import mark_permanent_failure

            mark_permanent_failure()
        try:
            await parse_cache.pop(self._raw_url)
        except Exception as e:
            logger.warning(f"失效解析缓存失败（忽略）: {e}")
        await _rmtree_async(Path(download_result.output_dir))
        await self._report_error_safe(self._t("下载"), error)
        return None

    async def _process_step(
        self,
        parse_result: AnyParseResult,
        source_parse_result: AnyParseResult,
        download_result: DownloadResult,
    ) -> PipelineResult | None:
        # 分道：下载完才占道，占道只管处理段
        lane = classify_lane(parse_result)
        try:
            await lanes.acquire(lane)
        except BaseException:
            self._release_backlog()
            await _rmtree_async(Path(download_result.output_dir))
            raise
        self._lane = lane
        self._release_backlog()  # 已进道，存量名额让给下一个下载
        logger.debug(f"进入{lane.value}道: url={self._url}")

        await self._maybe_hdr_notice_after_download(download_result)
        await self._reporter.report(self._t("处 理 中..."))
        if self._skip_media_processing:
            # raw/zip 不走媒体处理，≤1KB 非媒体（死链错误响应）
            # 没人拦会直接发送：下载后按内容校验，标永久不发送
            # （批次 D #14，与 process_media_files 同一判定）。
            tiny_path = await self._find_tiny_non_media(download_result)
            if tiny_path is not None:
                from services.parser import mark_permanent_failure

                mark_permanent_failure()
                logger.warning(f"raw/zip 下载到非媒体小文件, 判定永久失败: {tiny_path}")
                await _rmtree_async(Path(download_result.output_dir))
                await self._report_error_safe(
                    self._t("下载"),
                    ValueError(f"Unsupported media type: {tiny_path}"),
                )
                return None
            logger.debug(f"流水线完成: download_result={download_result}")
            # raw 不转码，但轮播视频仍转图片（keep_music 时保留原视频）；
            # zip slideshow_to_images=False，整包保留原文件。
            if self._slideshow_to_images and not self._slideshow_keep_music:
                processed_list = await self._step(
                    "轮播拆图",
                    lambda: process_slideshow_only(download_result),
                    cleanup=lambda: _rmtree_async(Path(download_result.output_dir)),
                    timeout=MEDIA_STEP_TIMEOUT,
                )
                if processed_list is None:
                    return None
            else:
                processed_list = [ProcessedMedia(i, [Path(i.path)]) for i in to_list(download_result.media)]
            return await self._result_with_covers(
                parse_result, source_parse_result, download_result, processed_list
            )
        processed_list = await self._step(
            "媒体处理",
            lambda: process_media_files(
                download_result,
                slideshow_keep_music=self._slideshow_keep_music,
                hdr_passthrough=self._hdr_passthrough,
            ),
            cleanup=lambda: _rmtree_async(Path(download_result.output_dir)),
            timeout=MEDIA_STEP_TIMEOUT,
        )
        if processed_list is None:
            return None
        logger.debug(f"流水线完成: processed_count={len(processed_list)}")
        return await self._result_with_covers(
            parse_result, source_parse_result, download_result, processed_list
        )

    @staticmethod
    async def _find_tiny_non_media(download_result: DownloadResult) -> Path | None:
        for media_file in to_list(download_result.media):
            paths = [getattr(media_file, "path", None)]
            if getattr(media_file, "video_path", None):
                paths.append(media_file.video_path)
            for path in paths:
                if path and await is_tiny_non_media(Path(path)):
                    return Path(path)
        return None

    async def _result_with_covers(
        self,
        parse_result: AnyParseResult,
        source_parse_result: AnyParseResult,
        download_result: DownloadResult,
        processed_list: list[ProcessedMedia],
    ) -> PipelineResult:
        covers = await self._await_covers()
        cover_dir, self._cover_dir = self._cover_dir, None
        if covers is None and cover_dir is not None and not bs.debug_skip_cleanup:
            # 未预下载却留了 cover_dir：直接清掉不泄漏临时目录
            await asyncio.to_thread(cover_dir.cleanup)
            cover_dir = None
        raw_missing = list(getattr(download_result, "missing_indices", []) or [])
        if self._media_index_map is not None:
            missing = [self._media_index_map[i] for i in raw_missing if i < len(self._media_index_map)]
            media_indices = [
                idx for pos, idx in enumerate(self._media_index_map) if pos not in set(raw_missing)
            ]
        else:
            missing = raw_missing
            total_refs = len(to_list(parse_result.media))
            media_indices = [i for i in range(total_refs) if i not in set(missing)]
        return PipelineResult(
            parse_result=parse_result,
            processed_list=processed_list,
            output_dir=download_result.output_dir,
            source_parse_result=source_parse_result,
            prepared_covers=covers,
            cover_dir=cover_dir if covers is not None else None,
            missing_indices=missing,
            media_indices=media_indices,
        )

    async def _step[T](
        self,
        stage: str,
        action: Callable[[], Awaitable[T]],
        cleanup: Callable[[], Any] | None = None,
        timeout: float | None = None,
        retries: int = 0,
        retry_delay: float = 1,
    ) -> T | None:
        """执行单个步骤，失败时统一处理（重试走 utils.retry.retry_async）。

        重试分类（批次 D #4）：HTTP 403/404/410 等 4xx、图片超限、
        非媒体内容、步骤总超时 TimeoutError 不步内重试（队列层
        1/5/15min 重解析再来）；429/5xx/网络/下载 stall 重试。
        固定退避加 jitter，Retry-After 由 retry_async 尊重。
        cleanup 支持 async callable，取消/异常时 finally 都跑；
        report_error 抛错不掩盖原错、不跳 cleanup（批次 D #18）。
        """

        async def attempt() -> T:
            if timeout is None:
                return await action()
            started = time.monotonic()
            try:
                return await asyncio.wait_for(action(), timeout=timeout)
            except TimeoutError:
                if time.monotonic() - started >= timeout * 0.9:
                    # 本步总超时：再跑一遍大概率同样超时且白占名额。
                    # 标记区分内层连接超时（可步内重试，C9）。
                    err = TimeoutError(f"[{stage}] 超时 (>{timeout}s)")
                    err.step_timeout = True  # type: ignore[attr-defined]
                    raise err from None
                raise

        def retryable(error: Exception) -> bool:
            if isinstance(error, DownloadStallError):
                return True
            if getattr(error, "step_timeout", False):
                return False
            return is_retryable_error(error)

        def on_retry(attempt_no: int, error: Exception) -> None:
            logger.exception(error)
            logger.error(f"[{stage}] 失败, 以上为错误信息")
            wait = extract_retry_after(error)
            wait_text = f"{wait:.0f}s (Retry-After)" if wait is not None else f"约 {retry_delay}s"
            logger.warning(f"[{stage}] 将在 {wait_text} 后重试 ({attempt_no}/{retries})")

        succeeded = False
        try:
            result = await retry_async(
                attempt,
                attempts=retries + 1,
                delay=retry_delay,
                jitter=0.5,
                retryable=retryable,
                on_retry=on_retry,
                # Retry-After 退避期间占着解析/下载名额：步内最多等
                # 30s，更长的交给队列层退避（C9）。
                max_retry_after=30.0,
            )
            succeeded = True
            return result
        except TimeoutError as e:
            error = TimeoutError(f"[{stage}] 超时 (>{timeout}s)") if timeout is not None else e
            logger.error(str(error))
            await self._report_error_safe(stage, error)
        except Exception as e:
            logger.exception(e)
            logger.error(f"[{stage}] 失败, 以上为错误信息")
            # 下载段永久失败（全 404 的 DownloadFallback、SSRF 拦截等）
            # 标记给队列层，免 1/5/15min 整任务重试（批次 F）
            from services.parser import is_permanent_failure, mark_permanent_failure

            if is_permanent_failure(e):
                mark_permanent_failure()
            await self._report_error_safe(stage, e)
        finally:
            if not succeeded and cleanup is not None:
                await self._run_step_cleanup(cleanup)
        return None

    @staticmethod
    async def _run_step_cleanup(cleanup: Callable[[], Any]) -> None:
        """跑 _step cleanup（同步/async 都认）；cleanup 自身抛错
        只记日志不掩盖原错，被取消时转后台继续。"""
        try:
            result = cleanup()
        except Exception as e:
            logger.warning(f"步骤 cleanup 失败（忽略）: {e}")
            return
        if not inspect.isawaitable(result):
            return
        task = asyncio.ensure_future(result)
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            _keep_background(task)
            raise
        except Exception as e:
            logger.warning(f"步骤 cleanup 失败（忽略）: {e}")
