import asyncio
import shutil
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
    LivePhotoRef,
    MultimediaParseResult,
    PostType,
    ProgressUnit,
    VideoRef,
)

from core import bs, pl_cfg
from log import logger
from parsers.fork_xhs import ForkXhsVideoParseResult
from services import ParseService
from services.cache import parse_cache
from services.covers import prefetch_covers
from services.lanes import Lane, classify_lane, lanes, url_parse_priority
from services.media import ProcessedMedia, process_media_files, process_slideshow_only
from services.media import progress as fmt_progress
from utils.helpers import to_list
from utils.retry import retry_async

logger = logger.bind(name="Pipeline")

# 各步总超时（审计第三批 #20）：解析/媒体处理此前无超时，平台挂死
# 或 ffmpeg 挂住能把请求无限期吊住。媒体处理含转码（上限 3h），
# 给 4h；解析给 5 分钟（内部已有重试+退避）。
PARSE_STEP_TIMEOUT = 300.0
MEDIA_STEP_TIMEOUT = 4 * 3600.0
# singleflight 等待上限：owner 异常挂死时等待者不无限等。
SINGLEFLIGHT_WAIT_TIMEOUT = 1800.0
# 主下载总量上限：上游下载器无大小限制，异常作品能把磁盘填满
# 连环失败（审计第三批 #21）。单文件 TG 上限 2GB、视频可分割，
# 总量给 8GB 余量。
MAX_DOWNLOAD_TOTAL_BYTES = 8 * 1024**3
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


class DownloadStallError(Exception):
    """下载长时间无进展（连接挂死），可重试。"""


def _dir_progress_snapshot(watch_dir: Path) -> tuple[int, int, int]:
    """(文件数, 总字节, 最大 mtime_ns)：任一变化都算有进展。
    B站 DASH 预分配文件大小不变，靠 pwrite 更新的 mtime 判定。"""
    count = total = latest = 0
    for path in watch_dir.rglob("*"):
        try:
            st = path.stat()
        except OSError:
            continue
        if path.is_file():
            count += 1
            total += st.st_size
            latest = max(latest, st.st_mtime_ns)
    return count, total, latest


async def run_with_stall_watchdog[T](
    action: Callable[[], Awaitable[T]],
    watch_dir: Path,
    progress_cb: "PipelineProgressCallback | None" = None,
    *,
    stall_timeout: float = DOWNLOAD_STALL_TIMEOUT,
    poll_interval: float = DOWNLOAD_STALL_POLL_INTERVAL,
    rate_window: float = DOWNLOAD_RATE_WINDOW,
    min_rate_bytes: float = DOWNLOAD_MIN_RATE_BYTES,
) -> T:
    """跑下载协程，stall_timeout 秒无进展则取消并抛 DownloadStallError。

    进展信号三路任一：progress_cb 被调用、watch_dir 内文件数/总大小/
    mtime 变化。progress_cb 多文件时只有计数回调、部分 fork 下载器
    不回调，单靠它会误杀，故以落盘变化为主、回调为辅。

    另有吞吐判定：rate_window 秒窗口平均速率 <min_rate_bytes 判定
    滴速卡死同样取消。字节数取落盘总大小增长与 progress_cb 字节
    进度增长的较大者（B站预分配文件大小不变，靠回调；不回调的
    下载器靠落盘）。已知总大小且已下载 ≥90% 时不判。
    """
    task = asyncio.ensure_future(action())
    started_at = last_progress_at = time.monotonic()
    if progress_cb is not None:
        progress_cb.last_progress_at = last_progress_at
        progress_cb.last_current = 0
        progress_cb.last_total = 0
    snapshot = await asyncio.to_thread(_dir_progress_snapshot, watch_dir)
    # 吞吐采样：(时刻, 落盘总字节, 回调已下载字节)
    samples: list[tuple[float, int, int]] = [(started_at, snapshot[1], 0)]
    try:
        while True:
            done, _ = await asyncio.wait({task}, timeout=poll_interval)
            if task in done:
                return task.result()
            now = time.monotonic()
            current = await asyncio.to_thread(_dir_progress_snapshot, watch_dir)
            if current != snapshot:
                snapshot = current
                last_progress_at = now
            cb_current = progress_cb.last_current if progress_cb is not None else 0
            cb_total = progress_cb.last_total if progress_cb is not None else 0
            if progress_cb is not None and progress_cb.last_progress_at > last_progress_at:
                last_progress_at = progress_cb.last_progress_at
            if now - last_progress_at >= stall_timeout:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                raise DownloadStallError(
                    f"下载 {stall_timeout:.0f}s 无进展，判定连接挂死并取消"
                )
            samples.append((now, current[1], cb_current))
            # 只留窗口起点前最后一个采样 + 窗口内采样
            while len(samples) > 2 and samples[1][0] <= now - rate_window:
                samples.pop(0)
            base_at, base_dir, base_cb = samples[0]
            elapsed = now - base_at
            if elapsed >= rate_window:
                near_complete = (
                    cb_total > 0 and cb_current >= cb_total * DOWNLOAD_RATE_NEAR_COMPLETE
                )
                delta = max(current[1] - base_dir, cb_current - base_cb)
                if not near_complete and delta / elapsed < min_rate_bytes:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                    raise DownloadStallError(
                        f"下载 {rate_window:.0f}s 平均速率 {delta / elapsed / 1024:.0f}KB/s"
                        f" 低于 {min_rate_bytes / 1024:.0f}KB/s，判定滴速卡死并取消"
                    )
    except BaseException:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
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

    def cleanup(self) -> None:
        if self.cover_dir is not None:
            self.cover_dir.cleanup()
            self.cover_dir = None
        if bs.debug_skip_cleanup:
            logger.debug("debug_skip_cleanup=True 跳过清理")
            return
        if self.output_dir:
            logger.debug("清理资源")
            shutil.rmtree(self.output_dir, ignore_errors=True)
            self.output_dir = None


class PipelineProgressCallback:
    """统一的下载进度回调，依赖 StatusReporter"""

    def __init__(self, reporter: StatusReporter, _t: PreLocaleSelector):
        self._reporter = reporter
        self._last_text: str | None = None
        self._t = _t
        # 最近一次被调用的时刻，供下载无进展看门狗判定（文本去重前先记）
        self.last_progress_at = time.monotonic()
        # 最近一次字节进度，供吞吐看门狗算速率/完成比例（计数单位不记）
        self.last_current = 0
        self.last_total = 0

    async def __call__(self, current: int, total: int, unit: ProgressUnit, *args: Any, **kwargs: Any) -> None:
        self.last_progress_at = time.monotonic()
        if unit == "bytes":
            self.last_current = current
            self.last_total = total
        text = fmt_progress(current, total, unit, self._t)
        if not text or text == self._last_text:
            return
        self._last_text = text
        await self._reporter.report(text)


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
        slideshow_to_images: bool = True,
        twitter_live_photo: bool = False,
        prefetch_covers_enabled: bool = False,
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
        self._slideshow_to_images = slideshow_to_images
        self._twitter_live_photo = twitter_live_photo
        self._prefetch_covers_enabled = prefetch_covers_enabled
        self._cover_task: asyncio.Task[dict[int, str]] | None = None
        self._cover_dir: tempfile.TemporaryDirectory | None = None
        self._t = t
        self._result: PipelineResult | None = None
        self._owns_inflight = False
        self._lane: Lane | None = None  # 已占用的处理道
        self._backlog_held = False  # 已占下载存量名额（进道后释放）
        self._staging_dirs: list[Path] = []  # 下载 staging 目录，cleanup 时清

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
        """清理流水线输出资源"""
        self.release_lane()
        self._release_backlog()
        if self._cover_task is not None and not self._cover_task.done():
            self._cover_task.cancel()
        self._cover_task = None
        if self._cover_dir is not None:
            self._cover_dir.cleanup()
            self._cover_dir = None
        if self._result is not None:
            self._result.cleanup()
        for staging in self._staging_dirs:
            shutil.rmtree(staging, ignore_errors=True)
        self._staging_dirs.clear()

    def release_lane(self) -> None:
        """释放处理道名额（发送前调用，发送由发送锁串行，不占道）。"""
        if self._lane is not None:
            lanes.release(self._lane)
            self._lane = None

    def _release_backlog(self) -> None:
        if self._backlog_held:
            lanes.release_backlog()
            self._backlog_held = False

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
            # 成功时封面已在 _process_step 收进 result；失败/取消时取消任务防泄漏
            if self._cover_task is not None and not self._cover_task.done():
                self._cover_task.cancel()
            self._cover_task = None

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
        try:
            return await self._cover_task
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning(f"封面预下载失败, 发送时改用 TG 抽首帧: {e}")
            return {}
        finally:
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
            return await self._step("解析", lambda: ps.parse(self._url), timeout=PARSE_STEP_TIMEOUT)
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
        if parse_result.type == PostType.RICHTEXT and media_count == 0:
            # 文章非富文本模式但无配图：只发文本，不下载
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
                        media_refs, staging, parse_result.name, proxy=proxy
                    )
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
                shutil.rmtree(staging, ignore_errors=True)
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
        total_size = 0
        for media_file in to_list(download_result.media):
            # 实况照片的视频段不在 media.path 里，漏算会让上限形同虚设
            paths = [media_file.path]
            if video_path := getattr(media_file, "video_path", None):
                paths.append(video_path)
            for path in paths:
                try:
                    total_size += Path(path).stat().st_size
                except OSError:
                    pass
        if total_size > MAX_DOWNLOAD_TOTAL_BYTES:
            self._release_backlog()
            # 同链接重下必然还是超限：确定性失败，队列不要自动重试
            # 白烧带宽/磁盘（批次 B #1 附带）。
            from services.parser import mark_permanent_failure

            mark_permanent_failure()
            await parse_cache.pop(self._raw_url)
            shutil.rmtree(download_result.output_dir, ignore_errors=True)
            await self._reporter.report_error(
                self._t("下载"), ValueError(f"下载内容过大: {total_size / 1024**3:.1f}GB")
            )
            return None
        return download_result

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
            shutil.rmtree(download_result.output_dir, ignore_errors=True)
            raise
        self._lane = lane
        self._release_backlog()  # 已进道，存量名额让给下一个下载
        logger.debug(f"进入{lane.value}道: url={self._url}")

        await self._reporter.report(self._t("处 理 中..."))
        if self._skip_media_processing:
            logger.debug(f"流水线完成: download_result={download_result}")
            # raw 不转码，但轮播视频仍转图片（keep_music 时保留原视频）；
            # zip slideshow_to_images=False，整包保留原文件。
            if self._slideshow_to_images and not self._slideshow_keep_music:
                processed_list = await self._step(
                    "轮播拆图",
                    lambda: process_slideshow_only(download_result),
                    cleanup=lambda: shutil.rmtree(download_result.output_dir, ignore_errors=True),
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
            lambda: process_media_files(download_result, slideshow_keep_music=self._slideshow_keep_music),
            cleanup=lambda: shutil.rmtree(download_result.output_dir, ignore_errors=True),
            timeout=MEDIA_STEP_TIMEOUT,
        )
        if processed_list is None:
            return None
        logger.debug(f"流水线完成: processed_count={len(processed_list)}")
        return await self._result_with_covers(
            parse_result, source_parse_result, download_result, processed_list
        )

    async def _result_with_covers(
        self,
        parse_result: AnyParseResult,
        source_parse_result: AnyParseResult,
        download_result: DownloadResult,
        processed_list: list[ProcessedMedia],
    ) -> PipelineResult:
        covers = await self._await_covers()
        cover_dir, self._cover_dir = self._cover_dir, None
        return PipelineResult(
            parse_result=parse_result,
            processed_list=processed_list,
            output_dir=download_result.output_dir,
            source_parse_result=source_parse_result,
            prepared_covers=covers,
            cover_dir=cover_dir if covers is not None else None,
        )

    async def _step[T](
        self,
        stage: str,
        action: Callable[[], Awaitable[T]],
        cleanup: Callable[[], None] | None = None,
        timeout: float | None = None,
        retries: int = 0,
        retry_delay: float = 1,
    ) -> T | None:
        """执行单个步骤，失败时统一处理（重试走 utils.retry.retry_async）。"""

        async def attempt() -> T:
            if timeout is not None:
                return await asyncio.wait_for(action(), timeout=timeout)
            return await action()

        def on_retry(attempt_no: int, error: Exception) -> None:
            if isinstance(error, TimeoutError) and timeout is not None:
                logger.error(f"[{stage}] 超时 (>{timeout}s)")
            else:
                logger.exception(error)
                logger.error(f"[{stage}] 失败, 以上为错误信息")
            logger.warning(f"[{stage}] 将在 {retry_delay}s 后重试 ({attempt_no}/{retries})")

        try:
            return await retry_async(
                attempt, attempts=retries + 1, delay=retry_delay, on_retry=on_retry
            )
        except TimeoutError as e:
            error = TimeoutError(f"[{stage}] 超时 (>{timeout}s)") if timeout is not None else e
            logger.error(str(error))
            await self._reporter.report_error(stage, error)
        except Exception as e:
            logger.exception(e)
            logger.error(f"[{stage}] 失败, 以上为错误信息")
            await self._reporter.report_error(stage, e)
        if cleanup:
            cleanup()
        return None
