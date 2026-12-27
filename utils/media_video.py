"""视频处理 — 转码决策编排 / remux / 分割 / 收尾。

从 utils/media_processing_unit.py 纯搬移而来，决策本身：
- 视频编码≠h264（或 h264 Hi10P / pix_fmt 非 yuv420p）→ H.264 转码
  （硬件优先，失败回退 libx264，产物校验不合格同样回退）；
- 已是 h264 但容器非 mp4 / 音频不可 copy / 非 faststart → remux；
- 全部满足 → 原样直通。
- 无硬件编码且超阈值（时长/体积）→ 跳过转码直发原文件。
- 超过 TG 2000MB 上限 → 分割。

探测走 utils.media_probe，命令构造走 utils.media_transcode_strategy，
执行（含转码槽位隔离）走 utils.media_transcode_runner。
"""

import asyncio
import bisect
import os
import shutil
import uuid
from collections.abc import Callable
from pathlib import Path

from utils.helpers import run_subprocess
from utils.media_probe import (
    FFMPEG,
    FFPROBE,
    ProbeResult,
    audio_can_copy,
    audio_reencode_args,
    detect_hw_encoder,
    get_duration,
    is_faststart,
    probe_file,
)
from utils.media_transcode_runner import (
    Executor,
    TranscodeLimiter,
    get_default_light_limiter,
    get_default_limiter,
    reserve_unique_output,
    run_transcode,
)
from utils.media_transcode_runner import remux_to_mp4 as _runner_remux_to_mp4
from utils.media_transcode_strategy import (
    build_hw_transcode_cmd,
    build_sw_transcode_cmd,
)
from utils.media_types import MediaProcessResult

TG_MAX_VIDEO_SIZE = 2000 * 1000**2

# 每段分割（-c copy）的超时（秒）：copy 切分不重编码，每段应很快；
# 超时说明 ffmpeg 已挂住，不能让 worker 永远等下去（与转码/ remux 的
# wait_for + kill + 回收模式一致，见 utils/media_transcode_runner.py）。
SPLIT_SEGMENT_TIMEOUT = 600

# 分割段数上限：防异常时长/产物让循环切出成百上千段（审计 #17/#21）。
MAX_SPLIT_PARTS = 100
# 轮播拆帧上限：2fps×1h 能拆 7200 张；超过就不是轮播图集了（审计 #21）。
# 批次 D #12：先探总帧数，>上限直接回退正常视频，不再拆满 300 张截断发送。
MAX_SLIDESHOW_FRAMES = 300

# 可直通的 h264 pix_fmt：yuv420p / yuvj420p（full range）。
# 444/422/10bit（yuv444p、yuv422p、yuv420p10le 等）Telegram 不自动播放。
_AUTOPLAY_PIX_FMTS = {"yuv420p", "yuvj420p"}


_HDR_TRANSFERS = {"smpte2084", "arib-std-b67"}  # PQ / HLG


def is_hdr_video(probe: ProbeResult) -> bool:
    """HDR 判定：PQ/HLG 传递函数、杜比视界 side data，或 BT.2020 + 10bit。

    BT.2020 原色单独出现可能是 SDR 广色域，必须叠加 10bit 才算 HDR；
    PQ/HLG 传递函数本身就是 HDR 信号，不看位深。
    """
    if probe.video_dolby_vision:
        return True
    if probe.video_color_transfer in _HDR_TRANSFERS:
        return True
    return probe.video_color_primaries == "bt2020" and "10" in probe.video_pix_fmt


def _needs_forced_transcode(probe: ProbeResult) -> bool:
    """h264 但 profile/pix_fmt 不可自动播放时强制转码（批次 D #9）。

    Hi10P（profile "High 10"）与非 yuv420p/yuvj420p 的 pix_fmt
    （444/422/10bit）强制转码；pix_fmt 探不到（空）不误杀。
    """
    if "high 10" in probe.video_profile.lower() or "hi10" in probe.video_profile.lower():
        return True
    if probe.video_codec == "h264" and not probe.video_pix_fmt:
        return True  # pix_fmt 探不到保守转码，不赌自动播放（C14）
    return bool(probe.video_pix_fmt) and probe.video_pix_fmt not in _AUTOPLAY_PIX_FMTS


class VideoProcessor:
    """视频处理器：配置（输出目录/转码开关/跳过阈值/日志）由构造时传入。"""

    def __init__(
        self,
        output_dir: Path,
        *,
        logger: Callable = print,
        autoplay_safe_transcode: bool = True,
        skip_max_duration: float = 600,
        skip_max_size: int = 500 * 1000**2,
        transcode_limiter: TranscodeLimiter | None = None,
        light_limiter: TranscodeLimiter | None = None,
        transcode_executor: Executor | None = None,
        slideshow_keep_music: bool = False,
        hdr_passthrough: bool = False,
    ) -> None:
        self.output_dir = output_dir
        self.logger = logger
        self.autoplay_safe_transcode = autoplay_safe_transcode
        self.skip_max_duration = skip_max_duration
        self.skip_max_size = skip_max_size
        self.transcode_limiter = transcode_limiter or get_default_limiter()
        self.light_limiter = light_limiter or get_default_light_limiter()
        self.transcode_executor = transcode_executor
        self.slideshow_keep_music = slideshow_keep_music
        self.hdr_passthrough = hdr_passthrough

    async def process_video(self, file_path: Path) -> MediaProcessResult:
        """处理视频，保证产物"可流式"（H.264+AAC+MP4+faststart）。

        决策顺序：
        1. 视频编码≠h264（或 Hi10P/非 yuv420p）→ 走 H.264 转码
           （含硬件优先/兜底阈值），产物为 faststart mp4；
        2. 视频已是 h264 但（容器非 mp4 或 音频不可 copy 或 非 faststart）
           → remux 到 mp4（-c:v copy，音频不可 copy 时统一转 aac），
           加 +faststart；
        3. 全部满足 → 原样直通，不产生新文件。
        """
        probe = await probe_file(file_path)
        if not probe.format_name:
            raise ValueError(f"ffprobe failed to get container: {file_path}")
        container = probe.format_name
        vcodec = probe.video_codec
        acodec = probe.audio_codec

        # 未知编码（如抖音 ByteVC2，codec_tag=bvc2、ffprobe 无
        # codec_name）：ffmpeg 解不了、Telegram 也播不了。此前走
        # 转码失败回退原文件静默发送，用户收到只有音频+封面一帧，
        # 还被记成完成、重发被去重跳过（2026-12-27 生产实测）。
        # 这里直接抛错走队列重试：重解析可能拿到可播档；重试耗尽
        # 明确失败，也好过发一个播不了的视频。
        if probe.has_video and (not vcodec or vcodec == "unknown" or probe.video_codec_tag == "bvc2"):
            raise ValueError(
                f"视频编码无法解码: codec={vcodec!r} tag={probe.video_codec_tag!r} "
                f"path={file_path.name}"
            )

        # autoplay_safe_transcode 关闭时完全退回旧行为：仅容器非 mp4 时 remux 换壳
        if not self.autoplay_safe_transcode:
            self.logger("autoplay_safe_transcode 已关闭，退回旧行为（仅 remux 换壳）")
            if "mp4" not in container:
                converted = await self.remux_to_mp4(file_path)
                source = converted if converted != file_path else file_path
            else:
                source = file_path
            return await self._finalize_video(source)

        # HDR 直通（/cfg「HDR 视频直通」开）：源视频什么样就什么样，
        # 不转码、不拆轮播；只在容器/音频/faststart 不合规时换壳
        # （-c:v copy，画面与 HDR 元数据原样保留，音频按白名单处理）。
        if self.hdr_passthrough and is_hdr_video(probe):
            self.logger(
                f"HDR 直通: codec={vcodec} profile={probe.video_profile!r} "
                f"pix_fmt={probe.video_pix_fmt!r} primaries={probe.video_color_primaries!r} "
                f"transfer={probe.video_color_transfer!r} dv={probe.video_dolby_vision}: {file_path.name}"
            )
            has_audio = bool(acodec)
            audio_ok = (not has_audio) or audio_can_copy(probe)
            container_ok = file_path.suffix.lower() == ".mp4" and "mp4" in container.split(",")
            if container_ok and audio_ok and is_faststart(file_path):
                return await self._finalize_video(file_path)
            converted = await self.remux_to_mp4(file_path)
            source = converted if converted != file_path else file_path
            return await self._finalize_video(source)

        # 轮播视频（低帧率图片轮播，如小红书 2fps）：Telegram 不自动播放。
        # 配置保留音乐 → 补帧转码；否则拆图发送、丢弃音轨（2026-12-18）。
        fps = probe.video_fps
        if 0 < fps <= 5:
            self.logger(f"轮播视频 fps={fps:g}, keep_music={self.slideshow_keep_music}: {file_path.name}")
            if self.slideshow_keep_music:
                converted = await self._pad_fps(file_path)
                return await self._finalize_video(converted)
            frames = await self._extract_frames(file_path)
            if frames:
                return MediaProcessResult(output_paths=frames, as_photos=True)
            self.logger("轮播拆图失败/帧数超限，回退正常视频处理")

        self.logger(f"视频信息: container={container}, vcodec={vcodec}, acodec={acodec!r}, path={file_path}")

        intermediates: list[Path] = []
        source: Path = file_path

        try:
            if vcodec != "h264" or _needs_forced_transcode(probe):
                # 视频编码不是 H.264（或 Hi10P/444/10bit 等不可自动播放）→ 转码
                # 兜底：无硬件编码且超阈值的长/大视频，跳过转码直发原文件
                if (
                    not _needs_forced_transcode(probe)
                    and not await self.has_hw_encoder()
                    and await self._exceeds_skip_threshold(file_path)
                ):
                    self.logger(
                        "无硬件编码且视频超阈值（长/大），跳过转码直发原文件，"
                        "该视频可能无法自动播放（性能与体验取舍）"
                    )
                    return await self._finalize_video(file_path)
                self.logger(
                    f"视频编码 {vcodec} profile={probe.video_profile!r} "
                    f"pix_fmt={probe.video_pix_fmt!r}，走转码"
                )
                converted = await self.ensure_h264(file_path)
                if converted != file_path:
                    source = converted
                    intermediates.append(converted)
                else:
                    # 转码失败回退原文件
                    return await self._finalize_video(file_path)
            else:
                # 已是 h264：容器非 mp4 / 音频不可 copy / 非 faststart → remux。
                # .mov 的 format_name 同样含 mp4（mov,mp4,...），必须按后缀
                # 区分：后缀不是 .mp4 一律 remux 换壳（批次 D #9）。
                has_audio = bool(acodec)
                audio_ok = (not has_audio) or audio_can_copy(probe)
                container_ok = file_path.suffix.lower() == ".mp4" and "mp4" in container.split(",")
                faststart = is_faststart(file_path)
                need_remux = not container_ok or not audio_ok or not faststart
                if need_remux:
                    self.logger(
                        f"h264 但需要 remux: container={container}, suffix={file_path.suffix}, "
                        f"acodec={acodec!r}, audio_ok={audio_ok}, faststart={faststart}"
                    )
                    converted = await self.remux_to_mp4(file_path)
                    if converted != file_path:
                        source = converted
                        intermediates.append(converted)
                else:
                    self.logger("h264+AAC+mp4+faststart 全部满足，原样直通")
                    return await self._finalize_video(file_path)

            result = await self._finalize_video(source)
            return result
        finally:
            # 清理中间产物：删除不在最终 output_paths 里的（分割后源不再被发送）
            _result = locals().get("result")
            final_paths = set(_result.output_paths) if _result else set()
            for p in intermediates:
                if p not in final_paths and p.exists():
                    self.logger(f"删除中间文件: {p}")
                    os.remove(p)

    async def extract_slideshow_frames(self, file_path: Path) -> list[Path] | None:
        """轮播判定+拆帧（raw 模式只做这一步，不转码）：≤5fps 返回
        去重后帧图；非轮播、帧数超限或拆帧失败返回 None（调用方保留原视频）。"""
        probe = await probe_file(file_path)
        fps = probe.video_fps
        if not (0 < fps <= 5):
            return None
        self.logger(f"轮播视频 fps={fps:g}, 拆图: {file_path.name}")
        frames = await self._extract_frames(file_path)
        return frames or None

    async def _validate_transcode_output(self, out: Path, source_duration: float) -> bool:
        """转码产物校验（批次 D #8）：存在、非空、probe 时长在容差内。

        rc=0 不代表产物完整（ffmpeg 可能写出截断文件）。源时长 >0 时
        要求产物时长 >= 源- max(1s, 源*10%) 且 >= 源*0.5；轮播补帧
        不改变时长，同一容差适用。源时长探不到时只验存在/非空。
        """
        try:
            if not out.exists() or out.stat().st_size == 0:
                self.logger(f"转码产物不存在或为空: {out}")
                return False
        except OSError:
            return False
        out_probe = await probe_file(out)
        if out_probe.video_codec != "h264":
            # 空/未知编码同样不合格：产物没有可播视频轨不能算成功。
            self.logger(
                f"转码产物编码不合格: codec={out_probe.video_codec!r} "
                f"tag={out_probe.video_codec_tag!r}"
            )
            return False
        if out_probe.video_pix_fmt and out_probe.video_pix_fmt not in _AUTOPLAY_PIX_FMTS:
            self.logger(f"转码产物 pix_fmt 不合格: {out_probe.video_pix_fmt}")
            return False
        if source_duration > 0:
            out_duration = await get_duration(out)
            threshold = max(source_duration * 0.5, source_duration - max(1.0, source_duration * 0.1))
            if out_duration < threshold:
                self.logger(
                    f"转码产物时长不合格: 源 {source_duration:.1f}s 产物 {out_duration:.1f}s "
                    f"(阈值 {threshold:.1f}s): {out}"
                )
                return False
        return True

    async def _pad_fps(self, file_path: Path, target_fps: int = 30) -> Path:
        """轮播视频补帧转码到 target_fps，保留音轨；失败/产物不合格回退原文件。"""
        out = reserve_unique_output(self.output_dir, file_path.stem, "_fps", ".mp4")
        probe = await probe_file(file_path)
        duration = probe.duration or 0.0
        has_audio = bool(probe.audio_codec)
        cmd = [
            FFMPEG, "-nostdin", "-nostats", "-i", str(file_path),
            "-map", "0:V:0",
            *(["-map", "0:a:0?"] if has_audio else []),
            "-vf", f"fps={target_fps},scale=trunc(iw/2)*2:trunc(ih/2)*2",
            "-c:v", "libx264", "-preset", "fast", "-crf", "18",
            "-pix_fmt", "yuv420p",
            *(["-c:a", "copy"] if has_audio and audio_can_copy(probe)
              else audio_reencode_args(probe) if has_audio else []),
            "-movflags", "+faststart",
            "-y", str(out),
        ]
        ok = await run_transcode(
            cmd, duration, logger=self.logger,
            limiter=self.transcode_limiter, job_name=file_path.name,
            executor=self.transcode_executor,
            source_size=file_path.stat().st_size if file_path.exists() else None,
        )
        if ok and await self._validate_transcode_output(out, duration):
            return out
        out.unlink(missing_ok=True)
        self.logger(f"轮播补帧失败，回退原文件: {file_path}")
        return file_path

    async def _extract_frames(self, file_path: Path) -> list[Path]:
        """轮播视频逐帧拆图（JPG 质量 100），相邻重复帧去重。

        先探总帧数（nb_frames 或 duration*fps），>300 直接回退
        （返回 []，上层走正常视频）；帧目录唯一化，只收本次清单；
        ffmpeg + 去重占轻量名额，去重在线程里跑不堵事件循环。
        """
        probe = await probe_file(file_path)
        total_frames = probe.video_nb_frames
        if total_frames <= 0 and probe.duration and probe.video_fps > 0:
            total_frames = int(probe.duration * probe.video_fps)
        if total_frames > 2000:
            self.logger(f"轮播帧数 {total_frames} 过多，回退正常视频: {file_path.name}")
            return []

        frames_dir = self.output_dir / f"{file_path.stem}_frames_{uuid.uuid4().hex[:8]}"
        frames_dir.mkdir(parents=True, exist_ok=False)
        cmd = [
            FFMPEG, "-nostdin", "-nostats", "-i", str(file_path),
            "-map", "0:V:0",
            "-frames:v", "2000",
            "-q:v", "1", "-y", str(frames_dir / "%04d.jpg"),
        ]
        try:
            async with self.light_limiter.slot(f"{file_path.name}#frames", probe.duration or 0.0):
                rc, _, _ = await run_subprocess(
                    cmd, timeout=600,
                    stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
                )
                if rc != 0:
                    self.logger(f"轮播拆帧 ffmpeg 失败 rc={rc}")
                    shutil.rmtree(frames_dir, ignore_errors=True)
                    return []
                # 唯一目录里只有本次产物，清单即本次帧（不混入旧帧）。
                frames = sorted(frames_dir.glob("*.jpg"))
                deduped = await asyncio.to_thread(self._dedup_frames, frames)
        except TimeoutError:
            shutil.rmtree(frames_dir, ignore_errors=True)
            return []
        self.logger(f"轮播拆图: {len(frames)} 帧 -> 去重后 {len(deduped)} 张")
        if len(deduped) > MAX_SLIDESHOW_FRAMES:
            # 去重后仍超上限：回退视频，不截断当完整图集（C12）
            shutil.rmtree(frames_dir, ignore_errors=True)
            return []
        return deduped

    @staticmethod
    def _dedup_frames(frames: list[Path]) -> list[Path]:
        """相邻帧感知去重（同步版，调用方放线程池）。

        同一张图停留多帧时重编码噪声使文件大小不同，按大小去重无效
        （2026-12-18 实测 27->27）；缩到 16x16 灰度比像素差。
        draft/thumbnail 降采样解码，不全尺寸解码堵线程。
        """
        from PIL import Image

        def thumb(f: Path) -> list[int] | None:
            try:
                with Image.open(f) as img:
                    img.draft("L", (16, 16))
                    small = img.convert("L")
                    small.thumbnail((16, 16))
                    return list(small.resize((16, 16)).tobytes())
            except Exception:
                return None

        deduped: list[Path] = []
        prev: list[int] | None = None
        for f in frames:
            cur = thumb(f)
            if cur is not None and prev is not None:
                diff = sum(abs(a - b) for a, b in zip(cur, prev, strict=True)) / len(cur)
                if diff < 2.0:
                    continue
            deduped.append(f)
            if cur is not None:
                prev = cur
        return deduped

    async def _exceeds_skip_threshold(self, file_path: Path) -> bool:
        """无硬件编码时的兜底阈值判断：时长 > max_duration 或 体积 > max_size"""
        try:
            duration = await get_duration(file_path)
            size = file_path.stat().st_size
        except Exception:
            return False
        if duration > self.skip_max_duration:
            return True
        if size > self.skip_max_size:
            return True
        return False

    async def _finalize_video(self, source: Path, tg_max_size: int = TG_MAX_VIDEO_SIZE) -> MediaProcessResult:
        """分割超限视频或直接返回，兼容现有 output_paths/temp_dir 语义"""
        try:
            video_size = source.stat().st_size
        except OSError:
            video_size = 0
        self.logger(f"视频大小: {video_size / 1000 / 1000:.1f} MB ({video_size / 1024 / 1024:.1f} MiB)")
        if video_size > tg_max_size:
            self.logger(f"视频超过 {tg_max_size / 1000 / 1000:.0f} MB 限制，开始分割")
            output_paths, output_dir = await self.split_video(source, self.output_dir, tg_max_size)
            return MediaProcessResult(output_paths=output_paths, temp_dir=output_dir)
        return MediaProcessResult(output_paths=[source])

    async def get_hw_encoder(self) -> str | None:
        """可用的硬件 H.264 编码器名, None 表示只能用软件编码。

        探测结果由 utils.media_probe 进程级缓存（首次调用探测一次，之后复用），
        这里不再挂实例级缓存——VideoProcessor 每次请求新建实例，实例级缓存等于没缓存。
        """
        return await detect_hw_encoder()

    async def has_hw_encoder(self) -> bool:
        """是否可用硬件 H.264 编码器(惰性缓存)"""
        return await self.get_hw_encoder() is not None

    async def remux_to_mp4(self, file_path: Path) -> Path:
        """重封装到 faststart mp4（视频 -c:v copy 零重编码）；失败抛异常。"""
        return await _runner_remux_to_mp4(
            file_path, self.output_dir, logger=self.logger, limiter=self.light_limiter
        )

    async def ensure_h264(self, file_path: Path) -> Path:
        """确保视频为 H.264+AAC+faststart mp4；转码失败回退原文件。

        硬件编码优先（nvenc/qsv/videotoolbox），失败或产物校验
        不合格回退 libx264；软件也失败/不合格删产物回退原文件。
        输出唯一路径（``{stem}[_uuid]_h264.mp4``，同 stem 并发不碰撞）。
        转码在共享转码槽位内执行（见 TranscodeLimiter），不占满解析队列 worker。
        """
        out = reserve_unique_output(self.output_dir, file_path.stem, "_h264", ".mp4")
        probe = await probe_file(file_path)
        duration = probe.duration or 0.0
        height = probe.video_height
        has_audio = bool(probe.audio_codec)
        audio_copy = audio_can_copy(probe)
        source_size = file_path.stat().st_size if file_path.exists() else None
        if has_audio:
            self.logger(
                f"音频: codec={probe.audio_codec} profile={probe.audio_profile!r} "
                f"channels={probe.audio_channels} copy={audio_copy}"
            )

        hw = await self.get_hw_encoder()
        if hw:
            self.logger(f"h264 转码: {file_path.name} -> {out.name}, duration={duration:.0f}s, encoder=HW:{hw}")
            cmd = build_hw_transcode_cmd(
                file_path, out, duration, height, hw, has_audio,
                audio_copy=audio_copy, reencode_args=audio_reencode_args(probe),
            )
            ok = await run_transcode(
                cmd, duration, logger=self.logger,
                limiter=self.transcode_limiter, job_name=file_path.name,
                executor=self.transcode_executor, source_size=source_size,
            )
            if ok and await self._validate_transcode_output(out, duration):
                self.logger(f"h264 硬件转码成功: {out}")
                return out
            self.logger(f"硬件转码失败/产物不合格，回退软件转码: {file_path.name}")
            # 截断占位保留路径预留，软件转码覆写同一路径。
            out.write_bytes(b"")

        self.logger(
            f"h264 转码: {file_path.name} -> {out.name}, duration={duration:.0f}s, "
            f"src={probe.video_width}x{probe.video_height}@{probe.video_fps:g}fps, encoder=SW:libx264"
        )
        cmd = build_sw_transcode_cmd(
            file_path, out, duration, height, has_audio,
            audio_copy=audio_copy, reencode_args=audio_reencode_args(probe),
        )
        self.logger(
            f"SW 转码策略: preset={cmd[cmd.index('-preset') + 1]}, "
            f"crf={cmd[cmd.index('-crf') + 1]}, "
            f"scale={'720p' if 'scale=-2:720' in cmd[cmd.index('-vf') + 1] else 'original'}"
        )
        ok = await run_transcode(
            cmd, duration, logger=self.logger,
            limiter=self.transcode_limiter, job_name=file_path.name,
            executor=self.transcode_executor, source_size=source_size,
        )
        if ok and await self._validate_transcode_output(out, duration):
            self.logger(f"h264 转码成功: size={out.stat().st_size / 1024 / 1024:.1f}MB")
            return out

        out.unlink(missing_ok=True)
        self.logger(f"转码失败，该视频可能无法自动播放，返回原文件: {file_path}")
        return file_path

    async def split_video(
        self,
        file_path: Path,
        output_dir: Path,
        size_limit: int = TG_MAX_VIDEO_SIZE,
        ffmpeg_args: list[str] | None = None,
        keep_sec: float = 1.0,
        segment_timeout: float = SPLIT_SEGMENT_TIMEOUT,
    ) -> tuple[list[Path], Path]:
        """按大小切分视频；单段 ffmpeg 超时抛 RuntimeError，不静默返回不完整分段。

        超时语义与 remux_to_mp4 一致：抛异常，让上层按失败处理（不发送残缺分段），
        而不是返回已切好的部分——调用方 _finalize_video / process_video 对异常
        不做吞掉处理，异常会沿 process() 向上传播到解析管线按失败计。

        批次 D #1：时长 0/负直接抛错（不空成功）；-fs 给 limit*0.95
        留余量，产物仍超 limit 抛错；每段 +faststart；float 时长推进；
        split_dir 带 uuid 唯一化；整段分割占一个转码槽（调用方
        _finalize_video 不在转码槽内，不嵌套）。

        keyframe 对齐（审查残余 2026-12-23）：先探全片关键帧时刻表，
        每段终点落在关键帧上、下一段从同一关键帧开始，copy 切分
        零缺口零重叠且不重编码（不降画质、HDR 直通源也不被破坏）。
        探不到关键帧表时退回旧行为：-ss seek 到最近 keyframe +
        keep_sec 重叠推进。段产物被 -fs 截断（没切到计划终点）时
        不按计划终点推进，改按产物实际覆盖推进，避免跳过内容。
        """
        if ffmpeg_args is None:
            ffmpeg_args = ["-c", "copy"]
        if size_limit <= 0:
            raise ValueError(f"split video size_limit 必须为正: {size_limit}")

        total_duration = await get_duration(file_path)
        if total_duration <= 0:
            raise RuntimeError(f"split video 源时长为 0/探不到，无法分割: {file_path}")
        base = file_path.stem
        split_dir = output_dir / f"{base}_split_{uuid.uuid4().hex[:8]}"
        split_dir.mkdir(parents=True, exist_ok=False)
        # 分割产物统一为 .mp4（配合 faststart 保证流式），不沿用源后缀
        ext = "mp4"
        fs_limit = int(size_limit * 0.95)
        self.logger(
            f"视频分割: duration={total_duration:.1f}s, "
            f"size_limit={size_limit / 1000 / 1000:.0f} MB ({size_limit / 1024 / 1024:.1f} MiB)"
        )

        # -fs 的检查粒度粗（实测 1MB 限额产出 1.055MB，小文件甚至整段
        # 写完才检查），0.95 余量之外再按平均码率估算每段时长给 -t，
        # 产物仍超限则收缩 -t 重试，最终仍超才抛错。
        try:
            bytes_per_sec = file_path.stat().st_size / total_duration
        except OSError:
            bytes_per_sec = 0.0

        output_paths: list[Path] = []
        async with self.light_limiter.slot(f"{file_path.name}#split", total_duration):
            keyframes = await self._probe_keyframe_times(file_path)
            if keyframes and keyframes[0] > 0.5:
                # 首关键帧不在片头（异常 start_time）：对齐不可靠，退回旧行为
                keyframes = []
            cur = 0.0
            part = 1
            while cur < total_duration - 0.01:
                if part > MAX_SPLIT_PARTS:
                    raise RuntimeError(f"split video 超过段数上限 {MAX_SPLIT_PARTS}: {file_path}")
                out_file = split_dir / f"{base}_part_{part:03d}.{ext}"
                seg_dur: float | None = None
                aligned_end: float | None = None
                if bytes_per_sec > 0:
                    estimate = fs_limit / bytes_per_sec
                    if estimate < total_duration - cur:
                        seg_dur = estimate
                        if keyframes:
                            target = cur + estimate
                            idx = bisect.bisect_right(keyframes, target + 0.001) - 1
                            candidate = keyframes[idx] if idx >= 0 else None
                            if candidate is not None and candidate > cur + 0.01:
                                aligned_end = candidate
                            else:
                                # 单 GOP 比目标段还长：切到下一个关键帧
                                nxt = bisect.bisect_right(keyframes, cur + 0.01)
                                if nxt < len(keyframes):
                                    aligned_end = keyframes[nxt]
                            if aligned_end is not None:
                                seg_dur = aligned_end - cur
                rc = -1
                for _attempt in range(4):
                    cmd = [
                        FFMPEG,
                        "-nostdin",
                        "-nostats",
                        "-ss",
                        f"{cur:.3f}",
                        "-i",
                        str(file_path),
                        "-map",
                        "0:V:0",
                        "-map",
                        "0:a:0?",
                        *(["-t", f"{seg_dur:.3f}"] if seg_dur is not None else []),
                        "-fs",
                        str(fs_limit),
                        *ffmpeg_args,
                        "-movflags",
                        "+faststart",
                        "-y",
                        str(out_file),
                    ]
                    try:
                        rc, _, _ = await run_subprocess(
                            cmd, timeout=segment_timeout,
                            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
                        )
                    except TimeoutError:
                        self.logger(f"分割 part {part} 超时（>{segment_timeout:g}s），分割失败")
                        raise RuntimeError(
                            f"split video timed out: {file_path} (part {part})"
                        ) from None
                    if rc != 0 or not out_file.exists() or out_file.stat().st_size == 0:
                        raise RuntimeError(f"split video failed: {file_path} (part {part}, rc={rc})")
                    part_size = out_file.stat().st_size
                    if part_size <= size_limit:
                        break
                    # 超限：对齐模式先退到上一个关键帧重试（仍零缺口）；
                    # 无更早关键帧才按超限比例收缩段时长（放弃对齐）。
                    if aligned_end is not None and keyframes:
                        idx = bisect.bisect_left(keyframes, aligned_end - 0.001) - 1
                        prev = keyframes[idx] if idx >= 0 else None
                        if prev is not None and prev > cur + 0.01:
                            aligned_end = prev
                            seg_dur = aligned_end - cur
                            self.logger(f"分割 part {part} 产物超限，退到上一关键帧 {prev:.1f}s 重试")
                            continue
                        aligned_end = None
                    current_dur = seg_dur if seg_dur is not None else total_duration - cur
                    seg_dur = current_dur * (fs_limit / part_size) * 0.9
                    self.logger(
                        f"分割 part {part} 产物 {part_size} > {size_limit}，"
                        f"收缩段时长至 {seg_dur:.1f}s 重试"
                    )
                if out_file.stat().st_size > size_limit:
                    raise RuntimeError(
                        f"split video 产物超限: {file_path} (part {part}, "
                        f"{out_file.stat().st_size} > {size_limit})"
                    )

                part_probe = await probe_file(out_file)
                new_dur = part_probe.duration or 0.0
                # start_time 为负时其绝对值是 keyframe pre-roll，实际覆盖
                # 终点 = cur + start_time + duration；start_time>=0 时
                # 只能按 duration 推进（见 docstring 的缺口说明）。
                start_time = part_probe.video_start_time
                covered = new_dur + (start_time if start_time is not None and start_time < 0 else 0.0)
                self.logger(
                    f"分割 part {part}: offset={cur:.1f}s, duration={new_dur:.1f}s, file={out_file}"
                )
                if new_dur <= 0:
                    raise RuntimeError(f"split video 产物时长为 0: {file_path} (part {part})")
                output_paths.append(out_file)
                if aligned_end is not None and new_dur >= (seg_dur or 0) - 0.5:
                    # 切到了计划关键帧：下一段从同一关键帧开始，零缺口零重叠
                    if aligned_end >= total_duration - 0.01:
                        break
                    cur = aligned_end
                    part += 1
                    continue
                if cur + covered >= total_duration - 0.01:
                    break
                # 前进量必须为正：段长 <= keep_sec 时重叠取段长一半，
                # 否则 cur 不前进会无限循环切同一段。
                advance = covered - min(float(keep_sec), covered * 0.5)
                if advance <= 0:
                    raise RuntimeError(
                        f"split video 无法前进: {file_path} (part {part}, duration={new_dur:.1f}s)"
                    )
                cur += advance
                part += 1

        if not output_paths:
            raise RuntimeError(f"split video 未产出任何分段: {file_path}")
        self.logger(f"视频分割完成: {len(output_paths)} 段")
        return output_paths, split_dir


    async def _probe_keyframe_times(self, file_path: Path) -> list[float]:
        """探全片视频关键帧时刻（秒，升序去重）；失败返回 [] 走旧行为。"""
        cmd = [
            FFPROBE, "-v", "error",
            "-select_streams", "v:0",
            "-show_entries", "packet=pts_time,flags",
            "-of", "csv=p=0",
            str(file_path),
        ]
        try:
            rc, out, _ = await run_subprocess(cmd, timeout=120)
        except (TimeoutError, OSError):
            return []
        if rc != 0:
            return []
        times: list[float] = []
        for line in out.decode(errors="ignore").splitlines():
            parts = line.strip().split(",")
            if len(parts) < 2 or "K" not in parts[1]:
                continue
            try:
                times.append(float(parts[0]))
            except ValueError:
                continue
        return sorted(set(times))
