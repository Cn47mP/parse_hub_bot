"""视频处理 — 转码决策编排 / remux / 分割 / 收尾。

从 utils/media_processing_unit.py 纯搬移而来，决策本身不变：
- 视频编码≠h264 → H.264 转码（硬件优先，失败回退 libx264）；
- 已是 h264 但容器非 mp4 / 音频不兼容 / 非 faststart → remux；
- 全部满足 → 原样直通。
- 无硬件编码且超阈值（时长/体积）→ 跳过转码直发原文件。
- 超过 TG 2000MB 上限 → 分割。

探测走 utils.media_probe，命令构造走 utils.media_transcode_strategy，
执行（含转码槽位隔离）走 utils.media_transcode_runner。
"""

import asyncio
import os
from collections.abc import Callable
from pathlib import Path

from utils.helpers import run_subprocess
from utils.media_probe import (
    FFMPEG,
    audio_can_copy,
    detect_hw_encoder,
    get_audio_codec,
    get_container,
    get_duration,
    get_video_codec,
    get_video_fps,
    get_video_height,
    is_faststart,
    probe_file,
)
from utils.media_transcode_runner import (
    Executor,
    TranscodeLimiter,
    get_default_limiter,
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
MAX_SLIDESHOW_FRAMES = 300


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
        transcode_executor: Executor | None = None,
        slideshow_keep_music: bool = False,
    ) -> None:
        self.output_dir = output_dir
        self.logger = logger
        self.autoplay_safe_transcode = autoplay_safe_transcode
        self.skip_max_duration = skip_max_duration
        self.skip_max_size = skip_max_size
        self.transcode_limiter = transcode_limiter or get_default_limiter()
        self.transcode_executor = transcode_executor
        self.slideshow_keep_music = slideshow_keep_music

    async def process_video(self, file_path: Path) -> MediaProcessResult:
        """处理视频，保证产物"可流式"（H.264+AAC+MP4+faststart）。

        决策顺序：
        1. 视频编码≠h264 → 走 H.264 转码（含硬件优先/兜底阈值），产物为 faststart mp4；
        2. 视频已是 h264 但（容器非 mp4 或 音频不兼容 mp4 或 非 faststart）→ remux 到 mp4
           （-c:v copy，音频不兼容时 -c:a aac），加 +faststart；
        3. 全部满足 → 原样直通，不产生新文件。
        """
        # autoplay_safe_transcode 关闭时完全退回旧行为：仅容器非 mp4 时 remux 换壳
        if not self.autoplay_safe_transcode:
            self.logger("autoplay_safe_transcode 已关闭，退回旧行为（仅 remux 换壳）")
            container = await get_container(file_path)
            if "mp4" not in container:
                converted = await self.remux_to_mp4(file_path)
                source = converted if converted != file_path else file_path
            else:
                source = file_path
            return await self._finalize_video(source)

        # 轮播视频（低帧率图片轮播，如小红书 2fps）：Telegram 不自动播放。
        # 配置保留音乐 → 补帧转码；否则拆图发送、丢弃音轨（2026-12-18）。
        fps = await get_video_fps(file_path)
        if 0 < fps <= 5:
            self.logger(f"轮播视频 fps={fps:g}, keep_music={self.slideshow_keep_music}: {file_path.name}")
            if self.slideshow_keep_music:
                converted = await self._pad_fps(file_path)
                return await self._finalize_video(converted)
            frames = await self._extract_frames(file_path)
            if frames:
                return MediaProcessResult(output_paths=frames, as_photos=True)
            self.logger("轮播拆图失败，回退正常视频处理")

        container = await get_container(file_path)
        vcodec = await get_video_codec(file_path)
        acodec = await get_audio_codec(file_path)
        self.logger(f"视频信息: container={container}, vcodec={vcodec}, acodec={acodec!r}, path={file_path}")

        intermediates: list[Path] = []
        source: Path = file_path

        try:
            if vcodec != "h264":
                # 视频编码不是 H.264 → 转码
                # 兜底：无硬件编码且超阈值的长/大视频，跳过转码直发原文件
                if not await self.has_hw_encoder() and await self._exceeds_skip_threshold(file_path):
                    self.logger(
                        "无硬件编码且视频超阈值（长/大），跳过转码直发原文件，"
                        "该视频可能无法自动播放（性能与体验取舍）"
                    )
                    return await self._finalize_video(file_path)
                self.logger(f"视频编码 {vcodec} != h264，走转码")
                converted = await self.ensure_h264(file_path)
                if converted != file_path:
                    source = converted
                    intermediates.append(converted)
                else:
                    # 转码失败回退原文件
                    return await self._finalize_video(file_path)
            else:
                # 已是 h264：容器非 mp4 / 音频不兼容 / 非 faststart → remux
                audio_incompatible = acodec in {"opus", "vorbis", "flac"}
                need_remux = "mp4" not in container or audio_incompatible or not is_faststart(file_path)
                if need_remux:
                    self.logger(
                        f"h264 但需要 remux: container={container}, acodec={acodec!r}, "
                        f"faststart={is_faststart(file_path)}"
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
        去重后帧图；非轮播或拆帧失败返回 None（调用方保留原视频）。"""
        fps = await get_video_fps(file_path)
        if not (0 < fps <= 5):
            return None
        self.logger(f"轮播视频 fps={fps:g}, 拆图: {file_path.name}")
        frames = await self._extract_frames(file_path)
        return frames or None

    async def _pad_fps(self, file_path: Path, target_fps: int = 30) -> Path:
        """轮播视频补帧转码到 target_fps，保留音轨；失败回退原文件。"""
        out = self.output_dir / (file_path.stem + "_fps.mp4")
        duration = await get_duration(file_path)
        cmd = [
            FFMPEG, "-i", str(file_path),
            "-vf", f"fps={target_fps},scale=trunc(iw/2)*2:trunc(ih/2)*2",
            "-c:v", "libx264", "-preset", "fast", "-crf", "18",
            "-pix_fmt", "yuv420p",
            "-c:a", "copy" if audio_can_copy(await probe_file(file_path)) else "aac",
            "-movflags", "+faststart",
            "-y", str(out),
        ]
        ok = await run_transcode(
            cmd, duration, logger=self.logger,
            limiter=self.transcode_limiter, job_name=file_path.name,
            executor=self.transcode_executor,
        )
        return out if ok else file_path

    async def _extract_frames(self, file_path: Path) -> list[Path]:
        """轮播视频逐帧拆图（JPG 质量 100），相邻重复帧去重。"""
        frames_dir = self.output_dir / (file_path.stem + "_frames")
        frames_dir.mkdir(parents=True, exist_ok=True)
        cmd = [
            FFMPEG, "-i", str(file_path),
            "-frames:v", str(MAX_SLIDESHOW_FRAMES),
            "-q:v", "1", "-y", str(frames_dir / "%04d.jpg"),
        ]
        try:
            rc, _, _ = await run_subprocess(
                cmd, timeout=600,
                stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
            )
        except TimeoutError:
            return []
        if rc != 0:
            self.logger(f"轮播拆帧 ffmpeg 失败 rc={rc}")
            return []
        frames = sorted(frames_dir.glob("*.jpg"))
        # 相邻帧感知去重：同一张图停留多帧时重编码噪声使文件大小不同，
        # 按大小去重无效（2026-12-18 实测 27->27）；缩到 16x16 灰度比像素差。
        from PIL import Image

        def thumb(f: Path) -> list[int] | None:
            try:
                with Image.open(f) as img:
                    return list(img.convert("L").resize((16, 16)).getdata())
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
        self.logger(f"轮播拆图: {len(frames)} 帧 -> 去重后 {len(deduped)} 张")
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
        return await _runner_remux_to_mp4(file_path, self.output_dir, logger=self.logger)

    async def ensure_h264(self, file_path: Path) -> Path:
        """确保视频为 H.264+AAC+faststart mp4；转码失败回退原文件。

        硬件编码优先（nvenc/qsv/videotoolbox），失败回退 libx264。
        输出强制 .mp4（file_path.stem + "_h264.mp4"）。
        转码在共享转码槽位内执行（见 TranscodeLimiter），不占满解析队列 worker。
        """
        out = self.output_dir / (file_path.stem + "_h264.mp4")
        duration = await get_duration(file_path)
        height = await get_video_height(file_path)
        probe = await probe_file(file_path)
        has_audio = bool(probe.audio_codec)
        audio_copy = audio_can_copy(probe)
        if has_audio:
            self.logger(
                f"音频: codec={probe.audio_codec} profile={probe.audio_profile!r} "
                f"channels={probe.audio_channels} copy={audio_copy}"
            )

        hw = await self.get_hw_encoder()
        if hw:
            self.logger(f"h264 转码: {file_path.name} -> {out.name}, duration={duration:.0f}s, encoder=HW:{hw}")
            cmd = build_hw_transcode_cmd(file_path, out, duration, height, hw, has_audio, audio_copy=audio_copy)
            ok = await run_transcode(
                cmd, duration, logger=self.logger,
                limiter=self.transcode_limiter, job_name=file_path.name,
                executor=self.transcode_executor,
            )
            if ok:
                self.logger(f"h264 硬件转码成功: {out}")
                return out
            self.logger(f"硬件转码失败，回退软件转码: {file_path.name}")

        self.logger(f"h264 转码: {file_path.name} -> {out.name}, duration={duration:.0f}s, encoder=SW:libx264")
        cmd = build_sw_transcode_cmd(file_path, out, duration, height, has_audio, audio_copy=audio_copy)
        self.logger(
            f"SW 转码策略: preset={cmd[cmd.index('-preset') + 1]}, "
            f"crf={cmd[cmd.index('-crf') + 1]}, scale={'720p' if '-vf' in cmd else 'original'}"
        )
        ok = await run_transcode(
            cmd, duration, logger=self.logger,
            limiter=self.transcode_limiter, job_name=file_path.name,
            executor=self.transcode_executor,
        )
        if ok:
            self.logger(f"h264 转码成功: size={out.stat().st_size / 1024 / 1024:.1f}MB")
            return out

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
        """
        if ffmpeg_args is None:
            ffmpeg_args = ["-c", "copy"]

        base = file_path.stem
        split_dir = output_dir / f"{base}_split"
        split_dir.mkdir(parents=True, exist_ok=True)
        # 分割产物统一为 .mp4（配合 faststart 保证流式），不沿用源后缀
        ext = "mp4"
        total_duration = int(await get_duration(file_path))
        self.logger(
            f"视频分割: duration={total_duration}s, "
            f"size_limit={size_limit / 1000 / 1000:.0f} MB ({size_limit / 1024 / 1024:.1f} MiB)"
        )

        cur, part, output_paths = 0, 1, []
        while cur < total_duration:
            if part > MAX_SPLIT_PARTS:
                raise RuntimeError(f"split video 超过段数上限 {MAX_SPLIT_PARTS}: {file_path}")
            out_file = split_dir / f"{base}_part_{part:03d}.{ext}"
            cmd = [
                FFMPEG,
                "-ss",
                str(cur),
                "-i",
                str(file_path),
                "-fs",
                str(size_limit),
                *ffmpeg_args,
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
                raise RuntimeError(f"split video timed out: {file_path} (part {part})") from None
            if rc != 0 or not out_file.exists() or out_file.stat().st_size == 0:
                raise RuntimeError(f"split video failed: {file_path} (part {part}, rc={rc})")

            new_dur = int(await get_duration(out_file))
            self.logger(f"分割 part {part}: offset={cur}s, duration={new_dur}s, file={out_file}")
            if new_dur <= 0:
                raise RuntimeError(f"split video 产物时长为 0: {file_path} (part {part})")
            output_paths.append(out_file)
            # 前进量必须为正：new_dur <= keep_sec 时 cur 不前进会无限循环切同一段。
            advance = new_dur - int(keep_sec) if cur + new_dur < total_duration else new_dur
            if advance <= 0:
                raise RuntimeError(f"split video 无法前进: {file_path} (part {part}, duration={new_dur}s)")
            cur += advance
            part += 1

        self.logger(f"视频分割完成: {len(output_paths)} 段")
        return output_paths, split_dir
