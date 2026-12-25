"""转码执行 — 运行 ffmpeg 转码命令，并做转码槽位的并发隔离。

背景（生产实测 2026-12-10）：转码本身是异步子进程，不阻塞事件循环，
但会占满 CPU；2 个长 4K 60fps HEVC→H.264 软件转码
各跑 15–20 分钟、占满 8 核时，队列里后面的消息长时间得不到任何回复。

隔离设计：
- TranscodeLimiter：进程内共享的转码槽位信号量，与解析/下载队列分开限流。
  所有 MediaProcessingUnit 实例默认共用同一个 limiter（见 get_default_limiter），
  每个实例单独建 limiter 起不到限流作用。
- 槽位数默认 1（与生产 services/media.py 的 TRANSCODE_LIMITER 一致，
  分道后视频道并发 2、转码槽 1，图片道不受转码堵塞）。
- 进度可见性：limiter.status() 快照（槽位占用、排队数、在跑任务的文件名/
  源时长/已跑秒数）+ 开始/排队/完成日志；/admin 面板经 ParseQueue.status()
  一并返回（见 plugins/parse/queue.py）。
- remux/merge/split/拆帧走单独的轻量名额（默认 2），不占转码槽：
  它们是 -c copy 快操作，大文件 copy 也吃 IO/CPU 需要限流，但塞进
  转码槽会让轻活排在整串转码后面（2026-12-24 实测等 26 分钟，
  批次 D #17 的占槽做法已改掉）。轻量名额与转码槽互不嵌套。

executor 可注入：测试用假执行器代替真实 ffmpeg，不跑真实长转码。
"""

import asyncio
import os
import time
import uuid
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path

from utils.helpers import run_subprocess
from utils.media_probe import FFMPEG, audio_can_copy, audio_reencode_args, probe_file

# 默认转码槽位数：与生产一致（services/media.py 固定 1 槽）。
DEFAULT_TRANSCODE_SLOTS = 1

# 轻量名额数：remux/merge/split/拆帧等 -c copy 操作的并发上限，
# 与转码槽分开，轻活不排在转码后面。
DEFAULT_LIGHT_SLOTS = 2

# 单次转码超时绝对上限（秒）：再长的视频也不许占死转码槽超过 3 小时。
TRANSCODE_TIMEOUT_CAP = 3 * 3600

# ffmpeg 执行器：跑一条命令，返回 (退出码, stderr 尾部)。
# 默认走真实子进程；测试注入假执行器（sleep 一下即返回），不跑真实长转码。
# 超时约定返回码 -1。
Executor = Callable[[list[str], float], Awaitable[tuple[int, str]]]


async def _default_executor(cmd: list[str], timeout: float) -> tuple[int, str]:
    try:
        rc, _, stderr = await run_subprocess(cmd, timeout=timeout, stdout=asyncio.subprocess.DEVNULL)
    except TimeoutError:
        # 超时已由 run_subprocess kill+wait 回收，不留孤儿 ffmpeg。
        return -1, ""
    if rc != 0:
        return rc, stderr.decode(errors="replace")[-200:]
    return 0, ""


def reserve_unique_output(output_dir: Path, stem: str, tag: str, ext: str) -> Path:
    """为产物预留唯一路径，防同 stem 并发碰撞（批次 D #6）。

    先试 ``{stem}{tag}{ext}``（如 ``v_h264.mp4``），已被占用
    （文件存在，包括另一并发任务的占位）时退到
    ``{stem}_{uuid8}{tag}{ext}``，始终保留 ``{tag}{ext}`` 结尾
    （endswith ``_h264.mp4`` 等判定不变）。用 O_CREAT|O_EXCL
    原子建空占位文件：并发同 stem 时只有一个能拿到 plain 名，
    其余自动带 uuid，不会互相覆写。ffmpeg -y / PIL save 直接
    覆写占位即可；失败路径由调用方删除产物。
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    stem = stem[:100]  # 超长 stem 截断防 OSError（C29）
    candidates = [output_dir / f"{stem}{tag}{ext}"]
    candidates += [output_dir / f"{stem}_{uuid.uuid4().hex[:8]}{tag}{ext}" for _ in range(8)]
    for candidate in candidates:
        try:
            fd = os.open(candidate, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            continue
        os.close(fd)
        return candidate
    raise RuntimeError(f"无法为产物预留唯一路径: {output_dir / (stem + tag + ext)}")


@dataclass
class TranscodeJob:
    """一个在跑的转码任务（供 status() 快照与日志用）。"""

    name: str
    duration: float  # 源视频时长（秒），0 表示未知
    started_at: float = field(default_factory=time.monotonic)

    @property
    def elapsed(self) -> float:
        return time.monotonic() - self.started_at


class TranscodeLimiter:
    """转码槽位：信号量 + 在跑任务登记。进程内所有转码共用一个实例。"""

    def __init__(self, max_slots: int = DEFAULT_TRANSCODE_SLOTS) -> None:
        if max_slots < 1:
            raise ValueError(f"max_slots 至少为 1，得到 {max_slots}")
        self.max_slots = max_slots
        self._sem = asyncio.Semaphore(max_slots)
        self._active: dict[str, TranscodeJob] = {}
        self._waiting = 0

    @property
    def active_count(self) -> int:
        return len(self._active)

    @property
    def free_slots(self) -> int:
        return self.max_slots - len(self._active)

    @property
    def waiting_count(self) -> int:
        return self._waiting

    @asynccontextmanager
    async def slot(self, job_name: str, duration: float = 0.0):
        """占一个转码槽位；满了就排队等，不占解析队列 worker 之外的资源。

        同名 job 并发时登记 key 加 uuid 后缀，避免 status 互相覆盖
        （唯一产物名已基本避免同名，这里兜底）。
        """
        job = TranscodeJob(name=job_name, duration=duration)
        # 有空闲槽位时 acquire() 在同一回合内完成（不让出事件循环），
        # _waiting 只在真正排队时才保持 >0，计数准确。
        self._waiting += 1
        try:
            await self._sem.acquire()
        finally:
            self._waiting -= 1
        key = job_name
        if key in self._active:
            key = f"{job_name}#{uuid.uuid4().hex[:6]}"
        self._active[key] = job
        try:
            yield job
        finally:
            self._active.pop(key, None)
            self._sem.release()

    def status(self) -> dict:
        """快照：槽位占用、排队数、在跑任务（文件名/源时长/已跑秒数）。"""
        return {
            "max_slots": self.max_slots,
            "active": len(self._active),
            "free": self.free_slots,
            "waiting": self._waiting,
            "jobs": [
                {
                    "name": job.name,
                    "duration": round(job.duration, 1),
                    "elapsed": round(job.elapsed, 1),
                }
                for job in self._active.values()
            ],
        }


_default_limiter: TranscodeLimiter | None = None
_default_light_limiter: TranscodeLimiter | None = None


def get_default_limiter(max_slots: int = DEFAULT_TRANSCODE_SLOTS) -> TranscodeLimiter:
    """进程内默认共享 limiter；首次创建时用给定的槽位数，之后忽略该参数。"""
    global _default_limiter
    if _default_limiter is None:
        _default_limiter = TranscodeLimiter(max_slots)
    return _default_limiter


def get_default_light_limiter(max_slots: int = DEFAULT_LIGHT_SLOTS) -> TranscodeLimiter:
    """进程内默认共享轻量名额；首次创建时用给定的名额数，之后忽略该参数。"""
    global _default_light_limiter
    if _default_light_limiter is None:
        _default_light_limiter = TranscodeLimiter(max_slots)
    return _default_light_limiter


def set_default_limiter(limiter: TranscodeLimiter) -> TranscodeLimiter:
    """把给定的 limiter 设为进程内默认共享 limiter（生产调用方在启动时调一次）。

    此后新建的 MediaProcessingUnit 与 transcode_status() 都用它，
    /admin 面板看到的才是真正限流的那个 limiter。
    """
    global _default_limiter
    _default_limiter = limiter
    return limiter


async def run_transcode(
    cmd: list[str],
    duration: float,
    *,
    logger,
    limiter: TranscodeLimiter | None = None,
    job_name: str = "",
    executor: Executor | None = None,
    source_size: int | None = None,
) -> bool:
    """在转码槽位内运行转码命令，按源时长估算超时；超时/失败视为失败（不卡死 bot）。

    超时规则：max(600, duration * 30) 秒，绝对上限 TRANSCODE_TIMEOUT_CAP
    ——2 小时视频按旧规则能占死唯一转码槽 60 小时（审计第三批 #17）。
    duration 探不到（0）时按源文件大小放宽（批次 D #8）：假设最慢
    约 0.5 MiB/s 的等效处理速度，timeout = max(600, size/MiB * 2)，
    仍受绝对上限约束；否则大文件未知时长只有 600s 必超时。
    """
    if duration > 0:
        timeout = min(TRANSCODE_TIMEOUT_CAP, max(600, int(duration * 30)))
    elif source_size:
        timeout = min(TRANSCODE_TIMEOUT_CAP, max(600, int(source_size / (1024 * 1024) * 2)))
    else:
        timeout = 600
    run = executor or _default_executor
    lim = limiter or get_default_limiter()
    name = job_name or (Path(cmd[cmd.index("-y") + 1]).name if "-y" in cmd else "transcode")
    async with lim.slot(name, duration):
        logger(f"转码开始: {name}, 占用槽位 {lim.active_count}/{lim.max_slots}"
               + (f", 排队 {lim.waiting_count} 个" if lim.waiting_count else ""))
        rc, stderr_tail = await run(cmd, timeout)
    if rc == -1:
        logger(f"转码超时（>{timeout}s），视为失败")
        return False
    if rc != 0:
        logger(f"转码返回码 {rc}: {stderr_tail}")
        return False
    return True


async def remux_to_mp4(
    file_path: Path,
    output_dir: Path,
    *,
    logger,
    limiter: TranscodeLimiter | None = None,
) -> Path:
    """重封装到 faststart mp4（视频 -c:v copy 零重编码）。

    音频判定复用 audio_can_copy 白名单（AAC-LC ≤2 声道 copy，
    其余 Opus/HE-AAC/多声道等统一 -c:a aac -ac 2 -b:a 192k）；
    失败（返回码非 0 或产物为空）抛异常并删产物，不静默产出坏文件。
    占轻量名额（limiter 参数传轻量 limiter），不占转码槽。
    """
    out = reserve_unique_output(output_dir, file_path.stem, "_remux", ".mp4")
    probe = await probe_file(file_path)
    has_audio = bool(probe.audio_codec)
    if has_audio and audio_can_copy(probe):
        audio_args = ["-c:a", "copy"]
    elif has_audio:
        logger(f"音频 {probe.audio_codec}/{probe.audio_profile}/{probe.audio_channels}ch "
               "不可 copy，音频转 aac 立体声（视频仍 copy）")
        audio_args = audio_reencode_args(probe)
    else:
        audio_args = []
    cmd = [
        FFMPEG,
        "-nostdin",
        "-nostats",
        "-i",
        str(file_path),
        "-map",
        "0:V:0",
        *(["-map", "0:a:0?"] if has_audio else []),
        "-c:v",
        "copy",
        *audio_args,
        "-movflags",
        "+faststart",
        "-y",
        str(out),
    ]
    lim = limiter or get_default_light_limiter()
    try:
        async with lim.slot(out.name, probe.duration or 0.0):
            rc, _, stderr = await run_subprocess(
                cmd, timeout=600, stdout=asyncio.subprocess.DEVNULL
            )
    except BaseException:
        out.unlink(missing_ok=True)
        raise
    if rc != 0 or not out.exists() or out.stat().st_size == 0:
        logger(f"remux 失败(rc={rc}): {stderr.decode(errors='replace')[-300:]}")
        out.unlink(missing_ok=True)
        raise RuntimeError(f"remux to mp4 failed: {file_path}")
    return out


async def merge_av_tracks(
    video_path: Path,
    audio_path: Path,
    output_dir: Path,
    *,
    logger,
    limiter: TranscodeLimiter | None = None,
) -> Path:
    """DASH 音视频合并：视频轨 + 音频轨合成 faststart mp4。

    给 B 站登录态 DASH 用：playurl 的 DASH 流音视频是分离的（视频轨无声），
    下游转码/发送只认单文件视频，所以这里先合成一个文件再往下走。
    视频 -c:v copy；音频判定复用 audio_can_copy（AAC-LC ≤2 声道
    copy，Opus 等统一转 aac -ac 2 -b:a 192k，批次 D #17）。
    map 显式选轨：0:V:0 / 1:a:0。600 秒超时；失败抛异常并删产物。
    占轻量名额（limiter 参数传轻量 limiter），不占转码槽。
    """
    out = reserve_unique_output(output_dir, video_path.stem, "_merged", ".mp4")
    audio_probe = await probe_file(audio_path)
    if audio_can_copy(audio_probe):
        audio_args = ["-c:a", "copy"]
    else:
        logger(f"合并音频 {audio_probe.audio_codec}/{audio_probe.audio_profile}/"
               f"{audio_probe.audio_channels}ch 不可 copy，转 aac 立体声")
        audio_args = audio_reencode_args(audio_probe)
    cmd = [
        FFMPEG,
        "-nostdin",
        "-nostats",
        "-i",
        str(video_path),
        "-i",
        str(audio_path),
        "-map",
        "0:V:0",
        "-map",
        "1:a:0",
        "-c:v",
        "copy",
        *audio_args,
        "-movflags",
        "+faststart",
        "-y",
        str(out),
    ]
    lim = limiter or get_default_light_limiter()
    try:
        async with lim.slot(out.name, audio_probe.duration or 0.0):
            rc, _, stderr = await run_subprocess(
                cmd, timeout=600, stdout=asyncio.subprocess.DEVNULL
            )
    except BaseException:
        out.unlink(missing_ok=True)
        raise
    if rc != 0 or not out.exists() or out.stat().st_size == 0:
        logger(f"音视频合并失败(rc={rc}): {stderr.decode(errors='replace')[-300:]}")
        out.unlink(missing_ok=True)
        raise RuntimeError(f"merge av tracks failed: {video_path} + {audio_path}")
    return out
