"""转码执行 — 运行 ffmpeg 转码命令，并做转码槽位的并发隔离。

背景（生产实测 2026-12-10）：解析队列 worker 数 = bs.max_concurrent_downloads，
每个 worker 从解析、下载、转码到上传全程跑完一条请求。转码本身是异步子进程，
不阻塞事件循环，但会占住整个 worker；2 个长 4K 60fps HEVC→H.264 软件转码
各跑 15–20 分钟、占满 8 核时，队列里后面的消息长时间得不到任何回复。

隔离设计：
- TranscodeLimiter：进程内共享的转码槽位信号量，与解析/下载队列分开限流。
  所有 MediaProcessingUnit 实例默认共用同一个 limiter（见 get_default_limiter），
  每个实例单独建 limiter 起不到限流作用。
- 槽位数默认 2（与生产实测的并行转码数一致）；生产调用方 services/media.py
  按 max(1, max_concurrent_downloads - 1) 配，至少留 1 个 worker 不跑转码，
  保证非转码消息（解析/下载/上传/队列控制）始终有人响应。
- 进度可见性：limiter.status() 快照（槽位占用、排队数、在跑任务的文件名/
  源时长/已跑秒数）+ 开始/排队/完成日志；/queuestatus 经 ParseQueue.status()
  一并返回（见 plugins/parse/queue.py）。
- remux（-c:v copy）很快，不占转码槽位，直接跑。

executor 可注入：测试用假执行器代替真实 ffmpeg，不跑真实长转码。
"""

import asyncio
import time
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path

from utils.media_probe import FFMPEG, get_audio_codec

# 默认转码槽位数：与生产实测的并行转码数一致。
DEFAULT_TRANSCODE_SLOTS = 2

# ffmpeg 执行器：跑一条命令，返回 (退出码, stderr 尾部)。
# 默认走真实子进程；测试注入假执行器（sleep 一下即返回），不跑真实长转码。
# 超时约定返回码 -1。
Executor = Callable[[list[str], float], Awaitable[tuple[int, str]]]


async def _default_executor(cmd: list[str], timeout: float) -> tuple[int, str]:
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        _, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except TimeoutError:
        # 超时后必须杀掉子进程再返回：否则超时的 ffmpeg 会在后台继续占 CPU，
        # 直到它自己跑完（长转码可达数十分钟），且无人回收。
        # 与 utils.helpers.run_cmd 的超时处理一致：kill + wait。
        proc.kill()
        await proc.wait()
        return -1, ""
    if proc.returncode != 0:
        return proc.returncode, stderr.decode(errors="replace")[-200:]
    return 0, ""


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
        """占一个转码槽位；满了就排队等，不占解析队列 worker 之外的资源。"""
        job = TranscodeJob(name=job_name, duration=duration)
        # 有空闲槽位时 acquire() 在同一回合内完成（不让出事件循环），
        # _waiting 只在真正排队时才保持 >0，计数准确。
        self._waiting += 1
        try:
            await self._sem.acquire()
        finally:
            self._waiting -= 1
        self._active[job_name] = job
        try:
            yield job
        finally:
            self._active.pop(job_name, None)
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


def get_default_limiter(max_slots: int = DEFAULT_TRANSCODE_SLOTS) -> TranscodeLimiter:
    """进程内默认共享 limiter；首次创建时用给定的槽位数，之后忽略该参数。"""
    global _default_limiter
    if _default_limiter is None:
        _default_limiter = TranscodeLimiter(max_slots)
    return _default_limiter


def set_default_limiter(limiter: TranscodeLimiter) -> TranscodeLimiter:
    """把给定的 limiter 设为进程内默认共享 limiter（生产调用方在启动时调一次）。

    此后新建的 MediaProcessingUnit 与 transcode_status() 都用它，
    /queuestatus 看到的才是真正限流的那个 limiter。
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
) -> bool:
    """在转码槽位内运行转码命令，按源时长估算超时；超时/失败视为失败（不卡死 bot）。

    超时规则与原来一致：max(600, duration * 30) 秒。
    """
    timeout = max(600, int(duration * 30))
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


async def remux_to_mp4(file_path: Path, output_dir: Path, *, logger) -> Path:
    """重封装到 faststart mp4（视频 -c:v copy 零重编码）。

    音频为 opus/vorbis/flac 等非 mp4 常规编码时改用 -c:a aac 转码音频；
    失败（返回码非 0 或产物为空）抛异常，不静默产出坏文件。
    remux 很快，不占转码槽位。
    """
    out = output_dir / (file_path.stem + "_remux" + ".mp4")
    acodec = await get_audio_codec(file_path)
    audio_args: list[str] = []
    if acodec in {"opus", "vorbis", "flac"}:
        logger(f"音频编码 {acodec} 不兼容 mp4，音频转 aac（视频仍 copy）")
        audio_args = ["-c:a", "aac"]
    cmd = [
        FFMPEG,
        "-i",
        str(file_path),
        "-c:v",
        "copy",
        *audio_args,
        "-movflags",
        "+faststart",
        "-y",
        str(out),
    ]
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        _, stderr = await asyncio.wait_for(proc.communicate(), timeout=600)
    except TimeoutError:
        # 超时也要先杀掉 remux 子进程再往上抛：否则超时的 ffmpeg 会在后台继续占 CPU。
        # 异常本身照常往上抛（调用方行为不变），只是不留一个没人管的子进程。
        proc.kill()
        await proc.wait()
        raise
    if proc.returncode != 0 or not out.exists() or out.stat().st_size == 0:
        logger(f"remux 失败(rc={proc.returncode}): {stderr.decode(errors='replace')[-300:]}")
        raise RuntimeError(f"remux to mp4 failed: {file_path}")
    return out


async def merge_av_tracks(video_path: Path, audio_path: Path, output_dir: Path, *, logger) -> Path:
    """DASH 音视频合并：视频轨 + 音频轨 -c copy 零重编码 + faststart，输出 mp4。

    给 B 站登录态 DASH 用：playurl 的 DASH 流音视频是分离的（视频轨无声），
    下游转码/发送只认单文件视频，所以这里先合成一个文件再往下走。
    与 remux_to_mp4 同一模式：600 秒超时，超时先杀子进程再往上抛；
    失败（返回码非 0 或产物为空）抛异常，不静默产出坏文件。
    copy 合并很快，不占转码槽位。
    """
    out = output_dir / (video_path.stem + "_merged.mp4")
    cmd = [
        FFMPEG,
        "-y",
        "-i",
        str(video_path),
        "-i",
        str(audio_path),
        "-c:v",
        "copy",
        "-c:a",
        "copy",
        "-movflags",
        "+faststart",
        str(out),
    ]
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        _, stderr = await asyncio.wait_for(proc.communicate(), timeout=600)
    except TimeoutError:
        proc.kill()
        await proc.wait()
        raise
    if proc.returncode != 0 or not out.exists() or out.stat().st_size == 0:
        logger(f"音视频合并失败(rc={proc.returncode}): {stderr.decode(errors='replace')[-300:]}")
        raise RuntimeError(f"merge av tracks failed: {video_path} + {audio_path}")
    return out
