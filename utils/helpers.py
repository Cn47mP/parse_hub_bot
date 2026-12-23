import asyncio
import functools
import uuid
import zipfile
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path
from typing import Any

from log import logger


class PartialSendError(Exception):
    """多批发送已成功一部分后失败：调用方不得整批重发（会重复消息）。

    sent_count 为已成功发出的条数；补发逻辑只处理剩余部分。
    """

    def __init__(self, message: str, *, sent_count: int = 0) -> None:
        super().__init__(message)
        self.sent_count = sent_count


# stderr 只留尾部：ffmpeg 挂死/刷屏时 communicate() 全量缓冲能把
# 内存吃光，调用方实际只看尾部几百字节判错（批次 D #10）。
# stdout 仍全量（ffprobe JSON 需要完整输出）。
_STDERR_TAIL_BYTES = 64 * 1024
# kill 后等子进程回收的上限：进程卡在不可中断状态时 wait 能挂死，
# 超时再 kill 一次、仍不退就放弃回收但不吊住调用方。
_KILL_WAIT_TIMEOUT = 5.0

# 后台回收任务强引用：spawn/kill 期间外层被取消时，回收转后台继续，
# 不能让子进程变孤儿，也不能让任务被 GC 掉。
_background_reap_tasks: set[asyncio.Task[Any]] = set()


def _keep_background(task: asyncio.Task[Any]) -> None:
    _background_reap_tasks.add(task)
    task.add_done_callback(_background_reap_tasks.discard)


async def _drain_stderr_tail(stream: asyncio.StreamReader) -> bytes:
    """流式排空 stderr，只保留尾部环形缓冲（防管道堵死 + 防内存爆）。"""
    tail = bytearray()
    while True:
        chunk = await stream.read(64 * 1024)
        if not chunk:
            return bytes(tail)
        tail += chunk
        if len(tail) > _STDERR_TAIL_BYTES:
            del tail[: len(tail) - _STDERR_TAIL_BYTES]


async def _kill_and_reap(proc: asyncio.subprocess.Process) -> None:
    """kill 子进程并等它回收，带超时兜底，永不挂死。

    外层取消打断等待时回收转后台继续（shield 的 wait 任务留强
    引用），取消照常上抛。
    """
    if getattr(proc, "returncode", None) is not None:
        return
    for _ in range(2):
        try:
            proc.kill()
        except (ProcessLookupError, OSError):
            return
        wait_task = asyncio.ensure_future(proc.wait())
        try:
            await asyncio.wait_for(asyncio.shield(wait_task), timeout=_KILL_WAIT_TIMEOUT)
            return
        except TimeoutError:
            continue  # 再 kill 一次
        except asyncio.CancelledError:
            _keep_background(wait_task)
            raise
    logger.warning(f"子进程 kill 后仍未回收，放弃等待: pid={getattr(proc, 'pid', '?')}")


async def run_subprocess(
    cmd: Sequence[str],
    *,
    timeout: float | None = None,
    stdout: int = asyncio.subprocess.PIPE,
    stderr: int = asyncio.subprocess.PIPE,
) -> tuple[int, bytes, bytes]:
    """运行子进程并等它结束，返回 (returncode, stdout, stderr尾部)。

    超时抛 TimeoutError；任务被取消（部署重启/队列取消）抛
    CancelledError。两种情况都先 kill + wait 回收子进程再抛——
    否则 ffmpeg 会变孤儿继续占 CPU，转码槽却已释放给下一个
    （审计第三批 #16）。批次 D #10：stderr 流式排空只留尾部
    64KB（stdout 全量，ffprobe 需要）；spawn 期间被取消不留孤儿
    （shield 创建、拿到进程后 kill 回收）；kill 后 wait 带超时
    兜底。超时/取消语义不变。
    """
    spawn_task = asyncio.ensure_future(
        asyncio.create_subprocess_exec(*cmd, stdout=stdout, stderr=stderr)
    )
    try:
        proc = await asyncio.shield(spawn_task)
    except asyncio.CancelledError:
        # spawn 已 shield、可能刚把进程拉起来：等它落地后 kill 回收，
        # 不能直接抛取消留孤儿。等待再被取消则转后台回收。
        async def _reap_spawned() -> None:
            try:
                spawned = await spawn_task
            except Exception:
                return
            await _kill_and_reap(spawned)

        reap_task = asyncio.ensure_future(_reap_spawned())
        try:
            await asyncio.shield(reap_task)
        except asyncio.CancelledError:
            _keep_background(reap_task)
            raise
        raise
    out_task = (
        asyncio.ensure_future(proc.stdout.read()) if proc.stdout is not None else None
    )
    err_task = (
        asyncio.ensure_future(_drain_stderr_tail(proc.stderr))
        if proc.stderr is not None
        else None
    )
    wait_task = asyncio.ensure_future(proc.wait())
    tasks = [t for t in (out_task, err_task, wait_task) if t is not None]
    try:
        done, pending = await asyncio.wait(tasks, timeout=timeout)
        if pending:
            raise TimeoutError(f"子进程超时 (>{timeout}s): {cmd[0] if cmd else ''}")
    except BaseException:
        # 超时/取消：kill 回收子进程，排空任务一并取消收尾再抛。
        for task in tasks:
            task.cancel()
        try:
            await _kill_and_reap(proc)
        finally:
            await asyncio.gather(*tasks, return_exceptions=True)
        raise
    out = out_task.result() if out_task is not None else b""
    err = err_task.result() if err_task is not None else b""
    return proc.returncode or 0, out or b"", err or b""


async def run_cmd(*cmd: str, timeout: float = 30) -> str:
    """运行外部命令并异步读取输出；超时返回空串，取消照常上抛。"""
    try:
        _, stdout, _ = await run_subprocess(
            list(cmd), timeout=timeout, stderr=asyncio.subprocess.DEVNULL
        )
    except TimeoutError:
        return ""
    return stdout.decode().strip()


async def gather_cancel_others[T](*coros: Awaitable[T]) -> list[T]:
    """gather 保序；任一失败/外层取消时取消其余并等它们收尾再抛。

    裸 asyncio.gather 首个异常即返回、其余任务继续跑：会与调用方的
    目录清理/重试竞态（图集一张失败其余还在转码占槽、下载还在写
    已被删的目录，审计第五批 #4）。
    """
    tasks = [asyncio.ensure_future(c) for c in coros]
    try:
        return list(await asyncio.gather(*tasks))
    except BaseException:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


def to_list[T](v: T | Sequence[T]) -> Sequence[T]:
    return v if isinstance(v, Sequence) else [v]


def pack_dir_to_zip(dir_path: str | Path, output_path: str | Path | None = None) -> Path:
    """将目录打包为 .zip，返回压缩包路径（/zip 名实相符，用户确认）。

    媒体文件本身已压缩，ZIP_DEFLATED level=1 近乎打包速度。
    """
    source_dir = Path(dir_path).resolve()
    if not source_dir.is_dir():
        raise ValueError(f"不是有效目录: {source_dir}")
    if output_path is None:
        output_path = source_dir.with_suffix(".zip")
    else:
        output_path = Path(output_path).resolve()
    with zipfile.ZipFile(output_path, "w", zipfile.ZIP_DEFLATED, compresslevel=1) as zf:
        for f in sorted(source_dir.rglob("*")):
            if f.is_file():
                zf.write(f, arcname=Path(source_dir.name) / f.relative_to(source_dir))
    return output_path


def with_request_id[T](func: Callable[..., Awaitable[T]]) -> Callable[..., Awaitable[T]]:
    @functools.wraps(func)
    async def wrapper(*args: Any, **kwargs: Any) -> T:
        request_id = str(uuid.uuid4())[:8]
        with logger.contextualize(req_id=request_id):
            return await func(*args, **kwargs)

    return wrapper


def mask_secret(value: str, stars: int = 6) -> str:
    """打码展示凭据：短值全打码，长值只露前后几位且露出的不到一半。

    旧实现 len//3 取前后，2 位值会原样露出（"ab" -> "******ab"）。
    """
    if not value:
        return ""
    if len(value) <= 8:
        return "*" * stars
    c = min(4, max(1, (len(value) - 8) // 4))
    return f"{value[:c]}{'*' * stars}{value[-c:]}"


def sniff_media_format(head: bytes) -> str | None:
    """按文件头 magic 嗅探媒体格式，返回扩展名式格式名，未知返回 None。

    批次 D #14 共用：image_download 以嗅探为准定扩展名、判 200
    HTML/JSON 错误页；media/pipeline 的 ≤1KB 非媒体判定靠它区分
    合法小文件（小 mp3/小图）与错误响应。只看 magic 不解码，
    内容完整性由 PIL/ffprobe 在各自路径校验。
    """
    if len(head) < 4:
        # 太短连 magic 都凑不齐：合法媒体没有这么小的，判未知
        return None
    if head.startswith(b"\xff\xd8\xff"):
        return "jpg"
    if head.startswith(b"\x89PNG\r\n\x1a\n"):
        return "png"
    if head.startswith((b"GIF87a", b"GIF89a")):
        return "gif"
    if head[:4] == b"RIFF" and len(head) >= 12:
        kind = head[8:12]
        if kind == b"WEBP":
            return "webp"
        if kind == b"WAVE":
            return "wav"
        if kind == b"AVI ":
            return "avi"
    if head.startswith(b"BM") and len(head) >= 14 and head[6:10] == b"\x00\x00\x00\x00":
        return "bmp"
    if head.startswith((b"II*\x00", b"MM\x00*")):
        return "tiff"
    if len(head) >= 12 and head[4:8] == b"ftyp":
        brand = head[8:12].decode("ascii", errors="ignore").strip().lower()
        if brand in {"heic", "heix", "hevc", "hevx", "mif1", "msf1", "heim", "heis"}:
            return "heic"
        if brand in {"avif", "avis"}:
            return "avif"
        if brand in {"m4a", "m4b", "m4p"}:
            return "m4a"
        if brand == "qt":
            return "mov"
        # isom/iso2/mp41/mp42/avc1/dash/3gp 等一律 mp4 系
        return "mp4"
    if head.startswith(b"\x1a\x45\xdf\xa3"):
        return "webm" if b"webm" in head[:1024] else "mkv"
    if head.startswith(b"ID3"):
        return "mp3"
    if head[0] == 0xFF and (head[1] & 0xE0) == 0xE0:
        # MPEG 音频帧同步：layer 位不能为 0（保留值）
        if (head[1] >> 1) & 0x03:
            return "mp3"
        # ADTS AAC：layer 位恒 0
        return "aac"
    if head.startswith(b"fLaC"):
        return "flac"
    if head.startswith(b"OggS"):
        return "ogg"
    if head.startswith(b"#!AMR"):
        return "amr"
    if head.startswith(b"FLV"):
        return "flv"
    if head.startswith(b"\x30\x26\xb2\x75\x8e\x66\xcf\x11"):
        return "wmv"
    if head.startswith(b"%PDF"):
        return "pdf"
    stripped = head.lstrip()[:1024].lower()
    if stripped.startswith(b"<svg") or (stripped.startswith(b"<?xml") and b"<svg" in stripped):
        return "svg"
    return None
