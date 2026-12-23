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


async def run_subprocess(
    cmd: Sequence[str],
    *,
    timeout: float | None = None,
    stdout: int = asyncio.subprocess.PIPE,
    stderr: int = asyncio.subprocess.PIPE,
) -> tuple[int, bytes, bytes]:
    """运行子进程并等它结束，返回 (returncode, stdout, stderr)。

    超时抛 TimeoutError；任务被取消（部署重启/队列取消）抛
    CancelledError。两种情况都先 kill + wait 回收子进程再抛——
    否则 ffmpeg 会变孤儿继续占 CPU，转码槽却已释放给下一个
    （审计第三批 #16）。wait 用 shield 包住，避免取消状态下
    回收本身又被立刻打断。
    """
    proc = await asyncio.create_subprocess_exec(*cmd, stdout=stdout, stderr=stderr)
    try:
        out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except BaseException:
        if getattr(proc, "returncode", None) is None:
            proc.kill()
            await asyncio.shield(proc.wait())
        raise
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
