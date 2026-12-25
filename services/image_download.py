"""小红书图片并行下载 + 单图重试。

上游下载器多文件全有全无：任一文件失败整批陪葬。小红书 CDN
并行下载会随机连接重置（2026-12-18 实测 15 图 4 并发必挂、
串行全过），串行又慢。这里并行 4 路、单图失败只重试该图，
整批不再陪葬。

批次 D #4/#14：单图按状态码分类（403/404/410/超限/非图片
内容不重试，429/5xx/网络重试并尊重 Retry-After）；退避期间
释放信号量（信号量只包单次 attempt）；单图尝试 4→3 次——
整批外层还有 pipeline 下载步 retries=2 与队列 1/5/15min，
最坏单图 3×3=9 次/队列轮，不再三层放大到离谱。下载后
magic/PIL 校验内容、扩展名以嗅探为准，200 HTML/JSON 错误页
判失败不重试；name/ext 清洗防路径穿越；每 chunk flush 让
下载看门狗能看见落盘进展，并可选接 progress 回调。
确定性失败（404/410/超限/非媒体内容）标永久失败，队列不再
自动重试；403 不标（签名过期时队列重解析可能拿到新签名）。
"""

from __future__ import annotations

import asyncio
import re
import shutil
import uuid
from collections.abc import Awaitable, Callable
from pathlib import Path

import httpx
from parsehub import DownloadResult
from parsehub.types import ImageFile, ImageRef
from PIL import Image

from utils.helpers import gather_cancel_others, sniff_media_format
from utils.retry import http_status_code, is_retryable_error, retry_async
from utils.url_safety import stream_public_get

_HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

# 单图大小上限：微信原图 30MB 级已是大的，100MB 以上必是异常响应
# （审计第三批 #21：整图入内存 + 无上限）。
MAX_IMAGE_BYTES = 100 * 1024 * 1024

# 单图尝试次数（批次 D #4，见模块 docstring 的放大账）
IMAGE_ATTEMPTS = 3

_ALLOWED_EXTS = {"jpg", "jpeg", "png", "webp", "gif", "bmp", "tiff", "heic", "heif", "avif"}
# 嗅探格式 -> 落盘扩展名（jpeg 统一 jpg，heif 归 heic）
_SNIFF_TO_EXT = {"jpeg": "jpg", "heif": "heic"}
_IMAGE_FORMATS = {"jpg", "png", "webp", "gif", "bmp", "tiff", "heic", "avif"}
# PIL 无 heic/avif 解码器时靠 magic 放行（bot 进程注册了
# pillow_heif 时 PIL 能验，验不过也不误杀这类格式）
_PIL_OPTIONAL_FORMATS = {"heic", "avif"}

ProgressCallback = Callable[[int, int, str], Awaitable[None]]

_background_cleanup: set[asyncio.Task[None]] = set()


class _DeterministicImageError(ValueError):
    """确定性图片失败：不重试；permanent 时同时标队列永久失败。"""

    non_retryable = True

    def __init__(self, message: str, *, permanent: bool = True):
        super().__init__(message)
        self.permanent_failure = permanent


def _safe_name(name: str) -> str:
    """清洗作品名作文件/目录名：去路径分隔与穿越、保留中文等词字符。"""
    cleaned = re.sub(r"[^\w.-]+", "_", Path(str(name)).name, flags=re.UNICODE)
    cleaned = cleaned.strip("._-") or "album"
    return cleaned[:80]


def _safe_ext(ext: str | None) -> str:
    cleaned = re.sub(r"[^a-z0-9]", "", (ext or "").lower().lstrip("."))
    return cleaned if cleaned in _ALLOWED_EXTS else "jpg"


def _verify_image(path: Path, sniffed: str) -> tuple[int, int] | None:
    """PIL 校验图片内容，返回 (宽, 高)；校验失败返回 None。

    heic/avif 在 PIL 无解码器时返回 (0, 0) 靠 magic 放行。
    """
    try:
        with Image.open(path) as img:
            size = img.size
            img.verify()
        return size
    except Exception:
        return (0, 0) if sniffed in _PIL_OPTIONAL_FORMATS else None


async def download_images_parallel(
    refs: list[ImageRef],
    download_dir: Path,
    name: str,
    proxy: str | None = None,
    concurrency: int = 4,
    progress_cb: ProgressCallback | None = None,
    allow_missing: bool = False,
) -> DownloadResult:
    safe_name = _safe_name(name)
    # 目录名带唯一后缀：同名作品并发时旧 exists 检查+mkdir 非原子，
    # 两个任务会共用同一目录互相覆盖/被对方清理（审计第五批 #5）。
    while True:
        output_dir = download_dir / f"{safe_name}_{uuid.uuid4().hex[:8]}"
        try:
            output_dir.mkdir(parents=True, exist_ok=False)
            break
        except FileExistsError:
            continue

    semaphore = asyncio.Semaphore(concurrency)
    results: list[ImageFile | None] = [None] * len(refs)
    # 进度计数（单事件循环内增减原子）：累计字节单调增长供看门狗
    # 算速率，完成张数供计数回调。
    progress_state = {"bytes": 0, "done": 0}

    async def report_progress(current: int, total: int, unit: str) -> None:
        if progress_cb is None:
            return
        try:
            await progress_cb(current, total, unit)
        except Exception:
            pass  # 进度上报失败不能拖死下载本身

    async with httpx.AsyncClient(
        proxy=proxy, timeout=60, follow_redirects=False, headers=_HEADERS
    ) as client:

        async def one(i: int, ref: ImageRef) -> None:
            ext = _safe_ext(ref.ext)
            path = output_dir / f"{i + 1:03d}_{safe_name}.{ext}"

            async def attempt_once() -> None:
                # 流式落盘 + 上限：不整图进内存，超限立即断开
                size = 0
                head = b""
                async with stream_public_get(client, ref.url) as resp:
                    resp.raise_for_status()
                    declared = (getattr(resp, "headers", None) or {}).get("content-length")
                    if declared and declared.isdigit() and int(declared) > MAX_IMAGE_BYTES:
                        raise _DeterministicImageError(
                            f"图片超过大小上限 {MAX_IMAGE_BYTES} 字节"
                        )
                    with path.open("wb") as f:
                        async for chunk in resp.aiter_bytes(256 * 1024):
                            size += len(chunk)
                            if size > MAX_IMAGE_BYTES:
                                raise _DeterministicImageError(
                                    f"图片超过大小上限 {MAX_IMAGE_BYTES} 字节"
                                )
                            if len(head) < 1024:
                                head += chunk[: 1024 - len(head)]
                            f.write(chunk)
                            # 每 chunk flush：不 flush 时数据滞留在
                            # Python 缓冲，看门狗看不见落盘进展误判挂死
                            f.flush()
                            progress_state["bytes"] += len(chunk)
                            await report_progress(progress_state["bytes"], 0, "bytes")
                if size == 0:
                    raise ValueError("空响应")
                sniffed = sniff_media_format(head)
                if sniffed not in _IMAGE_FORMATS:
                    # 200 HTML/JSON 错误页等：内容不是图片，重下同一
                    # URL 还是同一份，确定性失败标永久。
                    raise _DeterministicImageError(
                        f"非图片内容（嗅探={sniffed or '未知'}）: 第 {i + 1} 张图"
                    )
                verified = await asyncio.to_thread(_verify_image, path, sniffed)
                if verified is None:
                    # magic 是图片但 PIL 验不过：多半截断/损坏，
                    # 可重试（与非图片内容的确定性失败区分）。
                    raise ValueError(f"图片内容损坏（PIL 校验失败）: 第 {i + 1} 张图")
                # 扩展名以嗅探为准：webp 内容的 .jpg 改 .webp 等，
                # 否则发送层按扩展名判类型会报错。
                real_ext = _SNIFF_TO_EXT.get(sniffed, sniffed)
                final_path = path
                if real_ext != ext and not (real_ext == "jpg" and ext == "jpeg"):
                    final_path = path.with_suffix(f".{real_ext}")
                    await asyncio.to_thread(path.replace, final_path)
                width, height = verified
                results[i] = ImageFile(
                    path=final_path,
                    width=ref.width or width,
                    height=ref.height or height,
                )
                progress_state["done"] += 1
                await report_progress(progress_state["done"], len(refs), "count")

            async def attempt() -> None:
                # 信号量只包单次 attempt：退避等待期间释放名额，
                # 不让一张图退避堵住其余图片（批次 D #4）。
                async with semaphore:
                    await attempt_once()

            try:
                await retry_async(
                    attempt,
                    attempts=IMAGE_ATTEMPTS,
                    delay=(1.0, 2.0),
                    jitter=0.5,
                    retryable=is_retryable_error,
                )
            except Exception as e:
                status = http_status_code(e)
                permanent = (
                    status in (404, 410)
                    or getattr(e, "permanent_failure", False)
                )
                if permanent and not allow_missing:
                    from services.parser import mark_permanent_failure

                    mark_permanent_failure()
                wrapped = RuntimeError(f"第 {i + 1} 张图下载失败: {e}")
                # 分类信息透传给 pipeline._step：确定性失败整批
                # 不再步内重试；可重试的靠异常链找回状态码/Retry-After。
                if not is_retryable_error(e):
                    wrapped.non_retryable = True  # type: ignore[attr-defined]
                if permanent:
                    wrapped.permanent_failure = True  # type: ignore[attr-defined]
                raise wrapped from e

        if allow_missing:
            # 缺图发送（C2/C10）：单图失败不陪葬整批，收集缺失下标
            # 交上层先发已有、队列重试补全；全部失败才抛。
            outcomes = await asyncio.gather(
                *(one(i, ref) for i, ref in enumerate(refs)), return_exceptions=True
            )
            missing = [i for i, r in enumerate(results) if r is None]
            if len(missing) == len(refs):
                first_error = next((o for o in outcomes if isinstance(o, BaseException)), None)
                await asyncio.to_thread(shutil.rmtree, output_dir, ignore_errors=True)
                raise RuntimeError(f"全部图片下载失败: {first_error}") from first_error
            result = DownloadResult([r for r in results if r is not None], output_dir)
            result.missing_indices = missing  # type: ignore[attr-defined]
            return result
        try:
            await gather_cancel_others(*(one(i, ref) for i, ref in enumerate(refs)))
        except BaseException:
            # 大目录删除放线程池；被取消时删除转后台不留残留竞态
            cleanup = asyncio.ensure_future(
                asyncio.to_thread(shutil.rmtree, output_dir, ignore_errors=True)
            )
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                _background_cleanup.add(cleanup)
                cleanup.add_done_callback(_background_cleanup.discard)
                raise
            raise

    return DownloadResult([r for r in results if r is not None], output_dir)
