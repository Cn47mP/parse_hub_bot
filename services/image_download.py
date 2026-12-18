"""小红书图片并行下载 + 单图重试。

上游下载器多文件全有全无：任一文件失败整批陪葬。小红书 CDN
并行下载会随机连接重置（2026-12-18 实测 15 图 4 并发必挂、
串行全过），串行又慢。这里并行 4 路、单图失败只重试该图
（最多 4 次，退避），整批不再陪葬。
"""

from __future__ import annotations

import asyncio
import shutil
from pathlib import Path

import httpx
from parsehub import DownloadResult
from parsehub.types import ImageFile, ImageRef

_HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

# 单图大小上限：微信原图 30MB 级已是大的，100MB 以上必是异常响应
# （审计第三批 #21：整图入内存 + 无上限）。
MAX_IMAGE_BYTES = 100 * 1024 * 1024


async def download_images_parallel(
    refs: list[ImageRef],
    download_dir: Path,
    name: str,
    proxy: str | None = None,
    concurrency: int = 4,
) -> DownloadResult:
    output_dir = download_dir / name
    counter = 2
    while output_dir.exists():
        output_dir = download_dir / f"{name}_{counter}"
        counter += 1
    output_dir.mkdir(parents=True, exist_ok=True)

    semaphore = asyncio.Semaphore(concurrency)
    results: list[ImageFile | None] = [None] * len(refs)

    async with httpx.AsyncClient(
        proxy=proxy, timeout=60, follow_redirects=True, headers=_HEADERS
    ) as client:

        async def one(i: int, ref: ImageRef) -> None:
            ext = ref.ext or "jpg"
            path = output_dir / f"{i + 1:03d}_{name}.{ext}"
            last_error: Exception | None = None
            async with semaphore:
                for attempt in range(4):
                    try:
                        # 流式落盘 + 上限：不整图进内存，超限立即断开
                        size = 0
                        async with client.stream("GET", ref.url) as resp:
                            resp.raise_for_status()
                            with path.open("wb") as f:
                                async for chunk in resp.aiter_bytes(256 * 1024):
                                    size += len(chunk)
                                    if size > MAX_IMAGE_BYTES:
                                        raise ValueError(f"图片超过大小上限 {MAX_IMAGE_BYTES} 字节")
                                    f.write(chunk)
                        if size == 0:
                            raise ValueError("空响应")
                        results[i] = ImageFile(path=path, width=ref.width, height=ref.height)
                        return
                    except Exception as e:  # CDN 连接重置等瞬时错误，单图重试
                        last_error = e
                        await asyncio.sleep(1 + attempt)
            raise RuntimeError(f"第 {i + 1} 张图下载失败: {last_error}")

        try:
            await asyncio.gather(*(one(i, ref) for i, ref in enumerate(refs)))
        except BaseException:
            shutil.rmtree(output_dir, ignore_errors=True)
            raise

    return DownloadResult([r for r in results if r is not None], output_dir)
