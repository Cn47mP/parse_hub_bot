"""图片处理 — GIF 直通 / 转 JPG / 超限填充 / 长图切割 / 超大图 downscale。

从 utils/media_processing_unit.py 纯搬移而来，行为不变。
"""

import asyncio
import math
import os
import time
from collections.abc import Callable
from pathlib import Path

from haishoku.haishoku import Haishoku
from PIL import Image, ImageOps
from PIL.Image import Resampling

from utils.helpers import run_cmd
from utils.media_probe import FFMPEG, FFPROBE
from utils.media_types import MediaProcessResult


class ImageProcessor:
    """图片处理器：无状态之外的配置（输出目录/切分参数/日志）由构造时传入。"""

    def __init__(
        self,
        output_dir: Path,
        *,
        segment_height: int = 1400,
        medium_threshold: int = 2,
        overlap: int = 100,
        logger: Callable = print,
    ) -> None:
        self.output_dir = output_dir
        self.segment_height = segment_height
        self.medium_threshold = medium_threshold
        self.overlap = overlap
        self.logger = logger

    async def process_image(self, file_path: Path) -> MediaProcessResult:
        image_format, is_broken, image_mode, size = await self._detect_image_format(file_path)
        if image_format == "GIF":
            self.logger("图片为 GIF 格式，无需处理")
            return MediaProcessResult(output_paths=[file_path])
        needs_convert = image_format not in {"PNG", "JPEG"}
        needs_rgb = image_mode == "RGBA"
        source = file_path
        intermediates: list[Path] = []  # 统一收集中间文件

        try:
            if (
                (needs_convert or needs_rgb)
                and not is_broken
                and image_mode in {"RGB", "RGBA", "L", "LA"}
                and self._needs_adapt(*size)
            ):
                # 填充/切割直接在原图上做（产物本就是 PNG），
                # 不先转 JPG 再编码一遍（第六批：大图二次编码）。
                if result := await asyncio.to_thread(self._adapt_image, source):
                    return result
            if needs_convert or is_broken or needs_rgb:
                self.logger(f"图片需转换: format={image_format}, mode={image_mode}, broken={is_broken}")
                # 需转换且长边超限、比例正常：转换+缩放一次编码到位，
                # 不再转 JPG 后 downscale 二次编码。
                max_side = 2560 if (not is_broken and max(size, default=0) > 2560) else None
                source = await self._img2jpg(file_path, max_side=max_side)
                intermediates.append(source)
                if max_side is not None:
                    if result := await asyncio.to_thread(self._adapt_image, source):
                        return result
                    intermediates = [p for p in intermediates if p != source]
                    return MediaProcessResult(output_paths=[source])

            if result := await asyncio.to_thread(self._adapt_image, source):
                return result

            # _adapt_image 无需处理，尝试 downscale
            if downscaled := await asyncio.to_thread(self._downscale_image, source):
                intermediates.append(downscaled)
                source = downscaled

            intermediates = [p for p in intermediates if p != source]
            return MediaProcessResult(output_paths=[source])
        finally:
            for p in intermediates:
                if p.exists():
                    self.logger(f"删除中间文件: {p}")
                    os.remove(p)

    @staticmethod
    def _needs_adapt(w: int, h: int) -> bool:
        """与 _adapt_image 同判据：比例超限需填充/切割。"""
        if not w or not h:
            return False
        if w >= h:
            return w / h > 20
        hw = h / w
        return hw > 5 and not (w < 200 and hw < 20)

    @staticmethod
    async def _detect_image_format(file_path: Path) -> tuple[str, bool, str, tuple[int, int]]:
        try:
            with Image.open(file_path) as img:
                return (img.format or "").upper(), False, img.mode, img.size
        except OSError:
            return await _probe_image_format(file_path), True, "", (0, 0)

    def _adapt_image(self, file_path: Path) -> MediaProcessResult | None:
        """分析图片尺寸并做填充 / 切割，返回 None 表示无需处理"""
        with Image.open(file_path) as img:
            w, h = img.width, img.height

        wh_ratio = w / h
        hw_ratio = h / w
        self.logger(f"图片尺寸: {w}x{h}, wh_ratio={wh_ratio:.2f}, hw_ratio={hw_ratio:.2f}")

        if w >= h:
            # 横图
            if wh_ratio <= 20:
                self.logger("横图比例正常，跳过处理")
                return None
            self.logger("横图比例超限，需要填充")
            padding = self._calc_padding_horizontal(w, h)
            with Image.open(file_path) as img:
                return self._pad_image(file_path, img, padding)
        else:
            # 竖图
            if hw_ratio <= 5 or (w < 200 and hw_ratio < 20):
                self.logger("竖图比例正常，跳过处理")
                return None
            if w < 200 and hw_ratio > 20:
                self.logger("窄竖图比例超限，需要填充")
                padding = self._calc_padding_vertical(w, h)
                with Image.open(file_path) as img:
                    return self._pad_image(file_path, img, padding)
            # 长图切割
            segments = h // self.segment_height
            seg_h = h // 2 if segments < self.medium_threshold else self.segment_height
            self.logger(f"长图切割: segments={segments}, seg_h={seg_h}")
            return self._split_image(file_path, seg_h)

    def _img2jpg_sync(self, file_path: Path, output: Path, max_side: int | None = None) -> None:
        with Image.open(file_path) as pil_img:
            img = pil_img.convert("RGB") if pil_img.mode != "RGB" else pil_img
            if max_side is not None and max(img.size) > max_side:
                scale = max_side / max(img.size)
                img = img.resize(
                    (int(img.width * scale), int(img.height * scale)), Resampling.LANCZOS
                )
            # 最高质量（§15.12）：默认 75 会自降质，用户要求 100。
            img.save(output, format="JPEG", quality=100)

    async def _img2jpg(self, file_path: Path, *, max_side: int | None = None) -> Path:
        output = self.output_dir / file_path.with_suffix(".jpg").name
        try:
            # PIL 解码+quality=100 编码是 CPU 活，放线程池不堵事件循环
            await asyncio.to_thread(self._img2jpg_sync, file_path, output, max_side)
        except OSError as e:
            self.logger(f"Pillow 转换失败，尝试 ffmpeg: {e}")
            await run_cmd(
                FFMPEG,
                "-v",
                "error",
                "-i",
                str(file_path),
                "-frames:v",
                "1",
                "-q:v",
                "1",
                "-y",
                str(output),
                timeout=60,
            )
            if not output.exists() or output.stat().st_size == 0:
                raise
        self.logger(f"图片转换完成: {output}")
        return output

    def _downscale_image(self, file_path: Path, max_side: int = 2560) -> Path | None:
        """若图片任一边超过 max_side，等比缩放至长边为 max_side，返回新文件路径；无需缩放返回 None"""
        with Image.open(file_path) as img:
            w, h = img.size
            if max(w, h) <= max_side:
                return None
            scale = max_side / max(w, h)
            new_w, new_h = int(w * scale), int(h * scale)
            self.logger(f"图片长边超限({max(w, h)}px > {max_side}px)，缩放: {w}x{h} -> {new_w}x{new_h}")
            resized = img.resize((new_w, new_h), Resampling.LANCZOS)
            ext = file_path.suffix
            out_path = self.output_dir / f"{file_path.stem}_downscaled{ext}"
            # JPEG 最高质量 100（§15.12）；PNG 无损不需质量参数。
            if ext.lower() in {".jpg", ".jpeg"}:
                resized.convert("RGB").save(out_path, format="JPEG", quality=100)
            else:
                resized.save(out_path)
        return out_path

    # -- 图片辅助 --------------------------------------------------------- #

    @staticmethod
    def _calc_padding_horizontal(w: int, h: int) -> tuple[int, int, int, int]:
        h_padding = w // 20 - h // 2
        return 0, h_padding, 0, h_padding

    @staticmethod
    def _calc_padding_vertical(w: int, h: int) -> tuple[int, int, int, int]:
        w_padding = h // 20 - w // 2
        return w_padding, 0, w_padding, 0

    @staticmethod
    def _get_dominant_color(file_path: Path) -> tuple[int, ...]:
        haishoku = Haishoku.loadHaishoku(str(file_path))
        return tuple(int(v * 0.8) for v in haishoku.palette[0][1])

    def _pad_image(
        self,
        file_path: Path,
        img: Image.Image,
        padding: tuple[int, int, int, int],
    ) -> MediaProcessResult:
        fill_color = self._get_dominant_color(file_path)
        padded = ImageOps.expand(img, padding, fill=fill_color)
        out_path = self.output_dir / f"padded_{time.time_ns()}.png"
        padded.save(out_path)
        self.logger(f"填充完成: padding={padding}, color={fill_color}, output={out_path}")
        return MediaProcessResult(output_paths=[out_path])

    def _split_image(self, file_path: Path, segment_height: int) -> MediaProcessResult:
        temp_dir = self.output_dir / f"split_{time.time_ns()}"
        temp_dir.mkdir(parents=True, exist_ok=True)
        segments = self._do_split(file_path, temp_dir, segment_height)
        self.logger(f"图片切割完成: {len(segments)} 段, output_dir={temp_dir}")
        return MediaProcessResult(output_paths=segments, temp_dir=temp_dir)

    def _do_split(
        self,
        input_path: Path,
        output_dir: Path,
        segment_height: int,
    ) -> list[Path]:
        with Image.open(input_path) as img:
            width, height = img.size
            num_segments = math.ceil(height / segment_height)
            self.logger(f"切割参数: size={width}x{height}, segment_h={segment_height}, num={num_segments}")
            result: list[Path] = []
            for i in range(num_segments):
                top = i * segment_height - (self.overlap if i != 0 else 0)
                bottom = min((i + 1) * segment_height, height)
                segment = img.crop((0, top, width, bottom))
                out_path = output_dir / f"segment_{i + 1:03d}.png"
                segment.save(out_path)
                result.append(out_path)
        return result


async def _probe_image_format(file_path: Path) -> str:
    codec = await run_cmd(
        FFPROBE,
        "-v",
        "error",
        "-select_streams",
        "v:0",
        "-show_entries",
        "stream=codec_name",
        "-of",
        "default=noprint_wrappers=1:nokey=1",
        str(file_path),
    )
    return {"mjpeg": "JPEG", "jpeg": "JPEG", "png": "PNG", "webp": "WEBP"}.get(
        codec.strip().lower(), codec.strip().upper()
    )
