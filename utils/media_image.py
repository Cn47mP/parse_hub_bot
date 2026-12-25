"""图片处理 — GIF 直通 / 动图转 GIF / 转 JPG / 超限填充 / 长图切割 / 超大图 downscale。

从 utils/media_processing_unit.py 纯搬移而来。

批次 D #11/#15 要点：
- detect 做 load 校验（截断图判 broken）、捕获 DecompressionBomb
  等全部异常、返回 animated 信息；动图 WebP/APNG 转 GIF 保动画，
  GIF 直通；
- EXIF transpose 入口统一：detect 的 size/mode 按转置后，
  adapt/downscale/pad/split/img2jpg 都先转置；
- CMYK/P/LA/RGBA 等转 RGB，透明合白底；
- pad/split 产物 >10MB 转 JPG 100，仍超则缩放；
- 主色失败/palette 空回退固定色，fill 前先转 RGB；
- 像素上限防 bomb，JPEG 用 draft 降采样解码；
- 填充公式 pad_each=ceil((ceil(w/20)-h)/2)，比例 <=20 不过量填充；
- 产物唯一命名防同 stem 碰撞。
"""

import asyncio
import math
import os
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from haishoku.haishoku import Haishoku
from PIL import Image, ImageOps, ImageSequence
from PIL.Image import Resampling

from utils.helpers import run_subprocess
from utils.media_probe import FFMPEG, FFPROBE
from utils.media_transcode_runner import reserve_unique_output
from utils.media_types import MediaProcessResult

# 像素上限：超过视为 decompression bomb 风险（2 亿像素约 800MB 解码内存）。
# 合法大图靠 draft 降采样（JPEG）或 downscale 路径处理，不全尺寸硬解。
MAX_IMAGE_PIXELS = 200_000_000
# Telegram 照片上限 10MB：pad/split 的 PNG 产物超限转 JPG/缩放。
TG_PHOTO_MAX_BYTES = 10 * 1000 * 1000
# 主色提取失败时的固定回退色（白底，与透明合白底一致）。
_FALLBACK_FILL = (255, 255, 255)


@dataclass
class ImageInfo:
    format: str = ""
    broken: bool = False
    mode: str = ""
    size: tuple[int, int] = (0, 0)  # EXIF 转置后的尺寸
    animated: bool = False


def _to_rgb(img: Image.Image) -> Image.Image:
    """任意 mode 转 RGB：透明（RGBA/LA/P 带透明）合白底，其余直接 convert。"""
    if img.mode == "RGB":
        return img
    if img.mode in {"RGBA", "LA"} or (img.mode == "P" and "transparency" in img.info):
        rgba = img.convert("RGBA")
        background = Image.new("RGB", rgba.size, (255, 255, 255))
        background.paste(rgba, mask=rgba.split()[3])
        return background
    return img.convert("RGB")


def _open_transposed(file_path: Path, draft_size: tuple[int, int] | None = None) -> Image.Image:
    """打开图片并做 EXIF 转置，返回已 load 的独立 Image（调用方负责 close）。

    draft_size 给定时先 draft 降采样解码（JPEG 有效）；像素超上限
    且无法 draft 时抛 DecompressionBombError，不硬解 bomb。
    """
    img = Image.open(file_path)
    try:
        width, height = img.size
        if draft_size is not None:
            img.draft("RGB", draft_size)
        elif width * height > MAX_IMAGE_PIXELS:
            raise Image.DecompressionBombError(
                f"图片像素超上限: {width}x{height} > {MAX_IMAGE_PIXELS}"
            )
        transposed = ImageOps.exif_transpose(img)
        transposed.load()
        if transposed is not img:
            img.close()
        return transposed
    except BaseException:
        img.close()
        raise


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
        info = await self._detect_image_info(file_path)
        image_format, is_broken, image_mode, size = info.format, info.broken, info.mode, info.size
        if image_format == "GIF" and not is_broken:
            self.logger("图片为 GIF 格式，无需处理")
            return MediaProcessResult(output_paths=[file_path])
        if info.animated and not is_broken:
            # 动图 WebP/APNG 等转 GIF 保动画（转 JPG 会只剩首帧）。
            self.logger(f"动图 {image_format} 转 GIF 保动画: {file_path.name}")
            gif = await asyncio.to_thread(self._convert_animated_to_gif, file_path)
            return MediaProcessResult(output_paths=[gif])
        needs_convert = image_format not in {"PNG", "JPEG"}
        # CMYK/P/LA/RGBA 等 Telegram 照片不认或会变色，统一转 RGB JPG。
        needs_rgb = image_mode not in {"RGB", "L", ""}
        source = file_path
        intermediates: list[Path] = []  # 统一收集中间文件

        try:
            if (needs_convert or needs_rgb) and not is_broken and self._needs_adapt(*size):
                # 填充/切割直接在原图上做（产物本就是 PNG/JPG），
                # 不先转 JPG 再编码一遍（第六批：大图二次编码）。
                # adapt 内部统一 EXIF 转置 + 转 RGB。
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

            # 普通大图超 TG 照片 10MB 上限也走 _save_photo 转 JPG/缩放，
            # 不降级 document（C11）
            try:
                if source.stat().st_size > TG_PHOTO_MAX_BYTES:
                    def _load_copy() -> Image.Image:
                        with _open_transposed(source) as img:
                            return img.copy()

                    loaded = await asyncio.to_thread(_load_copy)
                    saved = await asyncio.to_thread(
                        self._save_photo,
                        loaded,
                        self.output_dir / f"photo_{uuid.uuid4().hex[:8]}.png",
                    )
                    intermediates = [p for p in intermediates if p != saved]
                    return MediaProcessResult(output_paths=[saved])
            except OSError:
                pass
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
    async def _detect_image_info(file_path: Path) -> ImageInfo:
        """探测图片格式/mode/转置后尺寸/是否动图；截断/bomb 判 broken。

        Image.open 只读头，截断文件要 load 才暴露；draft 小图 load
        校验完整性又不全尺寸解码。捕获全部 Exception（含
        DecompressionBombError、SyntaxError 等 PIL 异常），不只 OSError。
        """
        try:
            with Image.open(file_path) as img:
                image_format = (img.format or "").upper()
                width, height = img.size
                if width * height > MAX_IMAGE_PIXELS and image_format != "JPEG":
                    raise Image.DecompressionBombError(
                        f"图片像素超上限: {width}x{height} > {MAX_IMAGE_PIXELS}"
                    )
                animated = bool(getattr(img, "is_animated", False)) or (
                    getattr(img, "n_frames", 1) or 1
                ) > 1
                mode = img.mode
                # EXIF 转置后尺寸：orientation 5-8 交换宽高。
                # （不能用 draft 后 transposed.size，那是降采样尺寸。）
                try:
                    orientation = img.getexif().get(274, 1)
                except Exception:
                    orientation = 1
                size = (height, width) if orientation in {5, 6, 7, 8} else (width, height)
                # draft 降采样后 load：截断在尾部的数据仍会报错。
                img.draft("RGB", (512, 512))
                transposed = ImageOps.exif_transpose(img)
                transposed.load()
                return ImageInfo(
                    format=image_format,
                    broken=False,
                    mode=mode,
                    size=size,
                    animated=animated,
                )
        except Exception:
            return ImageInfo(format=await _probe_image_format(file_path), broken=True)

    @staticmethod
    async def _detect_image_format(file_path: Path) -> tuple[str, bool, str, tuple[int, int]]:
        info = await ImageProcessor._detect_image_info(file_path)
        return info.format, info.broken, info.mode, info.size

    def _convert_animated_to_gif(self, file_path: Path) -> Path:
        """动图 WebP/APNG 转 GIF（save_all 保全部帧与帧时长）。"""
        out = reserve_unique_output(self.output_dir, file_path.stem, "_anim", ".gif")
        frames: list[Image.Image] = []
        durations: list[int] = []
        with Image.open(file_path) as img:
            loop = int(img.info.get("loop", 0) or 0)
            # 动图帧数/尺寸上限防爆内存（C11）：>300 帧截断采样，长边>1280 缩放
            total_frames = getattr(img, "n_frames", 1) or 1
            step = max(1, total_frames // 300)
            for idx, frame in enumerate(ImageSequence.Iterator(img)):
                if idx % step:
                    continue
                # 每帧独立拷贝 + EXIF 转置 + 转 RGBA（GIF 透明靠 palette，
                # RGBA 交 PIL 量化处理）。
                copied = ImageOps.exif_transpose(frame.copy())
                if max(copied.size) > 1280:
                    copied.thumbnail((1280, 1280), Resampling.LANCZOS)
                frames.append(copied.convert("RGBA"))
                durations.append(int(frame.info.get("duration", img.info.get("duration", 100)) or 100))
        if not frames:
            out.unlink(missing_ok=True)
            raise ValueError(f"动图无帧: {file_path}")
        frames[0].save(
            out,
            format="GIF",
            save_all=True,
            append_images=frames[1:],
            duration=durations,
            loop=loop,
        )
        self.logger(f"动图转 GIF 完成: {len(frames)} 帧 -> {out}")
        return out

    def _adapt_image(self, file_path: Path) -> MediaProcessResult | None:
        """分析图片尺寸并做填充 / 切割，返回 None 表示无需处理"""
        with _open_transposed(file_path) as img:
            rgb = _to_rgb(img)
            w, h = rgb.size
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
                return self._pad_image(file_path, rgb, padding)
            # 竖图
            if hw_ratio <= 5 or (w < 200 and hw_ratio < 20):
                self.logger("竖图比例正常，跳过处理")
                return None
            if w < 200 and hw_ratio > 20:
                self.logger("窄竖图比例超限，需要填充")
                padding = self._calc_padding_vertical(w, h)
                return self._pad_image(file_path, rgb, padding)
            # 长图切割
            segments = h // self.segment_height
            seg_h = h // 2 if segments < self.medium_threshold else self.segment_height
            self.logger(f"长图切割: segments={segments}, seg_h={seg_h}")
            return self._split_image(file_path, seg_h, img=rgb)

    def _img2jpg_sync(self, file_path: Path, output: Path, max_side: int | None = None) -> None:
        draft = (max_side, max_side) if max_side is not None else None
        with _open_transposed(file_path, draft_size=draft) as pil_img:
            img = _to_rgb(pil_img)
            if max_side is not None and max(img.size) > max_side:
                scale = max_side / max(img.size)
                img = img.resize(
                    (max(1, int(img.width * scale)), max(1, int(img.height * scale))),
                    Resampling.LANCZOS,
                )
            # 最高质量（§15.12）：默认 75 会自降质，用户要求 100。
            img.save(output, format="JPEG", quality=100)

    async def _img2jpg(self, file_path: Path, *, max_side: int | None = None) -> Path:
        output = reserve_unique_output(self.output_dir, file_path.stem, "_img2jpg", ".jpg")
        try:
            # PIL 解码+quality=100 编码是 CPU 活，放线程池不堵事件循环
            await asyncio.to_thread(self._img2jpg_sync, file_path, output, max_side)
        except Exception as e:
            self.logger(f"Pillow 转换失败，尝试 ffmpeg: {e}")
            # 删旧产物（占位/半成品）再跑 ffmpeg，查 rc 并校验 PIL 可 load，
            # 不把旧文件或坏产物当成功（批次 D #6）。
            output.unlink(missing_ok=True)
            scale_args: list[str] = []
            if max_side is not None:
                scale_args = [
                    "-vf",
                    f"scale='min({max_side},iw)':'min({max_side},ih)':force_original_aspect_ratio=decrease",
                ]
            rc, _, stderr = await run_subprocess(
                [
                    FFMPEG, "-nostdin", "-nostats", "-v", "error",
                    "-i", str(file_path),
                    "-map", "0:V:0",
                    "-frames:v", "1",
                    *scale_args,
                    "-q:v", "1",
                    "-y", str(output),
                ],
                timeout=60,
            )
            if rc != 0 or not output.exists() or output.stat().st_size == 0:
                output.unlink(missing_ok=True)
                raise RuntimeError(
                    f"ffmpeg img2jpg 失败 rc={rc}: {stderr.decode(errors='replace')[-200:]}"
                ) from e

            def _verify() -> None:
                with Image.open(output) as img:
                    img.load()

            try:
                await asyncio.to_thread(_verify)
            except Exception:
                output.unlink(missing_ok=True)
                raise
        self.logger(f"图片转换完成: {output}")
        return output

    def _downscale_image(self, file_path: Path, max_side: int = 2560) -> Path | None:
        """若图片任一边超过 max_side，等比缩放至长边为 max_side，返回新文件路径；无需缩放返回 None"""
        with Image.open(file_path) as probe_img:
            # 先按 EXIF 转置后尺寸判定（转置只交换宽高，长边不变，
            # 但产物方向必须转置）。
            orientation = probe_img.getexif().get(274, 1) if hasattr(probe_img, "getexif") else 1
            w, h = probe_img.size
            if orientation in {5, 6, 7, 8}:
                w, h = h, w
            if max(w, h) <= max_side:
                return None
        scale = max_side / max(w, h)
        new_w, new_h = max(1, int(w * scale)), max(1, int(h * scale))
        self.logger(f"图片长边超限({max(w, h)}px > {max_side}px)，缩放: {w}x{h} -> {new_w}x{new_h}")
        with _open_transposed(file_path, draft_size=(max_side, max_side)) as img:
            resized = img.resize((new_w, new_h), Resampling.LANCZOS)
            ext = file_path.suffix.lower()
            if ext not in {".jpg", ".jpeg", ".png", ".webp"}:
                ext = ".jpg"
            out_path = reserve_unique_output(self.output_dir, file_path.stem, "_downscaled", ext)
            # JPEG 最高质量 100（§15.12）；PNG 无损不需质量参数。
            if ext in {".jpg", ".jpeg"}:
                _to_rgb(resized).save(out_path, format="JPEG", quality=100)
            elif ext == ".webp":
                _to_rgb(resized).save(out_path, format="WEBP", quality=100)
            else:
                # PNG 保留 alpha；CMYK/P 等 mode 转 RGB 后再存。
                (resized if resized.mode in {"RGB", "RGBA", "L", "LA"} else _to_rgb(resized)).save(
                    out_path, format="PNG"
                )
        return out_path

    # -- 图片辅助 --------------------------------------------------------- #

    @staticmethod
    def _calc_padding_horizontal(w: int, h: int) -> tuple[int, int, int, int]:
        # 目标高 = ceil(w/20)，上下各补 ceil((目标-h)/2)：
        # 保证 w/(h+2p) <= 20 且不过量填充（旧公式 w//20-h//2 补过头）。
        pad_each = max(0, math.ceil((math.ceil(w / 20) - h) / 2))
        return 0, pad_each, 0, pad_each

    @staticmethod
    def _calc_padding_vertical(w: int, h: int) -> tuple[int, int, int, int]:
        pad_each = max(0, math.ceil((math.ceil(h / 20) - w) / 2))
        return pad_each, 0, pad_each, 0

    @staticmethod
    def _get_dominant_color(file_path: Path) -> tuple[int, ...]:
        """主色（压暗 20%）；提取失败/palette 空回退固定白色。"""
        try:
            haishoku = Haishoku.loadHaishoku(str(file_path))
            palette = haishoku.palette
            if not palette:
                return _FALLBACK_FILL
            return tuple(int(v * 0.8) for v in palette[0][1][:3])
        except Exception:
            return _FALLBACK_FILL

    def _save_photo(self, img: Image.Image, png_path: Path) -> Path:
        """存照片产物：PNG 超 10MB 转 JPG 100，仍超则逐步缩放（批次 D #11）。"""
        rgb = _to_rgb(img)
        rgb.save(png_path, format="PNG")
        if png_path.stat().st_size <= TG_PHOTO_MAX_BYTES:
            return png_path
        jpg_path = png_path.with_suffix(".jpg")
        current = rgb
        for _ in range(8):
            current.save(jpg_path, format="JPEG", quality=100)
            if jpg_path.stat().st_size <= TG_PHOTO_MAX_BYTES:
                png_path.unlink(missing_ok=True)
                self.logger(f"产物超 10MB 转 JPG: {jpg_path} ({current.size[0]}x{current.size[1]})")
                return jpg_path
            # JPG100 仍超：等比缩放 0.8 再试（质量保持 100）。
            new_size = (max(1, int(current.width * 0.8)), max(1, int(current.height * 0.8)))
            if new_size == current.size:
                break
            current = current.resize(new_size, Resampling.LANCZOS)
        png_path.unlink(missing_ok=True)
        self.logger(f"产物缩放后仍超 10MB，按最小尺寸发送: {jpg_path}")
        return jpg_path

    def _pad_image(
        self,
        file_path: Path,
        img: Image.Image,
        padding: tuple[int, int, int, int],
    ) -> MediaProcessResult:
        # fill 按 mode：先转 RGB 再 expand，fill 是 RGB 三元组。
        rgb = _to_rgb(img)
        fill_color = self._get_dominant_color(file_path)
        if len(fill_color) != 3:
            fill_color = _FALLBACK_FILL
        padded = ImageOps.expand(rgb, padding, fill=fill_color)
        out_path = self.output_dir / f"padded_{uuid.uuid4().hex[:8]}.png"
        out_path = self._save_photo(padded, out_path)
        self.logger(f"填充完成: padding={padding}, color={fill_color}, output={out_path}")
        return MediaProcessResult(output_paths=[out_path])

    def _split_image(
        self, file_path: Path, segment_height: int, img: Image.Image | None = None
    ) -> MediaProcessResult:
        temp_dir = self.output_dir / f"split_{uuid.uuid4().hex[:8]}"
        temp_dir.mkdir(parents=True, exist_ok=False)
        segments = self._do_split(file_path, temp_dir, segment_height, img=img)
        self.logger(f"图片切割完成: {len(segments)} 段, output_dir={temp_dir}")
        return MediaProcessResult(output_paths=segments, temp_dir=temp_dir)

    def _do_split(
        self,
        input_path: Path,
        output_dir: Path,
        segment_height: int,
        img: Image.Image | None = None,
    ) -> list[Path]:
        if img is not None:
            return self._split_loaded(_to_rgb(img), output_dir, segment_height)
        with _open_transposed(input_path) as loaded:
            return self._split_loaded(_to_rgb(loaded), output_dir, segment_height)

    def _split_loaded(
        self, img: Image.Image, output_dir: Path, segment_height: int
    ) -> list[Path]:
        width, height = img.size
        num_segments = math.ceil(height / segment_height)
        self.logger(f"切割参数: size={width}x{height}, segment_h={segment_height}, num={num_segments}")
        result: list[Path] = []
        for i in range(num_segments):
            top = max(0, i * segment_height - (self.overlap if i != 0 else 0))
            bottom = min((i + 1) * segment_height, height)
            segment = img.crop((0, top, width, bottom))
            out_path = output_dir / f"segment_{i + 1:03d}.png"
            result.append(self._save_photo(segment, out_path))
        return result


async def _probe_image_format(file_path: Path) -> str:
    try:
        _, stdout, _ = await run_subprocess(
            [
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
            ],
            timeout=30,
        )
        codec = stdout.decode(errors="replace").strip()
    except Exception:
        codec = ""
    return {"mjpeg": "JPEG", "jpeg": "JPEG", "png": "PNG", "webp": "WEBP"}.get(
        codec.lower(), codec.upper()
    )
