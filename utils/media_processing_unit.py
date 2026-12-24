"""媒体处理器 — 将图片/视频转换为 Telegram 兼容格式。

步骤 3 拆分后的薄层 facade：实现已按职责拆到以下模块，
本文件只保留 MediaProcessingUnit 外壳与全部原有 import 路径，
现有调用方（services/media.py、各测试）无需改动：

- utils.media_probe — ffprobe 探测：容器/编解码/时长/尺寸/硬件编码器
- utils.media_transcode_strategy — 转码策略：preset/CRF 五档分层、降分辨率条件
- utils.media_transcode_runner — 转码执行：TranscodeLimiter 槽位隔离、remux
- utils.media_image — 图片处理：转换/填充/切割/downscale
- utils.media_video — 视频处理：转码编排/remux/分割/收尾
- utils.media_types — MediaProcessResult

转码并发隔离：所有实例默认共用进程内唯一的 TranscodeLimiter
（见 utils.media_transcode_runner.get_default_limiter），槽位与解析/下载
队列分开限流；生产固定 1 槽（services/media.py），图片道不受转码堵塞。
"""

import asyncio
import shutil
from collections.abc import Callable
from pathlib import Path

from loguru import logger

from utils.media_image import ImageProcessor
from utils.media_probe import (
    FFMPEG,
    FFPROBE,
    IMAGE_CODEC_EXTENSIONS,
    _encoder_really_works,
    _safe_float,
    detect_hw_encoder,
    get_audio_codec,
    get_container,
    get_duration,
    get_media_type_by_mime,
    get_video_codec,
    get_video_height,
    is_faststart,
    is_static_image_probe,
    probe_file,
)
from utils.media_transcode_runner import (
    DEFAULT_TRANSCODE_SLOTS,
    Executor,
    TranscodeLimiter,
    get_default_limiter,
    reserve_unique_output,
    run_transcode,
)
from utils.media_transcode_strategy import (
    build_hw_transcode_cmd,
    build_sw_transcode_cmd,
)
from utils.media_types import MediaProcessResult
from utils.media_video import TG_MAX_VIDEO_SIZE, VideoProcessor

__all__ = [
    "FFMPEG",
    "FFPROBE",
    "DEFAULT_TRANSCODE_SLOTS",
    "Executor",
    "MediaProcessResult",
    "MediaProcessingUnit",
    "TG_MAX_VIDEO_SIZE",
    "TranscodeLimiter",
    "get_default_limiter",
    "transcode_status",
    "_safe_float",
]


def transcode_status() -> dict:
    """默认共享转码 limiter 的快照（槽位占用/排队/在跑任务），供 /admin 面板用。"""
    return get_default_limiter().status()


class MediaProcessingUnit:
    """媒体处理器，将媒体转换为 Telegram 兼容的格式

    Telegram 限制：
    - 图片宽高比 / 高宽比不能超过 20:1
    - 单次最多发送 10 张图片
    - 单个视频最大 2000 MB

    用法：
        mpu = MediaProcessingUnit(output_dir=Path("./output"))
        result = await mpu.process("media.mp4")
    """

    TG_MAX_VIDEO_SIZE = TG_MAX_VIDEO_SIZE

    def __init__(
        self,
        output_dir: str | Path,
        segment_height: int = 1400,
        medium_threshold: int = 2,
        overlap: int = 100,
        logger: Callable = logger.info,
        autoplay_safe_transcode: bool = True,
        skip_max_duration: float = 600,
        skip_max_size: int = 500 * 1000**2,
        transcode_limiter: TranscodeLimiter | None = None,
        transcode_executor: Executor | None = None,
        slideshow_keep_music: bool = False,
        hdr_passthrough: bool = False,
    ):
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.segment_height = segment_height
        self.medium_threshold = medium_threshold
        self.overlap = overlap
        self.logger = logger
        self.autoplay_safe_transcode = autoplay_safe_transcode
        self.skip_max_duration = skip_max_duration
        self.skip_max_size = skip_max_size
        self.transcode_limiter = transcode_limiter or get_default_limiter()
        self.transcode_executor = transcode_executor
        self._image = ImageProcessor(
            self.output_dir,
            segment_height=segment_height,
            medium_threshold=medium_threshold,
            overlap=overlap,
            logger=logger,
        )
        self._video = VideoProcessor(
            self.output_dir,
            logger=logger,
            autoplay_safe_transcode=autoplay_safe_transcode,
            skip_max_duration=skip_max_duration,
            skip_max_size=skip_max_size,
            transcode_limiter=self.transcode_limiter,
            transcode_executor=transcode_executor,
            slideshow_keep_music=slideshow_keep_music,
            hdr_passthrough=hdr_passthrough,
        )

    # ------------------------------------------------------------------ #
    #  公共入口
    # ------------------------------------------------------------------ #

    async def process(self, file_path: str | Path) -> MediaProcessResult:
        # 内容嗅探以 probe 为准（批次 D #14）：.jpg 装视频判 video，
        # .mov 装 JPEG 判 image，扩展名只在 probe 为空时兜底。
        media_type = await get_media_type_by_mime(file_path)
        if media_type == "image":
            # 静态图容器泛化（原 jpeg_pipe 特例）：*_pipe/image codec
            # 静态图按 codec 规范扩展名。微博实况静态部分常被下载成
            # .mov（jpeg_pipe/mjpeg），Telegram 发送照片会因后缀非法
            # 报 400 PHOTO_EXT_INVALID，故复制成规范后缀再按图片处理。
            # 目标名唯一化防同 stem 碰撞。
            try:
                probe = await probe_file(Path(file_path))
            except Exception:
                probe = None
            if probe is not None and is_static_image_probe(probe):
                canonical_ext = IMAGE_CODEC_EXTENSIONS.get(probe.video_codec)
                src = Path(file_path)
                if canonical_ext and src.suffix.lower() not in {
                    canonical_ext,
                    ".jpeg" if canonical_ext == ".jpg" else canonical_ext,
                }:
                    dst = reserve_unique_output(self.output_dir, src.stem, "", canonical_ext)
                    try:
                        shutil.copyfile(src, dst)
                        self.logger(f"规范图片扩展名: {src.name} -> {dst.name}")
                        file_path = dst
                    except Exception as e:
                        dst.unlink(missing_ok=True)
                        self.logger(f"复制图片规范扩展名失败(忽略): {e}")
        self.logger(f"开始处理媒体: path={file_path}, type={media_type}")
        if media_type == "image":
            return await self.process_image(Path(file_path))
        elif media_type == "video":
            return await self.process_video(Path(file_path))
        elif media_type == "audio":
            self.logger("音频无需处理")
            return MediaProcessResult(output_paths=[Path(file_path)])
        else:
            raise ValueError(f"Unsupported media type: {file_path}")

    # ------------------------------------------------------------------ #
    #  图片处理（委托 ImageProcessor）
    # ------------------------------------------------------------------ #

    async def process_image(self, file_path: Path) -> MediaProcessResult:
        return await self._image.process_image(file_path)

    @staticmethod
    async def _detect_image_format(file_path: Path) -> tuple[str, bool, str, tuple[int, int]]:
        return await ImageProcessor._detect_image_format(file_path)

    @staticmethod
    async def _probe_image_format(file_path: Path) -> str:
        from utils.media_image import _probe_image_format

        return await _probe_image_format(file_path)

    def _adapt_image(self, file_path: Path) -> MediaProcessResult | None:
        return self._image._adapt_image(file_path)

    async def _img2jpg(self, file_path: Path) -> Path:
        return await self._image._img2jpg(file_path)

    def _downscale_image(self, file_path: Path, max_side: int = 2560) -> Path | None:
        return self._image._downscale_image(file_path, max_side)

    @staticmethod
    def _calc_padding_horizontal(w: int, h: int) -> tuple[int, int, int, int]:
        return ImageProcessor._calc_padding_horizontal(w, h)

    @staticmethod
    def _calc_padding_vertical(w: int, h: int) -> tuple[int, int, int, int]:
        return ImageProcessor._calc_padding_vertical(w, h)

    @staticmethod
    def _get_dominant_color(file_path: Path) -> tuple[int, ...]:
        return ImageProcessor._get_dominant_color(file_path)

    def _pad_image(
        self,
        file_path: Path,
        img,
        padding: tuple[int, int, int, int],
    ) -> MediaProcessResult:
        return self._image._pad_image(file_path, img, padding)

    def _split_image(self, file_path: Path, segment_height: int) -> MediaProcessResult:
        return self._image._split_image(file_path, segment_height)

    def _do_split(
        self,
        input_path: Path,
        output_dir: Path,
        segment_height: int,
    ) -> list[Path]:
        return self._image._do_split(input_path, output_dir, segment_height)

    # ------------------------------------------------------------------ #
    #  视频处理（委托 VideoProcessor）
    # ------------------------------------------------------------------ #

    async def process_video(self, file_path: Path) -> MediaProcessResult:
        return await self._video.process_video(file_path)

    async def _exceeds_skip_threshold(self, file_path: Path) -> bool:
        return await self._video._exceeds_skip_threshold(file_path)

    async def _finalize_video(self, source: Path) -> MediaProcessResult:
        # 调用时读 self.TG_MAX_VIDEO_SIZE：测试 monkeypatch 该类属性时生效。
        return await self._video._finalize_video(source, tg_max_size=self.TG_MAX_VIDEO_SIZE)

    async def get_hw_encoder(self) -> str | None:
        return await self._video.get_hw_encoder()

    async def has_hw_encoder(self) -> bool:
        return await self._video.has_hw_encoder()

    async def remux_to_mp4(self, file_path: Path) -> Path:
        return await self._video.remux_to_mp4(file_path)

    async def ensure_h264(self, file_path: Path) -> Path:
        return await self._video.ensure_h264(file_path)

    async def _run_transcode(self, cmd: list[str], duration: float) -> bool:
        """运行转码命令，按源时长估算超时；超时/失败视为失败（不卡死 bot）"""
        job_name = Path(cmd[cmd.index("-y") + 1]).name if "-y" in cmd else ""
        return await run_transcode(
            cmd, duration, logger=self.logger,
            limiter=self.transcode_limiter, job_name=job_name,
            executor=self.transcode_executor,
        )

    def _build_hw_transcode_cmd(
        self, file_path: Path, out: Path, duration: float, height: int, encoder: str, has_audio: bool
    ) -> list[str]:
        return build_hw_transcode_cmd(file_path, out, duration, height, encoder, has_audio)

    @staticmethod
    async def _get_video_height(file_path: Path) -> int:
        return await get_video_height(file_path)

    def _build_sw_transcode_cmd(
        self, file_path: Path, out: Path, duration: float, height: int, has_audio: bool
    ) -> list[str]:
        cmd = build_sw_transcode_cmd(file_path, out, duration, height, has_audio)
        self.logger(
            f"SW 转码策略: preset={cmd[cmd.index('-preset') + 1]}, "
            f"crf={cmd[cmd.index('-crf') + 1]}, "
            f"scale={'720p' if 'scale=-2:720' in cmd[cmd.index('-vf') + 1] else 'original'}"
        )
        return cmd

    async def split_video(
        self,
        file_path: Path,
        output_dir: Path,
        size_limit: int | None = None,
        ffmpeg_args: list[str] | None = None,
        keep_sec: float = 1.0,
        segment_timeout: float | None = None,
    ) -> tuple[list[Path], Path]:
        # 调用时读 self.TG_MAX_VIDEO_SIZE：测试 monkeypatch 该类属性时生效。
        kwargs: dict = {}
        if segment_timeout is not None:
            kwargs["segment_timeout"] = segment_timeout
        return await self._video.split_video(
            file_path, output_dir,
            size_limit=self.TG_MAX_VIDEO_SIZE if size_limit is None else size_limit,
            ffmpeg_args=ffmpeg_args, keep_sec=keep_sec,
            **kwargs,
        )

    def transcode_status(self) -> dict:
        """本实例所用转码 limiter 的快照（槽位占用/排队/在跑任务）。"""
        return self.transcode_limiter.status()

    # ------------------------------------------------------------------ #
    #  探测（委托 utils.media_probe，保留原静态方法形态）
    # ------------------------------------------------------------------ #

    @staticmethod
    async def get_video_codec(file_path: Path) -> str:
        return await get_video_codec(file_path)

    @staticmethod
    async def get_audio_codec(file_path: Path) -> str:
        return await get_audio_codec(file_path)

    @staticmethod
    def is_faststart(file_path: Path) -> bool:
        return is_faststart(file_path)

    @staticmethod
    async def get_container(file_path: Path) -> str:
        return await get_container(file_path)

    @staticmethod
    async def _encoder_really_works(encoder: str) -> bool:
        return await _encoder_really_works(encoder)

    @staticmethod
    async def detect_hw_encoder() -> str | None:
        return await detect_hw_encoder()

    @staticmethod
    async def get_duration(file_path: Path) -> float:
        return await get_duration(file_path)

    @staticmethod
    async def get_media_type_by_mime(file_path: str | Path) -> str:
        return await get_media_type_by_mime(file_path)


async def main() -> None:
    mpu = MediaProcessingUnit(
        output_dir=Path(r"/home/mio/Projects/personal/parse_hub_bot/downloads/与辉同行25年6月13日-一")
    )
    result = await mpu.process(
        r"/home/mio/Projects/personal/parse_hub_bot/downloads/与辉同行25年6月13日-一/与辉同行25年6月13日-一.mp4"
    )
    print(result.output_paths)


if __name__ == "__main__":
    asyncio.run(main())
