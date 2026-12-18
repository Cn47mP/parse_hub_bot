"""媒体处理共享类型。

单独成模块，避免 media_processing_unit（facade）与 media_image / media_video
之间因 MediaProcessResult 产生循环 import。
"""

from dataclasses import dataclass
from pathlib import Path


@dataclass
class MediaProcessResult:
    """统一处理结果"""

    output_paths: list[Path]
    temp_dir: Path | None = None
    # 轮播视频拆图产物：按图片发送（源是 VideoFile，发送方默认按视频发）
    as_photos: bool = False
