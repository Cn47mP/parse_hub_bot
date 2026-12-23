"""项目自有的 YouTube 解析器：WARP 出口 + HDR 档选流。

上游 YtbParse 的问题（2026-12-23 实测）：
- 生产机直连 YouTube 被机器人验证拦（Sign in to confirm you're
  not a bot），WARP 出口可正常提取；没配平台级代理时默认走 WARP
  （复用 PIXIV_PROXY 配置，与 B站 API/短链同一出口）；
- 下载选流排序偏好 H.264（-S +codec:h264），HDR 格式（VP9.2/AV1
  10bit）永远选不上。/cfg「HDR 视频支持」开时改选 HDR10 档：
  YouTube 的 HDR 是逐分辨率阶梯（144p-2160p 都有），封顶 1080p
  控制体积（4K HDR 码率 25-32Mbps，五分钟就近 1GB）；没有 HDR
  档的视频回退普通 1080p。开关关时保持上游选流不变。
"""

from __future__ import annotations

from typing import Any

from parsehub.parsers.parser.youtube import YtbParse, YtbVideoParseResult

from log import logger
from parsers.fork_bilibili import hdr_passthrough_enabled

logger = logger.bind(name="ForkYouTube")


def _warp_proxy() -> str | None:
    from parsers.fork_pixiv import _pixiv_proxy

    return _pixiv_proxy()


class ForkYtbVideoParseResult(YtbVideoParseResult):
    # 解析阶段由 ForkYtbParse 写入：下载发生在解析上下文之外，
    # ContextVar 那时已撤，不能在 cli_args 里现读。
    hdr_passthrough: bool = False
    # 格式清单里所有视频档都是 HDR（无 SDR 可选）：pipeline 据此
    # 在 HDR 开关关时给「下载中」状态消息加提示。
    hdr_only: bool = False

    @property
    def cli_args(self) -> list[str]:
        if self.hdr_passthrough or hdr_passthrough_enabled():
            return [
                "--quiet",
                "--no-progress",
                "-f",
                "bv*[dynamic_range=HDR10][height<=1080]+ba[ext=m4a]"
                "/bv*[dynamic_range=HDR10][height<=1080]+ba"
                "/bv*[height<=1080]+ba[ext=m4a]/bv*[height<=1080]+ba/b",
                "-S",
                "height:1080,codec:av01:vp9.2",
                "--merge-output-format",
                "mp4",
            ]
        return super().cli_args

    async def _do_download(self, *args: Any, proxy: str | None = None, **kwargs: Any):
        # 下载与提取同一出口：直连 googlevideo 同样可能被拦/限速
        return await super()._do_download(*args, proxy=proxy or _warp_proxy(), **kwargs)


class ForkYtbParse(YtbParse, register=False):
    """项目自有的 YouTube 解析器，其余行为与上游一致。

    register=False：不进 parsehub 的全局 registry，由 ForkParseHub
    显式优先选用。
    """

    def __init__(self, *, proxy: str | None = None, **kwargs: Any) -> None:
        super().__init__(proxy=proxy or _warp_proxy(), **kwargs)

    @property
    def _video_parse_result_type(self) -> type[ForkYtbVideoParseResult]:
        return ForkYtbVideoParseResult

    async def _do_parse(self, raw_url: str) -> ForkYtbVideoParseResult:
        result = await super()._do_parse(raw_url)
        result.hdr_passthrough = hdr_passthrough_enabled()
        result.hdr_only = _formats_hdr_only(getattr(result.dl, "info_json", None))
        return result


def _formats_hdr_only(info_json: Any) -> bool:
    """yt-dlp 格式清单里视频档是否全是 HDR（dynamic_range 非 SDR）。"""
    if not isinstance(info_json, dict):
        return False
    ranges = [
        str(f.get("dynamic_range") or "SDR")
        for f in info_json.get("formats") or []
        if isinstance(f, dict) and f.get("vcodec") not in (None, "none")
    ]
    return bool(ranges) and all(r != "SDR" for r in ranges)
