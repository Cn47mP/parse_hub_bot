"""项目自有的抖音解析器（永久实现，不是临时补丁）。

parsehub 2.4.9 的 DouyinApiResult._parse_images 在处理“实况照片”时，
把 LivePhotoRef.url 取成 video_info["thumb_url"]（即视频封面，通常只有 540x720），
而 API 返回的 image["url_list"] 里其实有原图（如 1440x1920 q88）。
参考 telegram-bili-feed-helper 的做法：优先使用图片自身的 url_list（挑 jpeg 变体），
封面仅作为兜底。

做法：项目自有的 DouyinApiResult（ForkDouyinApiResult）实现自己的
_parse_images——它是项目自己的抖音图文解析实现（用上游 parse_video_info
算视频信息、自己组装 LivePhotoRef/ImageRef，从不调上游的 _parse_images）；
项目自有的抖音解析器（ForkDouyinParser）只重写构造 DouyinApiResult 的
_fetch_api_result，其余行为全部继承上游。

fork 优先：这是上游的 bug（实况静态图取 540x720 视频封面），fork 修好的
行为是最终生效的标准行为，与上游冲突时以 fork 为准，不要改成“以上游为准”。
上游不可能修这个问题了，就在项目里修——不要等上游，也不要因为上游
改版就删 fork 逻辑。parsehub 跟随上游更新、不钉版本（用户
2026-12-14 决定），上游改版后留意 fork 解析器要不要跟着改。

为什么不把修正搬到项目流程里做事后修正：上游 _parse_images 构造
LivePhotoRef 时就把 image["url_list"] 丢掉了，返回的 DouyinApiResult
只保留 type/video/desc/image_list，不留原始数据——事后修正拿不到原图
地址。把原始响应字典改写了再交给上游解析也试过排除：那要依赖
parse_video_info 内部读哪些字段（cover.url_list[-1]、play_addr 宽高），
比现在这份自包含的实现依赖更深，还要改写视频元数据说谎，不做。
"""

from __future__ import annotations

from typing import Any, Self

from parsehub.parsers.base.base import FallbackStage
from parsehub.parsers.parser.douyin import DouyinApiResult, DouyinMediaType, DouyinParser, parse_video_info
from parsehub.provider_api.douyin import DouyinMobileCrawler, DouyinMobileDevice, DouyinWebCrawler
from parsehub.types import ImageRef, LivePhotoRef

from log import logger

logger = logger.bind(name="ForkDouyin")


# zjcdn 节点从生产机连上不回 HTTP、下载挂死占名额（2026-12-19 实测），
# 用户要求以后不用：有其他节点时排到最后，只剩它时保留兜底。
_SLOW_CDN_SUFFIX = ".zjcdn.com"


def reorder_download_urls(urls: list[str]) -> list[str]:
    """慢 CDN（zjcdn）沉底，其余保持原顺序；全是慢节点则原样保留。"""
    from urllib.parse import urlparse

    fast = [u for u in urls if not (urlparse(u).hostname or "").endswith(_SLOW_CDN_SUFFIX)]
    slow = [u for u in urls if (urlparse(u).hostname or "").endswith(_SLOW_CDN_SUFFIX)]
    return fast + slow if fast else urls


def _pick_image_url(image: dict[str, Any]) -> str:
    """从 url_list 里挑最优图片地址, 优先 jpeg(部分作品首个是 heic)。"""
    urls = reorder_download_urls([u for u in (image.get("url_list") or []) if u])
    for u in urls:
        low = u.lower()
        if ".jpeg" in low or ".jpg" in low:
            return u
    return urls[-1] if urls else ""


class ForkDouyinApiResult(DouyinApiResult):
    """项目自有的抖音 API 解析结果：实况照片用原图 url_list。"""

    @classmethod
    def _parse_video(cls, data: dict, desc: str) -> Self:
        result = super()._parse_video(data, desc)
        if result.video is not None:
            urls = reorder_download_urls([result.video.url, *result.video.backup_urls])
            result.video.url, result.video.backup_urls = urls[0], urls[1:]
        return result

    @classmethod
    def _parse_images(cls, images: list[dict], desc: str) -> Self:
        """项目自己的抖音图文解析：实况照片使用原图地址与图片自身宽高。"""
        has_live_photos = any(img.get("video") for img in images)
        image_list: list[ImageRef | LivePhotoRef] = []

        if has_live_photos:
            for image in images:
                hi_res = _pick_image_url(image)
                if video := image.get("video"):
                    video_info = parse_video_info(video)
                    image_list.append(
                        LivePhotoRef(
                            url=hi_res or video_info["thumb_url"] or "",
                            video_url=video_info["video_url"],
                            width=int(image.get("width") or video_info["width"] or 0),
                            height=int(image.get("height") or video_info["height"] or 0),
                            duration=int(video_info["duration"]) or 3,
                        )
                    )
                elif hi_res:
                    image_list.append(
                        ImageRef(
                            url=hi_res,
                            height=image.get("height", 0),
                            width=image.get("width", 0),
                        )
                    )
        else:
            image_list = [
                ImageRef(
                    url=url,
                    height=img.get("height", 0),
                    width=img.get("width", 0),
                )
                for img in images
                if (url := _pick_image_url(img))
            ]

        return cls(type=DouyinMediaType.IMAGE, image_list=image_list, desc=desc)


class ForkDouyinParser(DouyinParser, register=False):
    """项目自有的抖音解析器，用项目自有的 DouyinApiResult 解析，其余行为与上游一致。

    register=False：不进 parsehub 的全局 registry，由 ForkParseHub 显式优先选用，
    这样 ParseHub().get_platforms() 不会把抖音列两遍。
    """

    async def _fetch_api_result(self, raw_url: str) -> ForkDouyinApiResult:
        # 项目自己的取数流程：与上游 _fetch_api_result 一致的回退级联
        #（网页端 → 移动端），仅把解析结果换成项目自有的 ForkDouyinApiResult。
        web_cookie = self.cookie.get_value() or {}

        async def fetch_web() -> ForkDouyinApiResult:
            web_crawler = DouyinWebCrawler(proxy=self.proxy, cookie=web_cookie)
            response = await web_crawler.parse(raw_url)
            return ForkDouyinApiResult.parse(response)

        async def fetch_mobile() -> ForkDouyinApiResult:
            mobile_device = DouyinMobileDevice.resolve()
            app_crawler = DouyinMobileCrawler(proxy=self.proxy, device=mobile_device)
            response = await app_crawler.parse(raw_url)
            return ForkDouyinApiResult.parse(response)

        stages: list[FallbackStage[ForkDouyinApiResult]] = []
        if web_cookie:
            stages.append(FallbackStage("网页端", fetch_web, cookie=True))
        stages.append(FallbackStage("移动端", fetch_mobile))
        return await self._fallback(*stages)
