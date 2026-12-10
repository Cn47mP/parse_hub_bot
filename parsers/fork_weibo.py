"""项目自有的微博解析器（永久实现，不是临时补丁）。

针对 parsehub 2.4.9 的三个问题：

1. PageInfo.parse 要求 page_info 一定有 object_type/media_info，
   遇到不带媒体信息的页面卡片（如外链卡片）直接抛 KeyError，
   导致整条带图的微博解析失败。修法在项目自己的 API 层：
   ForkWeiboAPI.parse 拿到 statuses_show 的原始字典后，先由
   sanitize_weibo_status 把会抛错的 page_info 原地标成 "article"，
   再交给上游 WeiboContent.parse——上游对 article 直接返回只有
   page_pic/short_url 的空 PageInfo，和以前 ForkPageInfo 的容忍
   结果完全一致（short_url 也保留，Data.content 照常把短链从
   正文里去掉）。这样不需要 ForkPageInfo / ForkMixMediaInfo /
   ForkData / ForkWeiboContent 一整条胶水链：修正只依赖微博 API
   返回的字典形态和上游 WeiboContent.parse 这个公开入口，不依赖
   上游 Data/MixMediaInfo/PageInfo 内部的类接线。
2. WeiboParser._do_parse 构造 LivePhotoRef 时把 PicInfo.thumb_url
   （约 135x180 的缩略图）当成静态图 url。项目自己的 _do_parse
   改为取 PicInfo.largest 全尺寸图（live_photo_static_url）。
3. 同上，LivePhotoRef.ext 被写死为 "mov"，但静态图其实是 .jpg，
   下载后按 ext 取名得到内容为 JPEG 的 .mov，Telegram 报
   400 PHOTO_EXT_INVALID。ext 的修正不在解析器里做，而在项目
   自己的流程里做：services.ParseService.parse 返回结果后由
   normalize_parse_result 按静态图 url 的真实后缀修正
   （见 services/parser.py 的 live_photo_ext）。解析器层只保证
   静态图 url 是对的（第 2 条），ext 的最终值由项目层定，
   这样上游写死 "mov" 的默认值永远盖不掉修好的值。

fork 优先：上面三处都是上游的 bug，fork 修好的是最终生效的标准
行为。上游不可能修这些问题了，就在项目里修——不要等上游，也不要
因为上游改版就删 fork 逻辑；_guard.py 只钉死 parsehub 版本，
版本变了报错是提醒检查 fork 解析器要不要跟着改。
"""

from __future__ import annotations

from typing import Any, Union

from parsehub.errors import InvalidUrlError
from parsehub.parsers.parser.weibo import WeiboParser
from parsehub.provider_api.weibo import (
    MediaType,
    MixMediaInfoItem,
    PicInfo,
    WeiboAPI,
    WeiboContent,
    WeiboTVContent,
)
from parsehub.types import (
    AniRef,
    ImageParseResult,
    ImageRef,
    LivePhotoRef,
    MultimediaParseResult,
    VideoParseResult,
    VideoRef,
)

from log import logger
from ._guard import check_parsehub_version

logger = logger.bind(name="ForkWeibo")

check_parsehub_version()

_KNOWN_OBJECT_TYPES = {item.value for item in MediaType}


def _sanitize_page_info(page_info_dict: dict[str, Any]) -> None:
    """把会抛错的非媒体页面卡片原地标成 article。

    上游 PageInfo.parse 对 object_type 不在已知类型里、又没有
    media_info 的卡片直接取 page_info_dict["object_type"] 抛
    KeyError；标成 "article" 后上游直接返回只有 page_pic/short_url
    的空 PageInfo，和容忍分支的结果完全一致（short_url 保留，
    Data.content 照常把短链从正文里去掉）。
    已知类型或带 media_info 的卡片原样不动——上游该怎么处理就
    怎么处理（包括该抛错的照样抛错，不悄悄吞掉）。
    """
    if page_info_dict.get("object_type") not in _KNOWN_OBJECT_TYPES and not page_info_dict.get("media_info"):
        page_info_dict["object_type"] = MediaType.ARTICLE.value


def sanitize_weibo_status(status_dict: dict[str, Any]) -> dict[str, Any]:
    """原地清洗一条微博 status 的原始字典，使上游 WeiboContent.parse 不再因非媒体卡片抛错。

    只动两类位置（和上游 Data.parse / MixMediaInfo.parse 会读到的位置一一对应）：
    - status 自身与 retweeted_status（递归）的 "page_info"；
    - "mix_media_info" 里 type 为 video 的 item 的 "data"（那是 PageInfo 字典）。
    其余内容一律不动。返回同一字典（原地修改，和上游 Data.parse 的风格一致）。
    """
    if isinstance(status_dict.get("page_info"), dict):
        _sanitize_page_info(status_dict["page_info"])
    mix_media_info = status_dict.get("mix_media_info")
    if isinstance(mix_media_info, dict):
        for item in mix_media_info.get("items") or []:
            if (
                isinstance(item, dict)
                and item.get("type") == MediaType.VIDEO.value
                and isinstance(item.get("data"), dict)
            ):
                _sanitize_page_info(item["data"])
    if isinstance(status_dict.get("retweeted_status"), dict):
        sanitize_weibo_status(status_dict["retweeted_status"])
    return status_dict


class ForkWeiboAPI(WeiboAPI):
    """项目自有的微博 API 层：取数后先清洗原始字典，再交给上游解析。

    清洗只做 sanitize_weibo_status 一件事（见上），其余全部走上游：
    resolve_url / get_id_by_url / statuses_show / tv_show 都继承。
    """

    async def parse(self, url: str) -> Union[WeiboContent, WeiboTVContent]:
        resolve_url = await self.resolve_url(url)
        id_ = await self.get_id_by_url(resolve_url)
        if not id_:
            raise InvalidUrlError()
        if self.is_tv(resolve_url):
            result = await self.tv_show(id_)
            return WeiboTVContent.parse(result)
        result = await self.statuses_show(id_)
        sanitize_weibo_status(result)
        return WeiboContent.parse(result)


def live_photo_static_url(item: PicInfo | MixMediaInfoItem) -> str | None:
    """实况照片的静态图：全尺寸 largest，没有就回落到 thumb_url。

    上游 WeiboParser 拿 PicInfo.thumb_url（约 135x180 缩略图）当静态图，
    真正的全尺寸图在 PicInfo.largest。项目自己的 _do_parse 用它取全尺寸图。

    必须在解析组装时用：上游 _do_parse 构造 LivePhotoRef 时就把 largest
    丢掉了，返回的结果里只剩 thumb_url，事后修正拿不到原图。
    fork 优先：与上游行为冲突时以这里为准。
    """
    pic = item.data if isinstance(item, MixMediaInfoItem) else item
    if isinstance(pic, PicInfo) and pic.type == MediaType.LIVE_PHOTO and pic.largest and pic.largest.url:
        return pic.largest.url
    return item.thumb_url


class ForkWeiboParser(WeiboParser, register=False):
    """项目自有的微博解析器：用项目自有的 WeiboAPI 取数、实况照片取全尺寸图。

    _do_parse 是项目自己的微博解析组装（用 ForkWeiboAPI 取数、
    live_photo_static_url 取全尺寸图），不依赖上游 _do_parse 的内部结构。

    ext 不在这里修：这里仍写上游的默认值 "mov"，真正的 ext 由
    services.ParseService.parse 返回后按静态图真实后缀修正
    （normalize_parse_result），那才是 fork 修好的最终值。
    """

    async def _do_parse(self, raw_url: str) -> MultimediaParseResult | VideoParseResult | ImageParseResult:
        # 项目自己的微博解析组装：ForkWeiboAPI 取数（原始字典已清洗，
        # 非媒体卡片不再抛错）；LIVE_PHOTO 分支用 live_photo_static_url
        # 取 largest 全尺寸图。ext 仍写上游的 "mov"：真正的 ext 由
        # ParseService.parse 返回后在项目层按静态图真实后缀修正
        # （见 services/parser.py）。
        weibo = await ForkWeiboAPI(self.proxy).parse(raw_url)
        if isinstance(weibo, WeiboTVContent):
            return VideoParseResult(
                content=self.f_text(weibo.text),
                video=VideoRef(
                    url=weibo.video_url,
                    thumb_url=weibo.cover_image,
                    duration=int(weibo.video_duration),
                ),
            )

        data = weibo.data
        text = self.f_text(data.content)
        media: list[VideoRef | ImageRef | LivePhotoRef | AniRef] = []

        if not data.pic_infos and data.page_info and data.page_info.object_type == MediaType.VIDEO:
            playback = data.page_info.media_info and data.page_info.media_info.playback
            if playback:
                return VideoParseResult(
                    content=text,
                    video=VideoRef(
                        url=playback.url,
                        thumb_url=data.page_info.page_pic,
                        width=playback.width,
                        height=playback.height,
                        duration=int(playback.duration),
                    ),
                )

        media_info: list[PicInfo | MixMediaInfoItem] | None = None
        if data.retweeted_status and data.retweeted_status.pic_infos:
            media_info = list(data.retweeted_status.pic_infos)
        elif data.pic_infos:
            media_info = list(data.pic_infos)
        elif data.mix_media_info and data.mix_media_info.items:
            media_info = list(data.mix_media_info.items)
        if not media_info:
            return MultimediaParseResult(content=text, media=[])

        for i in media_info:
            match i.type:
                case MediaType.VIDEO:
                    if i.media_url:
                        media.append(
                            VideoRef(
                                url=i.media_url,
                                thumb_url=i.thumb_url,
                                width=i.width,
                                height=i.height,
                                duration=i.duration,
                            )
                        )
                case MediaType.LIVE_PHOTO:
                    if static_url := live_photo_static_url(i):
                        media.append(
                            LivePhotoRef(
                                url=static_url,
                                ext="mov",
                                video_url=i.media_url,
                                width=i.width,
                                height=i.height,
                            )
                        )
                case MediaType.GIF:
                    if i.media_url:
                        media.append(AniRef(url=i.media_url, thumb_url=i.thumb_url))
                case _:
                    if i.media_url:
                        media.append(ImageRef(url=i.media_url, thumb_url=i.thumb_url, width=i.width, height=i.height))
        if all((isinstance(m, ImageRef) or isinstance(m, LivePhotoRef)) for m in media):
            photos = [m for m in media if isinstance(m, ImageRef | LivePhotoRef)]
            return ImageParseResult(content=text, photo=photos)
        return MultimediaParseResult(content=text, media=media)
