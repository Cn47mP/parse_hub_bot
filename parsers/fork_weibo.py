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
   400 PHOTO_EXT_INVALID。解析器层按静态图后缀直接定 ext
   （批次 E #17），ParseService 的 normalize_parse_result 保留兜底。

fork 优先：上面三处都是上游的 bug，fork 修好的是最终生效的标准
行为。上游不可能修这些问题了，就在项目里修——不要等上游，也不要
因为上游改版就删 fork 逻辑。parsehub 跟随上游更新、不钉版本
（用户 2026-12-14 决定），上游改版后留意 fork 解析器要不要跟着改。
"""

from __future__ import annotations

from typing import Any

from parsehub.errors import ContentUnavailableError, InvalidUrlError, LoginRequiredError, ParseError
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
from utils.url_safety import safe_media_ext

logger = logger.bind(name="ForkWeibo")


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


def _sanitize_pic_info(pic: dict[str, Any]) -> None:
    pic.setdefault("pic_id", "")
    if pic.get("type") not in {m.value for m in MediaType}:
        pic["type"] = MediaType.PHOTO.value
    for key in ("thumbnail", "largest"):
        value = pic.get(key)
        if not isinstance(value, dict):
            pic[key] = {}
        else:
            # Pic dataclass 只认固定字段，多余键会让 Pic(**d) 崩
            pic[key] = {
                k: v
                for k, v in value.items()
                if k in ("url", "hdr_url", "width", "height", "cut_type", "type")
            }


def _sanitize_media_info(media: dict[str, Any]) -> None:
    media.setdefault("format", None)
    media.setdefault("duration", 0)
    media.setdefault("prefetch_size", None)
    playback_list = media.get("playback_list")
    if isinstance(playback_list, list):
        media["playback_list"] = [
            item
            for item in playback_list
            if isinstance(item, dict)
            and isinstance(item.get("play_info"), dict)
            and item["play_info"].get("url")
            and "width" in item["play_info"]
            and "height" in item["play_info"]
        ]
    elif playback_list is not None:
        media["playback_list"] = []


def sanitize_weibo_status(status_dict: dict[str, Any]) -> dict[str, Any]:
    """原地清洗一条微博 status 的原始字典，使上游 WeiboContent.parse 不再因非媒体卡片抛错。

    - page_info 非媒体卡片标 article；media_info 补缺省字段；
    - mix 里 livephoto/gif 的 type 改 pic 让上游把 data 解析成
      PicInfo（上游只给 pic/video 填 data，实况/GIF 此前静默丢，
      批次 E #8；分发按 data.type）；未知 type 的 mix item 丢弃
      而不是让 MediaType(...) 崩整条；
    - pic_infos 容忍 list 形态与缺字段。
    返回同一字典（原地修改）。
    """
    if not isinstance(status_dict, dict):
        return status_dict
    page_info = status_dict.get("page_info")
    if isinstance(page_info, dict):
        _sanitize_page_info(page_info)
        if isinstance(page_info.get("media_info"), dict):
            _sanitize_media_info(page_info["media_info"])
    pic_infos = status_dict.get("pic_infos")
    if isinstance(pic_infos, list):
        status_dict["pic_infos"] = {str(i): p for i, p in enumerate(pic_infos) if isinstance(p, dict)}
        pic_infos = status_dict["pic_infos"]
    if isinstance(pic_infos, dict):
        for pic in list(pic_infos.values()):
            if isinstance(pic, dict):
                _sanitize_pic_info(pic)
    mix_media_info = status_dict.get("mix_media_info")
    if isinstance(mix_media_info, dict):
        items = mix_media_info.get("items")
        cleaned: list[dict[str, Any]] = []
        for item in items if isinstance(items, list) else []:
            if not isinstance(item, dict):
                continue
            item_type = item.get("type")
            if item_type not in {m.value for m in MediaType}:
                continue
            if item_type == MediaType.VIDEO.value and isinstance(item.get("data"), dict):
                _sanitize_page_info(item["data"])
                if isinstance(item["data"].get("media_info"), dict):
                    _sanitize_media_info(item["data"]["media_info"])
            if item_type in (MediaType.LIVE_PHOTO.value, MediaType.GIF.value):
                if isinstance(item.get("data"), dict):
                    _sanitize_pic_info(item["data"])
                    item = {**item, "type": MediaType.PHOTO.value}
                else:
                    continue
            if item_type == MediaType.PHOTO.value and isinstance(item.get("data"), dict):
                _sanitize_pic_info(item["data"])
            cleaned.append(item)
        mix_media_info["items"] = cleaned
    if isinstance(status_dict.get("retweeted_status"), dict):
        sanitize_weibo_status(status_dict["retweeted_status"])
    return status_dict


class ForkWeiboAPI(WeiboAPI):
    """项目自有的微博 API 层：配置 cookie 优先、取数后清洗再解析。"""

    def __init__(self, proxy: str | None = None, cookie: dict[str, str] | None = None):
        super().__init__(proxy)
        if cookie:
            # 配置 cookie 优先；没配才用上游内置 SUB 兜底（批次 E #1，
            # 此前配置 cookie 完全被忽略，健康统计还记到它头上）
            self._cookies = dict(cookie)

    async def get_id_by_url(self, url: str) -> str | None:
        # 尾斜杠归一：上游取 path 末段，尾斜杠时为空串判 None
        from urllib.parse import urlsplit, urlunsplit

        parts = urlsplit(url)
        if parts.path != "/":
            url = urlunsplit(parts._replace(path=parts.path.rstrip("/")))
        return await super().get_id_by_url(url)

    async def parse(self, url: str) -> WeiboContent | WeiboTVContent:
        resolve_url = await self.resolve_url(url)
        id_ = await self.get_id_by_url(resolve_url)
        if not id_:
            raise InvalidUrlError()
        if self.is_tv(resolve_url):
            result = await self.tv_show(id_)
            if not isinstance(result, dict) or not isinstance(
                result.get("data"), dict
            ) or "Component_Play_Playinfo" not in result["data"]:
                raise ContentUnavailableError("微博视频不可用")
            return WeiboTVContent.parse(result)
        result = await self.statuses_show(id_)
        if not isinstance(result, dict):
            raise ParseError("微博接口返回数据异常")
        if result.get("ok") == 0:
            # ok=0 此前被当空内容成功（批次 E #8）
            message = str(result.get("message") or "微博内容不可用")
            if any(k in message for k in ("登录", "权限", "访客")):
                raise LoginRequiredError(message)
            if any(k in message for k in ("不存在", "删除", "不可见")):
                raise ContentUnavailableError(message)
            raise ParseError(message)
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
    """项目自有的微博解析器：配置 cookie、实况全尺寸图、媒体不静默丢。"""

    async def _do_parse(self, raw_url: str) -> MultimediaParseResult | VideoParseResult | ImageParseResult:
        weibo = await ForkWeiboAPI(self.proxy, self.cookie.get_value()).parse(raw_url)
        if isinstance(weibo, WeiboTVContent):
            if not weibo.video_url:
                raise ContentUnavailableError("微博视频不可用")
            return VideoParseResult(
                content=self.f_text(weibo.text),
                video=VideoRef(
                    url=weibo.video_url,
                    thumb_url=weibo.cover_image,
                    duration=int(weibo.video_duration or 0),
                ),
            )

        data = weibo.data
        text = self.f_text(data.content)
        media: list[VideoRef | ImageRef | LivePhotoRef | AniRef] = []
        seen_urls: set[str] = set()
        had_media = False

        def add(ref: VideoRef | ImageRef | LivePhotoRef | AniRef) -> None:
            key = ref.url
            if key and key not in seen_urls:
                seen_urls.add(key)
                media.append(ref)

        def collect(items: list[PicInfo | MixMediaInfoItem]) -> None:
            nonlocal had_media
            for i in items:
                had_media = True
                pic = i.data if isinstance(i, MixMediaInfoItem) else i
                item_type = getattr(pic, "type", None) or i.type
                match item_type:
                    case MediaType.VIDEO:
                        if i.media_url:
                            add(VideoRef(url=i.media_url, thumb_url=i.thumb_url,
                                         width=i.width, height=i.height, duration=i.duration))
                    case MediaType.LIVE_PHOTO:
                        static_url = live_photo_static_url(i)
                        if static_url and i.media_url:
                            add(LivePhotoRef(url=static_url,
                                             ext=safe_media_ext(static_url),
                                             video_url=i.media_url,
                                             width=i.width, height=i.height))
                        elif static_url:
                            # 实况视频缺失降级静态图，不整项丢弃
                            add(ImageRef(url=static_url, ext=safe_media_ext(static_url),
                                         thumb_url=i.thumb_url, width=i.width, height=i.height))
                    case MediaType.GIF:
                        gif_url = i.media_url or (
                            pic.largest.url if isinstance(pic, PicInfo) and pic.largest else None
                        )
                        if gif_url:
                            add(AniRef(url=gif_url, ext=safe_media_ext(gif_url, default="gif"),
                                       thumb_url=i.thumb_url))
                    case _:
                        url = i.media_url or (
                            pic.largest.url if isinstance(pic, PicInfo) and pic.largest else None
                        )
                        if url:
                            add(ImageRef(url=url, ext=safe_media_ext(url),
                                         thumb_url=i.thumb_url, width=i.width, height=i.height))

        # 本条 pic/mix + 转发 pic/mix + page 视频合并收集（URL 去重），
        # 此前 elif 链互相丢弃（批次 E #8）
        collect(list(data.pic_infos or []))
        collect(list(data.mix_media_info.items if data.mix_media_info else []))
        if data.retweeted_status:
            collect(list(data.retweeted_status.pic_infos or []))
            rt_mix = data.retweeted_status.mix_media_info
            collect(list(rt_mix.items if rt_mix else []))
        page = data.page_info
        if page and page.object_type == MediaType.VIDEO:
            had_media = True
            # playback 为空回落 mp4_hd/sd（PageInfo.media_url 已含回退）
            if page.media_url:
                add(VideoRef(url=page.media_url, thumb_url=page.page_pic,
                             width=page.width, height=page.height, duration=page.duration))
        if not media:
            if had_media:
                raise ContentUnavailableError("微博媒体不可用")
            return MultimediaParseResult(content=text, media=[])
        if len(media) == 1 and isinstance(media[0], VideoRef):
            return VideoParseResult(content=text, video=media[0])
        if all(isinstance(m, ImageRef | LivePhotoRef) for m in media):
            photos = [m for m in media if isinstance(m, ImageRef | LivePhotoRef)]
            return ImageParseResult(content=text, photo=photos)
        return MultimediaParseResult(content=text, media=media)
