# 上游 parsehub 契约测试（审计第四批 #23）。
#
# fork 解析器依赖上游内部/私有 API 且依赖不钉版（用户决定跟随上游）。
# 每日上游检查/升级时先跑本文件：上游改名/改签名先在这里红，
# 而不是静默坏在生产解析里。
import inspect

from parsehub import ParseHub
from parsehub.parsers.base import BaseParser
from parsehub.parsers.parser.bilibili import BiliParse, BiliVideoParseResult
from parsehub.parsers.parser.douyin import DouyinApiResult, DouyinMediaType, DouyinParser, parse_video_info
from parsehub.parsers.parser.weibo import WeiboParser
from parsehub.parsers.parser.weixin import WXParser
from parsehub.parsers.parser.xhs import XHSParser
from parsehub.provider_api.bilibili import BiliAPI
from parsehub.provider_api.douyin import DouyinMobileCrawler, DouyinMobileDevice, DouyinWebCrawler
from parsehub.provider_api.weibo import (
    MediaType,
    MixMediaInfoItem,
    PicInfo,
    WeiboAPI,
    WeiboContent,
    WeiboTVContent,
)
from parsehub.provider_api.weixin import WX, WXItemShowType, _load_payload
from parsehub.types import ImageParseResult, VideoParseResult
from parsehub.utils.downloader import download as upstream_download
from parsehub.utils.helpers import UA, SecretCookie
from parsehub.utils.media_info import MediaInfoReader


def _params(fn) -> list[str]:
    return list(inspect.signature(fn).parameters)


def test_fork_parser_modules_import():
    """六个 fork 解析器 + hub 全部可导入（register=False 等类关键字契约）。"""
    from parsers.fork_bilibili import ForkBiliParse
    from parsers.fork_douyin import ForkDouyinParser
    from parsers.fork_pixiv import ForkPixivParser
    from parsers.fork_weibo import ForkWeiboParser
    from parsers.fork_weixin import ForkWeixinParser
    from parsers.fork_xhs import ForkXhsParser
    from parsers.hub import ForkParseHub

    for cls in (
        ForkBiliParse,
        ForkDouyinParser,
        ForkPixivParser,
        ForkWeiboParser,
        ForkWeixinParser,
        ForkXhsParser,
    ):
        assert issubclass(cls, BaseParser)
    assert issubclass(ForkParseHub, ParseHub)


def test_base_parser_contract():
    assert _params(BaseParser.__init__) == ["self", "proxy", "cookie"]
    assert _params(BaseParser._do_parse) == ["self", "raw_url"]
    assert isinstance(inspect.getattr_static(BaseParser, "match"), classmethod)
    assert _params(BaseParser.match) == ["text"]
    for attr in ("__platform__", "__match__", "__supported_type__"):
        assert hasattr(BaseParser, attr)
    # 实例属性：fork 解析器读 self.proxy / self.cookie.get_value()
    parser = XHSParser()
    assert parser.proxy is None
    assert isinstance(parser.cookie, SecretCookie)
    assert callable(parser.cookie.get_value)


def test_parse_hub_select_parser_contract():
    assert _params(ParseHub._select_parser) == ["self", "url"]
    assert _params(ParseHub.parse)[:2] == ["self", "url"]


def test_upstream_parser_classes_exist():
    for cls in (BiliParse, DouyinParser, WeiboParser, WXParser, XHSParser):
        assert issubclass(cls, BaseParser)
    assert issubclass(BiliVideoParseResult, VideoParseResult)
    assert DouyinApiResult is not None and DouyinMediaType is not None
    assert callable(parse_video_info)
    for cls in (BiliAPI, DouyinMobileCrawler, DouyinMobileDevice, DouyinWebCrawler, WeiboAPI, WeiboContent, WeiboTVContent, MixMediaInfoItem, PicInfo, MediaType):
        assert inspect.isclass(cls)


def test_weixin_private_api_contract():
    """fork_weixin 仍用上游私有 _load_payload / WX._parse_data，签名锁死。"""
    assert _params(_load_payload) == ["html"]
    assert _params(WX._parse_data) == ["html"]
    assert WXItemShowType.IMAGE is not None


def test_result_and_downloader_contract():
    assert _params(VideoParseResult.__init__) == ["self", "title", "video", "content"]
    assert _params(ImageParseResult.__init__) == ["self", "title", "photo", "content"]
    download_params = _params(VideoParseResult.download)
    for name in ("path", "callback", "proxy", "save_metadata", "connections", "concurrency"):
        assert name in download_params
    assert callable(upstream_download)
    assert isinstance(UA, str) and UA
    assert hasattr(MediaInfoReader, "read")


def test_xhs_no_name_mangled_dependency():
    """fork_xhs 已自有抓取：源码不得再出现 name-mangled 私有方法调用。"""
    from pathlib import Path

    source = Path("parsers/fork_xhs.py").read_text(encoding="utf-8")
    assert "_XHSAPI__" not in source
    assert "slideshow_image_urls =" not in source.replace("self.slideshow_image_urls =", "")
