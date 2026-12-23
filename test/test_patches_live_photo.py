# 对应计划「三个 parsehub 补丁」一节：补丁已消除，修正按“合进项目”的要求分两层：
# - 能在项目流程里修的搬进了 services/parser.py（ParseService 入口清洗分享文案、
#   返回后 normalize_parse_result 修正实况照片 ext）；
# - 必须在上游 parse 内部生效的留在项目自有的解析器 parsers/fork_*.py
#   （B 站 buvid、抖音实况原图、微博 API 层字典清洗与实况 largest），
#   它们是永久正式实现，不是等上游修好就删的临时补丁。
# 这里钉住两层的行为；另保留两个“上游原版复现 bug”的测试，说明项目解析器为什么存在；
# 它们直接调上游类，与项目解析器逻辑无关。

import asyncio
from copy import deepcopy
from typing import Any

import pytest
from parsehub.parsers.parser.douyin import DouyinApiResult
from parsehub.provider_api.weibo import PicInfo, WeiboContent
from parsehub.types import ImageParseResult, ImageRef, LivePhotoRef
from parsehub.utils.helpers import SecretCookie

from parsers.fork_bilibili import ForkBiliAPI, ForkBiliParse
from parsers.fork_douyin import ForkDouyinApiResult, ForkDouyinParser, _pick_image_url
from parsers.fork_weibo import ForkWeiboParser, live_photo_static_url
from parsers.hub import ForkParseHub
from services.parser import (
    ParseService,
    extract_ascii_url,
    live_photo_ext,
    normalize_parse_result,
    sanitize_share_text,
)

# --- 抖音 -------------------------------------------------------------------


def _live_image() -> dict[str, Any]:
    return {
        "url_list": [
            "https://example.com/img.heic",
            "https://example.com/img.jpeg",
        ],
        "width": 1440,
        "height": 1920,
        "video": {
            "is_bytevc1": 0,
            "play_addr": {"url_list": ["https://example.com/v.mp4"], "width": 720, "height": 1280},
            "cover": {"url_list": ["https://example.com/cover-540x720.jpg"]},
            "duration": 5,
        },
    }


def test_douyin_pick_image_url_prefers_jpeg() -> None:
    assert _pick_image_url({"url_list": ["https://x/a.heic", "https://x/b.jpeg"]}) == "https://x/b.jpeg"
    assert _pick_image_url({"url_list": ["https://x/a.heic"]}) == "https://x/a.heic"
    assert _pick_image_url({"url_list": []}) == ""
    assert _pick_image_url({}) == ""


def test_douyin_unpatched_live_photo_uses_cover_thumb() -> None:
    """未修的上游原版行为：实况静态图取视频封面（540x720），是 fork 要修的 bug。"""
    orig = DouyinApiResult.__dict__["_parse_images"].__func__
    result = orig(DouyinApiResult, [_live_image()], "desc")

    assert len(result.image_list) == 1
    ref = result.image_list[0]
    assert isinstance(ref, LivePhotoRef)
    assert ref.url == "https://example.com/cover-540x720.jpg"
    assert (ref.width, ref.height) == (720, 1280)


def test_douyin_fork_live_photo_uses_hires_image() -> None:
    """fork 行为：实况静态图取图片自身的 url_list 原图（1440x1920 jpeg）。"""
    result = ForkDouyinApiResult._parse_images([_live_image()], "desc")

    assert len(result.image_list) == 1
    ref = result.image_list[0]
    assert isinstance(ref, LivePhotoRef)
    assert ref.url == "https://example.com/img.jpeg"
    assert ref.video_url == "https://example.com/v.mp4"
    assert (ref.width, ref.height) == (1440, 1920)
    assert ref.duration == 5


def test_douyin_fork_plain_images_use_hires() -> None:
    images = [
        {"url_list": ["https://x/a.heic", "https://x/a.jpeg"], "width": 100, "height": 100},
        {"url_list": ["https://x/b.jpg"], "width": 200, "height": 200},
    ]
    result = ForkDouyinApiResult._parse_images(images, "desc")

    assert [r.url for r in result.image_list] == ["https://x/a.jpeg", "https://x/b.jpg"]
    assert all(isinstance(r, ImageRef) for r in result.image_list)


def test_douyin_fork_mixed_live_and_plain() -> None:
    images = [
        _live_image(),
        {"url_list": ["https://x/plain.jpeg"], "width": 800, "height": 600},
    ]
    result = ForkDouyinApiResult._parse_images(images, "desc")

    assert isinstance(result.image_list[0], LivePhotoRef)
    assert isinstance(result.image_list[1], ImageRef)
    assert result.image_list[1].url == "https://x/plain.jpeg"


def test_douyin_fork_parse_dispatches_to_hires() -> None:
    """ForkDouyinApiResult.parse 走重写后的 _parse_images（classmethod 分发）。"""
    result = ForkDouyinApiResult.parse({"aweme_detail": {"desc": "d", "images": [_live_image()]}})

    assert len(result.image_list) == 1
    assert result.image_list[0].url == "https://example.com/img.jpeg"


def test_fork_douyin_parser_fetch_uses_fork_result(monkeypatch) -> None:
    """ForkDouyinParser._fetch_api_result 用 ForkDouyinApiResult 解析（桩掉网络层）。"""

    class FakeWebCrawler:
        def __init__(self, *, proxy=None, cookie=None) -> None:
            pass

        async def parse(self, raw_url: str) -> dict:
            return {"aweme_detail": {"desc": "d", "images": [_live_image()]}}

    monkeypatch.setattr("parsers.fork_douyin.DouyinWebCrawler", FakeWebCrawler)
    result = asyncio.run(
        ForkDouyinParser(cookie=SecretCookie("a=b"))._fetch_api_result("https://www.douyin.com/video/123")
    )

    assert isinstance(result, ForkDouyinApiResult)
    assert result.image_list[0].url == "https://example.com/img.jpeg"


def test_fork_hub_selects_fork_douyin_parser() -> None:
    assert ForkParseHub().get_parser("https://www.douyin.com/video/123456") is ForkDouyinParser


# --- 微博 -------------------------------------------------------------------


def _pic_info(pic_type: str) -> PicInfo:
    return PicInfo.parse(
        {
            "pic_id": "1",
            "type": pic_type,
            "thumbnail": {"url": "https://x/thumb-135x180.jpg"},
            "largest": {"url": "https://x/large-2048.jpg", "width": 2048, "height": 2227},
            "video": "https://x/v.mp4",
        }
    )


def test_weibo_live_photo_static_image_uses_largest() -> None:
    """fork 行为：实况照片的静态图取 largest 全尺寸，而不是 135x180 缩略图。"""
    assert live_photo_static_url(_pic_info("livephoto")) == "https://x/large-2048.jpg"


def test_weibo_photo_thumb_unchanged() -> None:
    """普通图片不受影响：静态图仍是缩略图。"""
    assert live_photo_static_url(_pic_info("pic")) == "https://x/thumb-135x180.jpg"


def test_weibo_live_photo_ext_from_real_image_suffix() -> None:
    assert live_photo_ext("https://x/a.jpg") == "jpg"
    assert live_photo_ext("https://x/a.jpeg") == "jpeg"
    assert live_photo_ext("https://x/a.png?x=1") == "png"
    assert live_photo_ext("https://x/a.webp") == "webp"
    assert live_photo_ext("https://x/a.mov") == "mov"
    assert live_photo_ext(None) == "mov"


def test_weibo_fork_parser_builds_live_photo_with_hires(monkeypatch) -> None:
    """fork 解析器层：_do_parse 构造的 LivePhotoRef 用 largest 图；
    ext 仍写上游默认值 "mov"，真正的 ext 由项目层修正。

    用桩 ForkWeiboAPI.parse 代替真实网络请求，只验证 fork 解析器本身的构造逻辑。
    """
    raw = {
        "id": "123",
        "text_raw": "hello",
        "pic_infos": {
            "0": {
                "pic_id": "0",
                "type": "livephoto",
                "thumbnail": {"url": "https://x/thumb-135x180.jpg"},
                "largest": {"url": "https://x/large-2048.jpg", "width": 2048, "height": 2227},
                "video": "https://x/v.mp4",
            }
        },
    }
    content = WeiboContent.parse(deepcopy(raw))

    async def fake_parse(self: Any, url: str) -> Any:
        return content

    monkeypatch.setattr("parsers.fork_weibo.ForkWeiboAPI.parse", fake_parse)
    result = asyncio.run(ForkWeiboParser()._do_parse("https://weibo.com/x"))

    assert isinstance(result, ImageParseResult)
    assert len(result.media) == 1
    ref = result.media[0]
    assert isinstance(ref, LivePhotoRef)
    assert ref.url == "https://x/large-2048.jpg"
    assert ref.video_url == "https://x/v.mp4"
    # 解析器层保留上游的 ext 默认值，修正发生在项目层（下一条测试）。
    assert ref.ext == "jpg"  # 批次 E：解析器层按后缀定 ext

    normalized = normalize_parse_result(result)
    assert normalized.media[0].ext == "jpg"


def test_normalize_parse_result_only_fixes_mov_live_photos() -> None:
    """normalize 只修 ext == "mov" 且静态图 url 确实是图片后缀的实况照片。

    - ext 已是 "jpg" 的不动（抖音实况默认就是 "jpg"，不能被盖掉）；
    - url 没有图片后缀的也不动，保留 "mov"（宁可不修，不修错）；
    - 非实况媒体不动；没有 media 的结果不崩。
    """
    from parsehub.types import ImageRef, MultimediaParseResult, RichTextParseResult, VideoRef

    douyin_ref = LivePhotoRef(url="https://x/cover-540x720.jpg", ext="jpg", video_url="https://x/v.mp4")
    no_suffix_ref = LivePhotoRef(url="https://x/no-suffix", ext="mov", video_url="https://x/v.mp4")
    fixed_ref = LivePhotoRef(url="https://x/thumb-135x180.jpg", ext="mov", video_url="https://x/v.mp4")
    result = MultimediaParseResult(
        content="c",
        media=[
            douyin_ref,
            no_suffix_ref,
            fixed_ref,
            ImageRef(url="https://x/a.jpg"),
            VideoRef(url="https://x/v.mp4"),
        ],
    )

    normalize_parse_result(result)

    assert douyin_ref.ext == "jpg"
    assert no_suffix_ref.ext == "mov"
    assert fixed_ref.ext == "jpg"

    assert normalize_parse_result(RichTextParseResult(title="t")).title == "t"


def test_fork_hub_selects_fork_weibo_parser() -> None:
    assert ForkParseHub().get_parser("https://weibo.com/1234567890/Abcdef123") is ForkWeiboParser


# --- B 站（无实况补丁；钉 buvid 指纹与短链中文剥离） --------------------------


def test_bili_extract_ascii_url_strips_cjk_suffix() -> None:
    """fork 行为：b23.tv 短链后粘连的中文标题被剥离，只留纯 ASCII 链接。"""
    assert extract_ascii_url("https://b23.tv/Aa1Bb2C【视频标题】") == "https://b23.tv/Aa1Bb2C"
    assert extract_ascii_url("看这个 https://b23.tv/Aa1Bb2C 很不错") == "https://b23.tv/Aa1Bb2C"
    assert extract_ascii_url("") == ""
    assert extract_ascii_url("没有链接") == ""


def test_bili_sanitize_keeps_bare_bvid() -> None:
    """提取不到链接的输入原样透传，裸 BV 号仍交给 BiliParse 处理。"""
    assert sanitize_share_text("BV1xx4111117") == "BV1xx4111117"
    assert sanitize_share_text("") == ""


def test_fork_hub_selects_fork_bili_parser_for_glued_share_text() -> None:
    """粘连中文的 b23.tv 分享经项目入口清洗后仍选中 fork 解析器。

    清洗发生在 ParseService（项目层），不在 hub 里：hub 只负责按
    解析器优先选用。直接调 hub 传脏文案不在保证范围内。
    """
    svc = ParseService()
    platform = svc.get_platform_or_none("https://b23.tv/Aa1Bb2C【视频标题】")
    assert platform is not None and platform.id == "bilibili"
    assert svc.get_platform_or_none("https://www.bilibili.com/video/BV1xx4111117") is not None
    assert svc.get_platform_or_none("https://example.com/不支持") is None
    assert svc.get_platform_or_none(None) is None
    assert ForkParseHub().get_parser("https://www.bilibili.com/video/BV1xx4111117") is ForkBiliParse


class _FakeResp:
    def __init__(self, status_code: int = 200) -> None:
        self.status_code = status_code

    def json(self) -> dict:
        return {"code": 0, "data": {}}

    def raise_for_status(self) -> None:
        return None


class _FakeClient:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def get(self, url: str, *, params: dict | None = None, cookies: dict | None = None) -> _FakeResp:
        self.calls.append({"url": url, "params": params, "cookies": cookies})
        return _FakeResp()


def _fake_bili_api(monkeypatch, status_code: int = 200) -> tuple[ForkBiliAPI, _FakeClient]:
    client = _FakeClient()
    if status_code != 200:

        async def get_412(self, url: str, *, params=None, cookies=None) -> _FakeResp:
            return _FakeResp(status_code)

        monkeypatch.setattr(_FakeClient, "get", get_412)

    async def fake_get_buvid() -> tuple[str, str]:
        return ("b3-value", "b4-value")

    api = ForkBiliAPI()
    monkeypatch.setattr(api, "get_buvid", fake_get_buvid)
    monkeypatch.setattr(api, "_get_client", lambda: client)
    return api, client


def test_bili_get_video_info_sends_buvid(monkeypatch) -> None:
    """fork 行为：请求视频详情时带上 buvid3/buvid4 指纹，绕过 412 风控。"""
    api, client = _fake_bili_api(monkeypatch)

    result = asyncio.run(api.get_video_info("https://www.bilibili.com/video/BV1xx4111117"))

    assert result == {"code": 0, "data": {}}
    assert client.calls[0]["url"] == "https://api.bilibili.com/x/web-interface/view/detail"
    assert client.calls[0]["params"] == {"bvid": "BV1xx4111117"}
    assert client.calls[0]["cookies"] == {"buvid3": "b3-value", "buvid4": "b4-value"}


def test_bili_get_video_info_412_raises(monkeypatch) -> None:
    api, _ = _fake_bili_api(monkeypatch, status_code=412)

    with pytest.raises(Exception, match="安全风控"):
        asyncio.run(api.get_video_info("https://www.bilibili.com/video/BV1xx4111117"))


def test_bili_get_video_info_invalid_url(monkeypatch) -> None:
    api, _ = _fake_bili_api(monkeypatch)
    monkeypatch.setattr(api, "get_bvid", lambda url: None)

    from parsehub.errors import InvalidUrlError

    with pytest.raises(InvalidUrlError):
        asyncio.run(api.get_video_info("https://example.com/x"))


def test_fork_bili_parse_uses_fork_api(monkeypatch) -> None:
    """ForkBiliParse.bili_api_parse 走 ForkBiliAPI（桩掉三处网络调用）。"""
    video_info = {
        "data": {
            "View": {
                "title": "t",
                "desc": "d",
                "pic": "https://x/pic.jpg",
                "cid": 1,
                "duration": 60,
                "dimension": {"width": 1920, "height": 1080},
                "pages": [
                    {"page": 1, "cid": 1, "duration": 60, "dimension": {"width": 1920, "height": 1080}},
                ],
            }
        }
    }
    playurl = {"data": {"durl": [{"url": "https://x/v.mp4", "backup_url": []}]}}

    async def fake_get_video_info(self, url: str) -> dict:
        return video_info

    async def fake_get_buvid(self) -> tuple[str, str]:
        return ("b3", "b4")

    async def fake_get_video_playurl(self, url: str, cid: int, b3: str, b4: str) -> dict:
        return playurl

    monkeypatch.setattr(ForkBiliAPI, "get_video_info", fake_get_video_info)
    monkeypatch.setattr(ForkBiliAPI, "get_buvid", fake_get_buvid)
    monkeypatch.setattr(ForkBiliAPI, "get_video_playurl", fake_get_video_playurl)

    result = asyncio.run(ForkBiliParse().bili_api_parse("https://www.bilibili.com/video/BV1xx4111117"))

    assert result.title == "t"
    assert result.media.url == "https://x/v.mp4"
    assert result.media.duration == 60


# --- ParseService 网关：入口清洗 + 结果修正 -------------------------------
# fork 优先的落地点：脏文案在项目层洗干净才交给上游（上游看不到脏输入），
# 实况 ext 在上游返回后、下载前由项目层修正（修好的值一定最终生效）。


class _StubHub:
    """记录收到的 url 的假 ParseHub，只返回 canned 结果。"""

    def __init__(self, result: Any = None) -> None:
        self.seen_parse: list[str] = []
        self.seen_raw_url: list[str] = []
        self.result = result

    def get_platform(self, url: str) -> Any:
        from parsehub import ParseHub

        return ParseHub().get_platform(url)

    async def parse(self, url: str, *, proxy: Any = None, cookie: Any = None) -> Any:
        self.seen_parse.append(url)
        return self.result

    async def get_raw_url(self, url: str, proxy: Any = None, clean_all: bool = True) -> str:
        self.seen_raw_url.append(url)
        return url


class _StubCfg:
    def roll_cookie(self, platform_id: str, exclude: Any = None) -> None:
        return None

    def cookie_values(self, platform_id: str) -> list:
        return []

    def roll_parser_proxy(self, platform_id: str) -> None:
        return None


class _StubCookieHealth:
    def __init__(self) -> None:
        self.successes: list[str] = []

    def record_success(self, cookie: str, platform_id: str = "") -> None:
        self.successes.append(cookie)

    def record_failure(self, *args: Any, **kwargs: Any) -> None:
        pass

    def is_alerted(self, cookie: str, platform_id: str = "") -> bool:
        return False


def _stubbed_service(monkeypatch: Any, result: Any = None) -> tuple[ParseService, _StubHub]:
    svc = ParseService()
    hub = _StubHub(result)
    monkeypatch.setattr(svc, "parser", hub)
    monkeypatch.setattr("services.parser.pl_cfg", _StubCfg())
    monkeypatch.setattr("services.parser.cookie_health", _StubCookieHealth())
    return svc, hub


def test_parse_service_cleans_input_and_normalizes_result(monkeypatch) -> None:
    """网关保证：脏文案清洗后才交给上游；返回结果的实况 ext 已修正。"""
    from parsehub.types import MultimediaParseResult

    ref = LivePhotoRef(url="https://x/thumb-135x180.jpg", ext="mov", video_url="https://x/v.mp4")
    result = MultimediaParseResult(content="c", media=[ref])
    svc, hub = _stubbed_service(monkeypatch, result)

    out = asyncio.run(svc.parse("https://b23.tv/Aa1Bb2C【视频标题】"))

    assert hub.seen_parse == ["https://b23.tv/Aa1Bb2C"]
    assert out is result
    assert ref.ext == "jpg"


def test_parse_service_get_raw_url_cleans_input(monkeypatch) -> None:
    svc, hub = _stubbed_service(monkeypatch)

    out = asyncio.run(svc.get_raw_url("https://b23.tv/Aa1Bb2C【视频标题】"))

    assert hub.seen_raw_url == ["https://b23.tv/Aa1Bb2C"]
    assert out == "https://b23.tv/Aa1Bb2C"


def test_parse_service_test_cookie_cleans_input(monkeypatch) -> None:
    from parsehub.types import MultimediaParseResult

    svc, hub = _stubbed_service(monkeypatch, MultimediaParseResult(content="c", media=[]))

    asyncio.run(svc.test_cookie("https://b23.tv/Aa1Bb2C【视频标题】", "a=b"))

    assert hub.seen_parse == ["https://b23.tv/Aa1Bb2C"]
