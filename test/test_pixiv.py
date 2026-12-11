# Pixiv 解析器测试：上游 parsehub 没有 Pixiv，这是项目新增平台。
#
# 行为约定（2026-12-12 生产机实测）：
# - ajax 接口拿标题/作者/原图，多页作品逐页原图全发；
# - 图片 CDN 拒绝数据中心 IP 直连，下载必须带 Referer 并走
#   PIXIV_PROXY（默认本机 WARP proxy 出口）；
# - R-18 需 .env 的 PIXIV_PHPSESSID，未配置时明确报错；
# - 动图（ugoira）暂不支持，明确报错。
# 测试全部用假 ajax 响应，不跑真实 Pixiv 请求、不碰真实登录。

import asyncio
import os
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

os.environ.setdefault("BOT_TOKEN", "123456:pixiv-test-token")
os.environ.setdefault("API_ID", "123456")
os.environ.setdefault("API_HASH", "pixiv-test-hash")

from parsehub import ParseHub
from parsehub.types import ImageParseResult, ParseError

import parsers.fork_pixiv as fork_pixiv
from parsers.fork_pixiv import ForkPixivParser, PixivImageParseResult

ARTWORK_URL = "https://www.pixiv.net/artworks/100000000"


def _illust_body(**overrides) -> dict:
    body = {
        "illustTitle": "测试标题",
        "userName": "测试作者",
        "userId": "12345",
        "pageCount": 1,
        "illustType": 0,
        "xRestrict": 0,
        "width": 1200,
        "height": 1600,
        "urls": {"original": "https://i.pximg.net/img-original/img/2022/07/26/02/35/50/100000000_p0.jpg"},
        "tags": {"tags": [{"tag": "原创"}, {"tag": "风景"}]},
    }
    body.update(overrides)
    return body


def _pages_body(n: int) -> list[dict]:
    return [
        {
            "urls": {"original": f"https://i.pximg.net/img-original/img/2026/01/01/00/00/00/200000000_p{i}.png"},
            "width": 1000 + i,
            "height": 1400,
        }
        for i in range(n)
    ]


def _mock_ajax(monkeypatch, illust: dict, pages: list[dict] | None = None) -> AsyncMock:
    async def fake_fetch(path: str):
        if path.endswith("/pages"):
            return pages
        return illust

    mock = AsyncMock(side_effect=fake_fetch)
    monkeypatch.setattr(ForkPixivParser, "_fetch_ajax", mock)
    return mock


# ---------- 链接匹配与平台识别 ----------


@pytest.mark.parametrize(
    "url",
    [
        "https://www.pixiv.net/artworks/100000000",
        "https://www.pixiv.net/en/artworks/100000000",
        "https://pixiv.net/artworks/100000000",
        "https://www.pixiv.net/i/100000000",
        "https://www.pixiv.net/member_illust.php?mode=medium&illust_id=100000000",
    ],
)
def test_match_pixiv_urls(url: str):
    assert ForkPixivParser.match(url)


@pytest.mark.parametrize(
    "url",
    [
        "https://www.pixiv.net/users/12345",
        "https://www.bilibili.com/video/BV1YuCFzEEvg/",
        "https://example.com/artworks/100000000",
    ],
)
def test_no_match_other_urls(url: str):
    assert not ForkPixivParser.match(url)


def test_platform_recognised_by_service():
    from services.parser import ParseService

    platform = ParseService().get_platform_or_none(ARTWORK_URL)
    assert platform is not None
    assert platform.id == "pixiv"
    assert platform.display_name == "Pixiv"
    assert str(platform) == "Pixiv"


def test_platform_listed_in_get_platforms():
    # 注册进 registry 后 /help 平台表、设置页能看到 Pixiv
    assert any(p["id"] == "pixiv" and p["name"] == "Pixiv" for p in ParseHub().get_platforms())


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://www.pixiv.net/artworks/100000000", "100000000"),
        ("https://www.pixiv.net/en/artworks/100000000", "100000000"),
        ("https://www.pixiv.net/i/100000000", "100000000"),
        ("https://www.pixiv.net/member_illust.php?mode=medium&illust_id=100000000", "100000000"),
        ("https://www.pixiv.net/users/12345", None),
    ],
)
def test_extract_illust_id(url: str, expected: str | None):
    assert ForkPixivParser._extract_illust_id(url) == expected


# ---------- 解析结果组装 ----------


def test_parse_single_page(monkeypatch):
    _mock_ajax(monkeypatch, _illust_body())
    result = asyncio.run(ForkPixivParser().parse(ARTWORK_URL))
    assert isinstance(result, PixivImageParseResult)
    assert result.title == "测试标题"
    assert result.platform.id == "pixiv"
    assert len(result.media) == 1
    ref = result.media[0]
    assert ref.url.endswith("100000000_p0.jpg")
    assert ref.ext == "jpg"
    assert (ref.width, ref.height) == (1200, 1600)
    assert "作者：测试作者" in result.content
    assert "#原创" in result.content and "#风景" in result.content
    assert "R-18" not in result.content


def test_parse_multi_page(monkeypatch):
    _mock_ajax(monkeypatch, _illust_body(pageCount=3), pages=_pages_body(3))
    result = asyncio.run(ForkPixivParser().parse("https://www.pixiv.net/artworks/200000000"))
    assert len(result.media) == 3
    assert [r.ext for r in result.media] == ["png"] * 3
    assert result.media[2].url.endswith("_p2.png")
    assert "共3P" in result.content


def test_parse_r18_marked(monkeypatch):
    monkeypatch.setattr(fork_pixiv, "_pixiv_phpsessid", lambda: "12345_fakehash")
    _mock_ajax(monkeypatch, _illust_body(xRestrict=1))
    result = asyncio.run(ForkPixivParser().parse(ARTWORK_URL))
    assert "R-18" in result.content
    assert "R-18G" not in result.content


def test_parse_r18g_marked(monkeypatch):
    monkeypatch.setattr(fork_pixiv, "_pixiv_phpsessid", lambda: "12345_fakehash")
    _mock_ajax(monkeypatch, _illust_body(xRestrict=2))
    result = asyncio.run(ForkPixivParser().parse(ARTWORK_URL))
    assert "R-18G" in result.content


def test_parse_ugoira_rejected(monkeypatch):
    _mock_ajax(monkeypatch, _illust_body(illustType=2))
    with pytest.raises(ParseError, match="ugoira"):
        asyncio.run(ForkPixivParser().parse(ARTWORK_URL))


def test_parse_no_original_rejected(monkeypatch):
    _mock_ajax(monkeypatch, _illust_body(urls={}))
    with pytest.raises(ParseError, match="没有可下载的原图"):
        asyncio.run(ForkPixivParser().parse(ARTWORK_URL))


# ---------- ajax 请求层（cookie / 错误翻译） ----------


class _FakeResponse:
    def __init__(self, status_code: int, payload: dict):
        self.status_code = status_code
        self._payload = payload

    def json(self) -> dict:
        return self._payload


class _FakeClient:
    """假 httpx.AsyncClient：记录构造参数，返回固定响应。"""

    last_kwargs: dict = {}
    response = _FakeResponse(200, {"error": False, "message": "", "body": {}})

    def __init__(self, **kwargs):
        type(self).last_kwargs = kwargs

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def get(self, url: str):
        type(self).last_url = url
        return type(self).response


def test_fetch_ajax_sends_cookie_and_proxy(monkeypatch):
    monkeypatch.setattr(fork_pixiv, "_pixiv_phpsessid", lambda: "12345_fakehash")
    monkeypatch.setattr(fork_pixiv, "_pixiv_proxy", lambda: "socks5://127.0.0.1:40000")
    monkeypatch.setattr(fork_pixiv.httpx, "AsyncClient", _FakeClient)
    _FakeClient.response = _FakeResponse(200, {"error": False, "message": "", "body": {"ok": True}})

    body = asyncio.run(ForkPixivParser()._fetch_ajax("/ajax/illust/100000000"))
    assert body == {"ok": True}
    assert _FakeClient.last_kwargs["cookies"] == {"PHPSESSID": "12345_fakehash"}
    assert _FakeClient.last_kwargs["proxy"] == "socks5://127.0.0.1:40000"
    assert _FakeClient.last_kwargs["headers"]["Referer"] == "https://www.pixiv.net/"


def test_fetch_ajax_no_cookie_when_unconfigured(monkeypatch):
    monkeypatch.setattr(fork_pixiv, "_pixiv_phpsessid", lambda: None)
    monkeypatch.setattr(fork_pixiv.httpx, "AsyncClient", _FakeClient)
    _FakeClient.response = _FakeResponse(200, {"error": False, "message": "", "body": {}})

    asyncio.run(ForkPixivParser()._fetch_ajax("/ajax/illust/100000000"))
    assert _FakeClient.last_kwargs["cookies"] == {}


def test_fetch_ajax_error_without_cookie_hints_login(monkeypatch):
    monkeypatch.setattr(fork_pixiv, "_pixiv_phpsessid", lambda: None)
    monkeypatch.setattr(fork_pixiv.httpx, "AsyncClient", _FakeClient)
    _FakeClient.response = _FakeResponse(200, {"error": True, "message": "该作品可能包含不适合所有年龄段的内容", "body": {}})

    with pytest.raises(ParseError, match="未配置 Pixiv 登录 cookie"):
        asyncio.run(ForkPixivParser()._fetch_ajax("/ajax/illust/100000000"))


def test_fetch_ajax_error_with_cookie_hints_setting(monkeypatch):
    monkeypatch.setattr(fork_pixiv, "_pixiv_phpsessid", lambda: "12345_fakehash")
    monkeypatch.setattr(fork_pixiv.httpx, "AsyncClient", _FakeClient)
    _FakeClient.response = _FakeResponse(200, {"error": True, "message": "该作品可能包含不适合所有年龄段的内容", "body": {}})

    with pytest.raises(ParseError, match="开启 R-18 显示"):
        asyncio.run(ForkPixivParser()._fetch_ajax("/ajax/illust/100000000"))


# ---------- 下载阶段注入 Referer + 代理 ----------


def _capture_super_download(monkeypatch) -> dict:
    captured: dict = {}

    async def fake_super(self, **kwargs):
        captured.update(kwargs)
        return "downloaded"

    monkeypatch.setattr(ImageParseResult, "_do_download", fake_super)
    return captured


def test_download_injects_referer_and_warp_proxy(monkeypatch):
    monkeypatch.setattr(fork_pixiv, "_pixiv_proxy", lambda: "socks5://127.0.0.1:40000")
    captured = _capture_super_download(monkeypatch)
    result = PixivImageParseResult(title="t", photo=["https://i.pximg.net/x_p0.jpg"])
    asyncio.run(result._do_download(output_dir=Path("/tmp")))
    assert captured["proxy"] == "socks5://127.0.0.1:40000"
    assert captured["headers"]["Referer"] == "https://www.pixiv.net/"
    assert "User-Agent" in captured["headers"]


def test_download_explicit_proxy_wins(monkeypatch):
    monkeypatch.setattr(fork_pixiv, "_pixiv_proxy", lambda: "socks5://127.0.0.1:40000")
    captured = _capture_super_download(monkeypatch)
    result = PixivImageParseResult(title="t", photo=["https://i.pximg.net/x_p0.jpg"])
    asyncio.run(result._do_download(output_dir=Path("/tmp"), proxy="http://127.0.0.1:7890"))
    assert captured["proxy"] == "http://127.0.0.1:7890"
