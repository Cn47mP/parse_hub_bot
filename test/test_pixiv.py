# Pixiv 解析器测试：上游 parsehub 没有 Pixiv，这是项目新增平台。
#
# 行为约定（2026-12-12 生产机实测）：
# - ajax 接口拿标题/作者/原图，多页作品逐页原图全发；
# - 图片 CDN 拒绝数据中心 IP 直连，下载必须带 Referer 并走
#   PIXIV_PROXY（默认本机 WARP proxy 出口）；
# - R-18 需 .env 的 PIXIV_PHPSESSID，未配置时明确报错；
# - 动图（ugoira）帧包编成无音轨 mp4，按 TG 动图发送；
# - 小说只用富文本，正文标记转 markdown，嵌图降级为链接。
# 测试全部用假 ajax 响应，不跑真实 Pixiv 请求、不碰真实登录
# （ugoira 编码用真实 ffmpeg 合成小帧验证产物）。

import asyncio
import os
import shutil
import subprocess
import zipfile
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest

os.environ.setdefault("BOT_TOKEN", "123456:pixiv-test-token")
os.environ.setdefault("API_ID", "123456")
os.environ.setdefault("API_HASH", "pixiv-test-hash")

from parsehub import ParseHub
from parsehub.types import ContentUnavailableError, ImageParseResult, ParseError, RichTextParseResult
from parsehub.types.media_file import AniFile

import parsers.fork_pixiv as fork_pixiv
from parsers.fork_pixiv import (
    ForkPixivParser,
    PixivImageParseResult,
    PixivUgoiraParseResult,
    UgoiraRef,
    novel_markup_to_markdown,
)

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


def _mock_ajax(
    monkeypatch,
    illust: dict | None = None,
    pages: list[dict] | None = None,
    ugoira_meta: dict | None = None,
    novel: dict | None = None,
) -> AsyncMock:
    async def fake_fetch(path: str):
        if path.endswith("/pages"):
            return pages
        if path.endswith("/ugoira_meta"):
            return ugoira_meta
        if path.startswith("/ajax/novel/"):
            return novel
        return illust

    mock = AsyncMock(side_effect=fake_fetch)
    monkeypatch.setattr(ForkPixivParser, "_fetch_ajax", mock)
    return mock


def _ugoira_meta(n: int = 3, delay: int = 100) -> dict:
    return {
        "originalSrc": "https://i.pximg.net/img-zip-ugoira/img/2026/01/01/00/00/00/300000000_ugoira1920x1080.zip",
        "src": "https://i.pximg.net/img-zip-ugoira/img/2026/01/01/00/00/00/300000000_ugoira600x600.zip",
        "mime_type": "image/jpeg",
        "frames": [{"file": f"{i:06d}.jpg", "delay": delay} for i in range(n)],
    }


def _novel_body(**overrides) -> dict:
    body = {
        "id": "29861969",
        "title": "测试小说",
        "userName": "小说作者",
        "userId": "999",
        "xRestrict": 0,
        "coverUrl": "https://i.pximg.net/c/600x600/novel-cover-master/img/x.jpg",
        "tags": {"tags": [{"tag": "原创"}, {"tag": "短篇"}]},
        "content": "第一行。\n第二行。",
    }
    body.update(overrides)
    return body


# ---------- 链接匹配与平台识别 ----------


@pytest.mark.parametrize(
    "url",
    [
        "https://www.pixiv.net/artworks/100000000",
        "https://www.pixiv.net/en/artworks/100000000",
        "https://pixiv.net/artworks/100000000",
        "https://www.pixiv.net/i/100000000",
        "https://www.pixiv.net/member_illust.php?mode=medium&illust_id=100000000",
        "https://www.pixiv.net/novel/show.php?id=29861969",
        "https://www.pixiv.net/en/novel/show.php?id=29861969",
    ],
)
def test_match_pixiv_urls(url: str):
    assert ForkPixivParser.match(url)


@pytest.mark.parametrize(
    "url",
    [
        "https://www.pixiv.net/users/12345",
        "https://www.bilibili.com/video/BV1111111111/",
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


def test_parse_ugoira(monkeypatch):
    _mock_ajax(monkeypatch, _illust_body(illustType=2), ugoira_meta=_ugoira_meta(3, delay=120))
    result = asyncio.run(ForkPixivParser().parse("https://www.pixiv.net/artworks/300000000"))
    assert isinstance(result, PixivUgoiraParseResult)
    assert len(result.media) == 1
    ref = result.media[0]
    assert isinstance(ref, UgoiraRef)
    assert ref.ext == "mp4"
    assert ref.url.endswith("_ugoira1920x1080.zip")
    assert ref.frames == [("000000.jpg", 120), ("000001.jpg", 120), ("000002.jpg", 120)]
    assert "动图" in result.content


def test_parse_ugoira_no_frames_rejected(monkeypatch):
    _mock_ajax(monkeypatch, _illust_body(illustType=2), ugoira_meta={"originalSrc": "x", "frames": []})
    with pytest.raises(ParseError, match="没有可下载的帧包"):
        asyncio.run(ForkPixivParser().parse(ARTWORK_URL))


def test_ugoira_download_zip_streams_response(monkeypatch, tmp_path):
    # 回归：httpx.Response 不支持 async with，帧包下载曾在读 body 前
    # 直接 TypeError（生产日志 2026-12-25 ugoira 两轮重试首跳全挂）。
    # 用真实 httpx 客户端 + MockTransport 跑完整下载路径，含一跳重定向。
    payload = b"PK\x03\x04" + b"x" * 100
    calls = []

    def handler(request):
        calls.append(str(request.url))
        if len(calls) == 1:
            return httpx.Response(302, headers={"location": "https://i.pximg.net/y.zip"})
        return httpx.Response(200, content=payload, headers={"content-length": str(len(payload))})

    real_client = httpx.AsyncClient

    def fake_client(**kwargs):
        kwargs.pop("proxy", None)
        return real_client(transport=httpx.MockTransport(handler), **kwargs)

    monkeypatch.setattr(fork_pixiv.httpx, "AsyncClient", fake_client)
    dest = tmp_path / "ugoira.zip"
    asyncio.run(
        PixivUgoiraParseResult._download_zip(
            "https://i.pximg.net/x.zip",
            dest,
            proxy="socks5://127.0.0.1:40000",
            headers={},
            callback=None,
            callback_args=(),
            callback_kwargs=None,
        )
    )
    assert calls == ["https://i.pximg.net/x.zip", "https://i.pximg.net/y.zip"]
    assert dest.read_bytes() == payload


@pytest.mark.skipif(not shutil.which("ffmpeg"), reason="需要 ffmpeg")
def test_ugoira_download_encodes_mp4(monkeypatch, tmp_path):
    # 真实 ffmpeg 合成 3 帧小图打成帧包，验证编码产物：mp4、无音轨、时长对
    frames_dir = tmp_path / "frames"
    frames_dir.mkdir()
    zip_path = tmp_path / "ugoira.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        for i, color in enumerate(("red", "green", "blue")):
            frame = frames_dir / f"{i:06d}.jpg"
            subprocess.run(
                ["ffmpeg", "-y", "-f", "lavfi", "-i", f"color=c={color}:s=64x64", "-frames:v", "1", str(frame)],
                check=True,
                capture_output=True,
            )
            zf.write(frame, arcname=frame.name)

    async def fake_download_zip(url, dest, **kwargs):
        shutil.copy(zip_path, dest)

    monkeypatch.setattr(PixivUgoiraParseResult, "_download_zip", staticmethod(fake_download_zip))
    ref = UgoiraRef(
        url="https://i.pximg.net/x.zip",
        ext="mp4",
        width=64,
        height=64,
        frames=[(f"{i:06d}.jpg", 200) for i in range(3)],
    )
    result = PixivUgoiraParseResult(title="动图测试", photo=[ref])
    download = asyncio.run(result._do_download(output_dir=tmp_path / "out"))
    assert len(download.media) == 1
    ani = download.media[0]
    assert isinstance(ani, AniFile)
    assert ani.path.suffix == ".mp4" and ani.path.stat().st_size > 0
    # 帧包与解帧目录已清理
    assert not (tmp_path / "out" / "ugoira.zip").exists()
    assert not (tmp_path / "out" / "ugoira_frames").exists()
    probe = subprocess.run(
        [
            "ffprobe",
            "-v",
            "error",
            "-show_entries",
            "stream=codec_type,codec_name",
            "-show_entries",
            "format=duration",
            "-of",
            "default=noprint_wrappers=1",
            str(ani.path),
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert "codec_name=h264" in probe
    assert "codec_type=audio" not in probe
    duration = float(next(line.split("=")[1] for line in probe.splitlines() if line.startswith("duration=")))
    assert 0.4 < duration < 0.9  # 3 帧 × 200ms = 0.6s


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

    with pytest.raises(ContentUnavailableError, match="未配置 Pixiv 登录 cookie"):
        asyncio.run(ForkPixivParser()._fetch_ajax("/ajax/illust/100000000"))


def test_fetch_ajax_error_with_cookie_hints_setting(monkeypatch):
    monkeypatch.setattr(fork_pixiv, "_pixiv_phpsessid", lambda: "12345_fakehash")
    monkeypatch.setattr(fork_pixiv.httpx, "AsyncClient", _FakeClient)
    _FakeClient.response = _FakeResponse(200, {"error": True, "message": "该作品可能包含不适合所有年龄段的内容", "body": {}})

    with pytest.raises(ContentUnavailableError, match="开启 R-18 显示"):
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


# ---------- 小说（只用富文本） ----------


def test_extract_novel_id():
    assert ForkPixivParser._extract_novel_id("https://www.pixiv.net/novel/show.php?id=29861969") == "29861969"
    assert ForkPixivParser._extract_novel_id(ARTWORK_URL) is None


def test_parse_novel_rich_text_only(monkeypatch):
    _mock_ajax(monkeypatch, novel=_novel_body())
    result = asyncio.run(ForkPixivParser().parse("https://www.pixiv.net/novel/show.php?id=29861969"))
    assert isinstance(result, RichTextParseResult)
    assert result.title == "测试小说"
    assert result.media is None
    assert "作者：小说作者" in result.markdown_content
    assert "小说" in result.markdown_content
    assert "#原创" in result.markdown_content
    assert "第一行。" in result.markdown_content
    assert "第二行。" in result.markdown_content
    # 封面 pximg 热链不进正文
    assert "pximg" not in result.markdown_content


def test_parse_novel_r18_marked(monkeypatch):
    monkeypatch.setattr(fork_pixiv, "_pixiv_phpsessid", lambda: "12345_fakehash")
    _mock_ajax(monkeypatch, novel=_novel_body(xRestrict=1))
    result = asyncio.run(ForkPixivParser().parse("https://www.pixiv.net/novel/show.php?id=29861969"))
    assert "R-18" in result.markdown_content


def test_parse_novel_empty_rejected(monkeypatch):
    _mock_ajax(monkeypatch, novel=_novel_body(content="  \n "))
    with pytest.raises(ParseError, match="正文为空"):
        asyncio.run(ForkPixivParser().parse("https://www.pixiv.net/novel/show.php?id=29861969"))


@pytest.mark.parametrize(
    ("markup", "expected"),
    [
        ("第一段。\n第二段。", "第一段。\n\n第二段。"),
        ("[chapter:第一章]\n正文。", "## 第一章\n\n正文。"),
        ("前文[newpage]后文", "前文\n\n---\n\n后文"),
        ("见[[jumpuri:官网 > https://example.com]]。", "见[官网](https://example.com)。"),
        ("看图[pixivimage:100000000]。", "看图[插图](https://www.pixiv.net/artworks/100000000)。"),
        ("看图[pixivimage:100000000-2]。", "看图[插图](https://www.pixiv.net/artworks/100000000)。"),
        ("图[uploadedimage:12345]文", "图[图片 12345]文"),
        ("[rb:漢字 > かんじ]を読む", "漢字（かんじ）を読む"),
        ("[[emphasismark:強調 > ﹅]]する", "強調する"),
        ("本文[footnote:注釈]です", "本文（注：注釈）です"),
        ("[[jump:2]]次へ", "次へ"),
    ],
)
def test_novel_markup_to_markdown(markup: str, expected: str):
    assert novel_markup_to_markdown(markup) == expected


def test_fetch_ajax_403_retryable_not_login_gate(monkeypatch):
    # E3: 403 含糊（出口被挡/登录门禁）给重试，不判永久
    from services.parser import is_permanent_failure

    monkeypatch.setattr(fork_pixiv, "_pixiv_phpsessid", lambda: "12345_fakehash")
    monkeypatch.setattr(fork_pixiv.httpx, "AsyncClient", _FakeClient)
    _FakeClient.response = _FakeResponse(403, {})
    with pytest.raises(ParseError) as exc_info:
        asyncio.run(ForkPixivParser()._fetch_ajax("/ajax/illust/100000000"))
    assert not is_permanent_failure(exc_info.value)
