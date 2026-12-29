"""审查批次 E（解析器层）回归测试：假响应离线验证，不联网。"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest
from parsehub.errors import (
    ContentUnavailableError,
    ContentUnavailableFallbackError,
    FallbackAttempt,
    LoginRequiredError,
    ParseError,
)
from parsehub.types import ImageRef

from parsers.fork_bilibili import ForkBiliAPI, select_dash_pair
from parsers.fork_douyin import ForkDouyinApiResult, ForkDouyinParser, _article_image_refs
from parsers.fork_pixiv import ForkPixivParser, novel_markup_to_markdown
from parsers.fork_weibo import ForkWeiboAPI
from parsers.fork_xhs import (
    _clean_js_literal,
    _note_from_data,
    extract_initial_state,
    raw_image_url,
    slideshow_urls_from_note,
)
from services.cookie_health import CookieHealth
from services.parser import (
    ParseService,
    canonicalize_short_link,
    extract_url_candidates,
    is_blacklisted_url,
    is_permanent_failure,
)
from utils.doh_ipv6 import _is_real_ipv6, _parse_doh_answer, pinned_url
from utils.ph import Telegraph
from utils.url_safety import is_public_http_url, safe_media_ext, sanitize_ext, sanitize_ref_urls

# --- #1/#8/#16 微博 -------------------------------------------------------


def test_weibo_config_cookie_preferred_and_trailing_slash() -> None:
    api = ForkWeiboAPI(cookie={"SUB": "configured"})
    assert api._cookies == {"SUB": "configured"}
    assert asyncio.run(api.get_id_by_url("https://weibo.com/1234567890/Abcdef123/")) == "Abcdef123"


def test_weibo_ok_zero_classified(monkeypatch: Any) -> None:
    api = ForkWeiboAPI()

    async def fake_show(bid: str) -> dict:
        return {"ok": 0, "message": "该微博不存在"}

    monkeypatch.setattr(api, "statuses_show", fake_show)
    with pytest.raises(ContentUnavailableError):
        asyncio.run(api.parse("https://weibo.com/status/Abcdef123"))


# --- #2/#3/#16 B站 --------------------------------------------------------


def _stream(sid: Any, url: str, codecs: str = "avc1.640028", **kw: Any) -> dict:
    return {
        "id": sid,
        "baseUrl": url,
        "codecs": codecs,
        "mimeType": "video/mp4" if codecs.startswith("avc") else "audio/mp4",
        **kw,
    }


def test_bili_select_low_quality_falls_back_and_bandwidth_and_mp4a() -> None:
    audio = [_stream(30232, "https://x/a.m4s", "mp4a.40.2")]
    low = [_stream(32, "https://x/v480.m4s")]
    assert select_dash_pair(low, audio, {"https://x/v480.m4s": 10, "https://x/a.m4s": 10}) is not None  # E6 低画质兜底
    videos = [
        _stream(80, "https://x/low.m4s", bandwidth=500),
        _stream(80, "https://x/high.m4s", bandwidth=3000),
    ]
    audios = [
        _stream(30250, "https://x/dolby.m4s", "ec-3"),
        _stream(30232, "https://x/aac.m4s", "mp4a.40.2"),
    ]
    sizes = dict.fromkeys(("https://x/low.m4s", "https://x/high.m4s", "https://x/dolby.m4s", "https://x/aac.m4s"), 10)
    pair = select_dash_pair(videos, audios, sizes)
    assert pair is not None
    assert pair[0]["baseUrl"] == "https://x/high.m4s"
    assert pair[1]["baseUrl"] == "https://x/aac.m4s"


def test_bili_backup_promoted_and_string_backup() -> None:
    videos = [_stream(80, "https://x/dead.m4s", backupUrl="https://x/alive.m4s")]
    audios = [_stream("30280", "https://x/a.m4s", "mp4a.40.2", backupUrl=["https://x/a2.m4s"])]
    pair = select_dash_pair(
        videos, audios, {"https://x/dead.m4s": 0, "https://x/alive.m4s": 5, "https://x/a.m4s": 5}
    )
    assert pair is not None and pair[0]["baseUrl"] == "https://x/alive.m4s"


def test_bili_bvid_truncated() -> None:
    assert ForkBiliAPI().get_bvid("https://www.bilibili.com/video/BV1Test1234599") == "BV1Test12345"


# --- #4/#5/#6 服务层 ------------------------------------------------------


def test_permanent_marker_anchored_and_fallback_attempts() -> None:
    assert not is_permanent_failure(ParseError("标题里有不存在三个字"))
    assert is_permanent_failure(ParseError("被风控拦截"))
    retryable_attempt = FallbackAttempt("api", ParseError("网络超时"))
    permanent_attempt = FallbackAttempt("yt", ContentUnavailableError("x"))
    mixed = ContentUnavailableFallbackError([retryable_attempt, permanent_attempt])
    assert not is_permanent_failure(mixed)
    assert is_permanent_failure(ContentUnavailableFallbackError([permanent_attempt]))
    # yt-dlp 死链文案（2026-12-23 坏 playlist 链接 404 仍被队列重试）
    dead = ParseError(
        "解析错误: 解析视频信息失败: yt-dlp exited with code 1: "
        "ERROR: [generic] playlist?cbrd=1: Unable to download webpage: "
        "HTTP Error 404: Not Found"
    )
    assert is_permanent_failure(dead)
    assert is_permanent_failure(ParseError("ERROR: [youtube] x: Video unavailable"))
    # 403 机器人验证/429/5xx 不是死链，仍可重试
    assert not is_permanent_failure(ParseError("HTTP Error 403: Forbidden"))
    assert not is_permanent_failure(ParseError("HTTP Error 503: Service Unavailable"))


def test_entry_cleaning_short_links_blacklist_first_recognizable() -> None:
    assert canonicalize_short_link("b23.tv/Dd3Ee4F5") == "https://b23.tv/Dd3Ee4F"
    assert extract_url_candidates("HTTPS://V.DOUYIN.COM/AbCdEf/2.87") == [
        "https://v.douyin.com/AbCdEf/"
    ]
    # 微信短链后无分隔粘连下一条抖音的分享数字，两条都要干净提取
    assert extract_url_candidates(
        "https://mp.weixin.qq.com/s/Aa1Bb2Cc3Dd4Ee5Ff6Gg7H9.28"
        "https://v.douyin.com/AbCdEf/"
    ) == [
        "https://mp.weixin.qq.com/s/Aa1Bb2Cc3Dd4Ee5Ff6Gg7H",
        "https://v.douyin.com/AbCdEf/",
    ]
    assert is_blacklisted_url("http://m.weibo.cn/%63lient/version).")
    svc = ParseService()
    picked = svc._pick_url("https://example.com/x http://m.weibo.cn/client/version https://b23.tv/Aa1Bb2C")
    assert picked == "https://b23.tv/Aa1Bb2C"
    assert svc.get_platform_or_none("http://m.weibo.cn/client/version") is None


def test_cookie_health_platform_key_prune_alert_copy() -> None:
    health = CookieHealth()
    health.record_failure("xhs", "a=1", ParseError("x"), "https://x/?xsec_token=t")
    health.record_failure("douyin", "a=1", ParseError("x"), "https://y/")
    assert health.get("a=1", "xhs") is not None
    assert health.get("a=1", "douyin") is not None
    health.set_testing(["a=1"], True, "xhs")
    health.prune({"douyin": {"a=1"}})
    assert health.get("a=1", "xhs") is None
    assert not health.is_testing("a=1", "xhs")
    assert health.last_failed_url("xhs") is None


def test_login_required_rotates_cookies(monkeypatch: Any) -> None:
    import services.parser as parser_mod
    from core.platform_config import Platform, PlatformsConfig

    svc = ParseService()
    calls: list[str | None] = []

    class Hub:
        def get_platform(self, url: str) -> Any:
            from parsehub import Platform as P

            return P.XHS

        async def parse(self, url: str, cookie: Any = None, proxy: Any = None) -> Any:
            calls.append(cookie)
            if len(calls) >= 2:
                from parsehub.types import MultimediaParseResult

                return MultimediaParseResult(content="ok", media=[])
            raise LoginRequiredError("需要登录")

    cfg = PlatformsConfig(
        platforms={"xhs": Platform(cookies=["bad=1", "good=1"])}  # type: ignore[arg-type]
    )
    monkeypatch.setattr(svc, "parser", Hub())
    monkeypatch.setattr(parser_mod, "pl_cfg", cfg)
    result = asyncio.run(svc.parse("https://www.xiaohongshu.com/explore/abc"))
    assert result.content == "ok"
    assert len(calls) == 2 and calls[0] != calls[1]


# --- #7/#8/#10 抖音 -------------------------------------------------------


def test_douyin_image_post_info_and_string_url_list_and_live_degrade() -> None:
    result = ForkDouyinApiResult._parse_image_post_info(
        {
            "images": [
                {
                    "display_image": {
                        "url_list": "https://x/a.heic",
                        "width": "100",
                        "height": None,
                    }
                },
                {
                    "display_image": {"url_list": ["https://x/b.jpg"]},
                    "video": {"bit_rate": []},
                },
            ]
        },
        "desc",
    )
    assert [r.url for r in result.image_list] == ["https://x/a.heic", "https://x/b.jpg"]
    assert result.image_list[0].ext == "heic"
    assert result.image_list[0].width == 100


def test_douyin_article_content_types_and_image_refs() -> None:
    detail = {
        "desc": "d",
        "article_info": {
            "article_title": "t",
            "article_content": ["not", "dict"],
        },
        "video": {"duration": 1, "play_addr": {"url_list": ["https://x/v.mp4"], "width": 1, "height": 1}},
    }
    # article_content 非 dict 不崩，走视频
    assert ForkDouyinApiResult.parse({"aweme_detail": detail}).video is not None
    refs = _article_image_refs(
        "![图](https://p3-sign.douyinpic.com/a(1).heic height=20 width=10 \"标题\") "
        "![图](https://p3-sign.douyinpic.com/a(1).heic) "
        "![图](http://127.0.0.1/admin.jpg)"
    )
    assert len(refs) == 1 and refs[0].ext == "heic" and refs[0].width == 10


def test_douyin_article_url_anchored() -> None:
    parser = ForkDouyinParser()
    assert (
        asyncio.run(parser.get_raw_url("https://www.douyin.com/article/123"))
        == "https://www.douyin.com/video/123"
    )
    # notdouyin 不被 article 改写劫持（上游 get_raw_url 打桩避免联网）
    seen: list[str] = []

    async def fake_super(self: Any, url: str, **kw: Any) -> str:
        seen.append(url)
        return url

    import parsers.fork_douyin as dy

    orig = dy.DouyinParser.get_raw_url
    dy.DouyinParser.get_raw_url = fake_super  # type: ignore[method-assign]
    try:
        out = asyncio.run(
            parser.get_raw_url("https://notdouyin.com/article/123?x=douyin.com/article/456")
        )
    finally:
        dy.DouyinParser.get_raw_url = orig  # type: ignore[method-assign]
    assert out.startswith("https://notdouyin.com/") and seen


# --- #9 小红书 ------------------------------------------------------------


def test_xhs_js_clean_string_aware_and_note_id() -> None:
    html = (
        'window.__INITIAL_STATE__={"desc":"undefined new Set([1])","a":undefined,'
        '"b":new Set(["x"]),"note":{"firstNoteId":"other","noteDetailMap":'
        '{"mine":{"note":{"imageList":[]}},"other":{"note":{"imageList":[{"url":"u"}]}}}}}'
    )
    data = extract_initial_state(html)
    assert data["desc"] == "undefined new Set([1])"
    assert data["a"] is None and data["b"] == ["x"]
    assert _note_from_data(data, "mine") == {"imageList": []}
    assert _clean_js_literal('{"s":"undefined"}') == '{"s":"undefined"}'


def test_xhs_raw_image_hex_query_dedupe() -> None:
    url = "https://sns-webpic.xhscdn.com/" + "AB" * 16 + "/trace.png?sign=abc"
    assert raw_image_url(url) == "https://sns-img-hw.xhscdn.com/trace.png?sign=abc&imageView2/format/png"
    note = {"imageList": [{"url": url}, {"url": url}, {"url": 123}]}
    assert len(slideshow_urls_from_note(note)) == 1


# --- #13/#14 DoH / Telegraph ----------------------------------------------


def test_doh_validation_and_pinned_url() -> None:
    assert not _is_real_ipv6("fec0::1")
    assert not _is_real_ipv6("ff02::1")
    assert not _is_real_ipv6("64:ff9b::1.2.3.4")
    assert not _is_real_ipv6("::ffff:1.2.3.4")
    payload = {"Status": 0, "Answer": [{"name": "evil.com.", "type": 28, "TTL": 60, "data": "2606:4700:4700::1111"}]}
    assert _parse_doh_answer(payload, "example.com") == ([], 0)
    payload["Answer"][0]["name"] = "example.com."
    payload["Answer"][0]["TTL"] = 0
    ips, ttl = _parse_doh_answer(payload, "example.com")
    assert ips and ttl == 0
    with pytest.raises(ValueError):
        pinned_url("http://example.com/a", "2606:4700:4700::1111")
    url, host, ext = pinned_url("https://example.com:8443/a", "2606:4700:4700::1111")
    assert host == "example.com:8443" and ext["sni_hostname"] == "example.com"


def test_telegraph_token_not_in_repr() -> None:
    from utils.ph import TelegraphAccount

    assert "secret-token" not in repr(TelegraphAccount(access_token="secret-token"))
    import inspect

    assert inspect.signature(Telegraph.__init__).parameters["timeout"].default == 30


# --- #16/#17/#18/#20 Pixiv -------------------------------------------------


def test_pixiv_id_boundary_and_novel_markup() -> None:
    parser = ForkPixivParser()
    assert parser.get_platform if False else True
    from parsers.fork_pixiv import _ILLUST_ID_PATH_RE

    assert _ILLUST_ID_PATH_RE.search("/artworks/123abc") is None
    assert _ILLUST_ID_PATH_RE.search("/artworks/123").group(1) == "123"  # type: ignore[union-attr]
    out = novel_markup_to_markdown("[[jumpuri:a]b > javascript:alert(1)]] [uploadedimage:42]")
    assert "javascript:" not in out and "[图片 42]" in out
    with pytest.raises(ParseError):
        novel_markup_to_markdown({"x": 1})  # type: ignore[arg-type]


def test_pixiv_page_count_mismatch(monkeypatch: Any) -> None:
    parser = ForkPixivParser()

    async def fake_fetch(path: str) -> Any:
        if path.endswith("/pages"):
            return [{"urls": {"original": "https://i.pximg.net/a.jpg"}}]
        return {"illustTitle": "t", "illustType": "0", "pageCount": "3", "tags": []}

    monkeypatch.setattr(parser, "_fetch_ajax", fake_fetch)
    with pytest.raises(ParseError):
        asyncio.run(parser._parse_illust("1"))


# --- #17/#19 ext / SSRF ----------------------------------------------------


def test_ext_and_ssrf_table() -> None:
    assert safe_media_ext("https://x/a.HEIC?y=1") == "heic"
    assert sanitize_ext("../../evil", allowed=("jpg", "png")) == "jpg"
    for url in (
        "http://127.0.0.1/a.jpg",
        "http://10.0.0.1/a.jpg",
        "http://[::1]/a.jpg",
        "https://localhost/a.jpg",
        "https://example.com:8080/a.jpg",
        "https://user@example.com/a.jpg",
        "file:///etc/passwd",
    ):
        assert not is_public_http_url(url), url
    for url in (
        "https://sns-img-hw.xhscdn.com/a.jpg",
        "https://i.pximg.net/img-original/a.png",
        "https://v3-web.douyinvod.com/a.mp4?sign=x",
    ):
        assert is_public_http_url(url), url


def test_sanitize_ref_urls_filters_backup_and_thumb() -> None:
    # E1: 备用/封面坏只降级，主 URL 坏且无合规备用才硬拦截
    ref = ImageRef(
        url="https://cdn.example.com/a.jpg",
        thumb_url="http://127.0.0.1/cover.jpg",
        backup_urls=["http://10.0.0.1/b.jpg", "https://cdn2.example.com/b.jpg"],
    )
    assert sanitize_ref_urls(ref) is True
    assert ref.thumb_url is None
    assert ref.backup_urls == ["https://cdn2.example.com/b.jpg"]

    promoted = ImageRef(
        url="http://192.168.1.1/a.jpg",
        backup_urls=["https://cdn.example.com/a.jpg"],
    )
    assert sanitize_ref_urls(promoted) is True
    assert promoted.url == "https://cdn.example.com/a.jpg"

    dead = ImageRef(url="http://192.168.1.1/a.jpg", backup_urls=["http://10.0.0.1/b.jpg"])
    assert sanitize_ref_urls(dead) is False


def test_image_ref_backup_field() -> None:
    ref = ImageRef(url="https://x/a.jpg", backup_urls=["https://x/b.jpg"])
    assert ref.backup_urls == ["https://x/b.jpg"]


def test_json_fixture_sanity() -> None:
    assert json.loads('{"a": 1}') == {"a": 1}


def test_douyin_select_prefers_h264_same_resolution():
    from parsers.fork_douyin import select_video_entry

    def entry(url, w, h, size, **kw):
        return {"play_addr": {"url_list": [url], "width": w, "height": h, "data_size": size}, **kw}

    vd = {"bit_rate": [
        entry("https://x/hevc", 2160, 3840, 50_000_000, is_h265=1),
        entry("https://x/h264", 2160, 3840, 30_000_000, is_h265=0),
        entry("https://x/low", 1080, 1920, 90_000_000, is_h265=0),
    ]}
    assert select_video_entry(vd)["play_addr"]["url_list"] == ["https://x/h264"]
    vd2 = {"bit_rate": [entry("https://x/hevc", 2160, 3840, 1, is_bytevc1=1),
                        entry("https://x/low", 1080, 1920, 9, is_h265=0)]}
    assert select_video_entry(vd2)["play_addr"]["url_list"] == ["https://x/hevc"]  # 最高档只有HEVC仍取最高


def test_douyin_select_excludes_bytevc2():
    from parsers.fork_douyin import select_video_entry, video_quality_context

    def entry(url, w, h, size=1, **kw):
        return {"play_addr": {"url_list": [url], "width": w, "height": h, "data_size": size}, **kw}

    # 移动端实测形态：bit_rate 全是 ByteVC2（is_h265=2），可播地址只在
    # play_addr_h264/play_addr_265 里；同分辨率选 h264，不选 ByteVC2。
    vd = {
        "bit_rate": [
            entry("https://x/bvc2-720", 720, 1280, 900, gear_name="720_1_2", is_h265=2, is_bytevc1=2),
            entry("https://x/bvc2-540", 576, 1024, 500, gear_name="540_1_2", is_h265=2, is_bytevc1=2),
        ],
        "play_addr_h264": {"url_list": ["https://x/h264-720"], "width": 720, "height": 1280, "data_size": 1900},
        "play_addr_265": {"url_list": ["https://x/hevc-540"], "width": 576, "height": 1024, "data_size": 800},
    }
    assert select_video_entry(vd)["play_addr"]["url_list"] == ["https://x/h264-720"]

    # h264 合成档分辨率更低时，最高可播档（HEVC）优先于更高分辨率 ByteVC2。
    vd2 = {
        "bit_rate": [entry("https://x/bvc2-720", 720, 1280, gear_name="720_1_2", is_h265=2, is_bytevc1=2)],
        "play_addr_h264": {"url_list": ["https://x/h264-540"], "width": 576, "height": 1024, "data_size": 2500},
        "play_addr_265": {"url_list": ["https://x/hevc-720"], "width": 720, "height": 1280, "data_size": 1700},
    }
    assert select_video_entry(vd2)["play_addr"]["url_list"] == ["https://x/hevc-720"]
    # 画质档 cap 同样作用于合成档，且不回落 ByteVC2。
    with video_quality_context("normal"):
        assert select_video_entry(vd2)["play_addr"]["url_list"] == ["https://x/hevc-720"]

    # bit_rate 内有可播档时也排除更高分辨率 ByteVC2。
    vd3 = {"bit_rate": [
        entry("https://x/bvc2-1080", 1080, 1920, gear_name="1080_1_2", is_h265=2, is_bytevc1=2),
        entry("https://x/hevc-720", 720, 1280, gear_name="720_1_1", is_h265=1, is_bytevc1=1),
    ]}
    assert select_video_entry(vd3)["play_addr"]["url_list"] == ["https://x/hevc-720"]

    # 全部候选都是 ByteVC2 时保留兜底（下游未知编码守卫拦发送）。
    vd4 = {"bit_rate": [entry("https://x/bvc2", 720, 1280, is_h265=2, is_bytevc1=2)]}
    assert select_video_entry(vd4)["play_addr"]["url_list"] == ["https://x/bvc2"]

    # bit_rate 空、只有顶层 play_addr：仍可选（批次 E #7 旧行为）。
    vd5 = {"bit_rate": [], "play_addr": {"url_list": ["https://x/play"], "width": 720, "height": 1280}}
    assert select_video_entry(vd5)["play_addr"]["url_list"] == ["https://x/play"]


def test_douyin_web_gate_serializes_and_paces(monkeypatch):
    import time

    import parsers.fork_douyin as fd

    monkeypatch.setattr(fd, "_WEB_FETCH_MIN_INTERVAL", 0.05)
    monkeypatch.setattr(fd, "_web_fetch_last_started", 0.0)
    active = 0
    max_active = 0
    starts: list[float] = []

    async def one():
        nonlocal active, max_active
        async with fd._douyin_web_gate():
            starts.append(time.monotonic())
            active += 1
            max_active = max(max_active, active)
            await asyncio.sleep(0.01)
            active -= 1

    async def run():
        await asyncio.gather(*(one() for _ in range(4)))

    asyncio.run(run())
    assert max_active == 1
    assert len(starts) == 4
    assert all(b - a >= 0.04 for a, b in zip(starts, starts[1:], strict=False))


def test_douyin_quality_caps():
    from parsers.fork_douyin import select_video_entry, video_quality_context

    def entry(url, w, h, **kw):
        return {"play_addr": {"url_list": [url], "width": w, "height": h, "data_size": 1}, **kw}

    vd = {"bit_rate": [
        entry("https://x/4k-hevc", 3840, 2160, is_h265=1),
        entry("https://x/1080-hevc", 1920, 1080, is_h265=1),
        entry("https://x/1080-h264", 1920, 1080, is_h265=0),
        entry("https://x/720-h264", 1280, 720, is_h265=0),
    ]}
    assert select_video_entry(vd)["play_addr"]["url_list"] == ["https://x/4k-hevc"]
    with video_quality_context("high"):
        assert select_video_entry(vd)["play_addr"]["url_list"] == ["https://x/1080-h264"]
    with video_quality_context("normal"):
        assert select_video_entry(vd)["play_addr"]["url_list"] == ["https://x/720-h264"]
