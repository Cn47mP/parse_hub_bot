# B 站 DASH 登录解析的测试：登录态拿 1080p、分P 标注、不限大小选流、音视频合并。
# .m4s 分片必须带 Range 请求（不带直接 567），探大小和下载都按 Range 来。
#
# 行为来源：simonsmh/telegram-bili-feed-helper 的 B 站解析器（GPLv3），
# 按本项目结构重新实现——只测行为，不跑真实 B 站请求、不碰真实登录。
# 未配置 BILI_SESSDATA 时必须保持原有匿名 720p 行为不变。
#
# 约定：fake 的 B 站接口只返回固定 JSON；合并用假 ffmpeg（除
# test_merge_av_tracks_real_ffmpeg 用真实 ffmpeg 合成 2 秒小文件）。

import asyncio
import json
import os
import subprocess
from pathlib import Path

import pytest
from pydantic import SecretStr

os.environ.setdefault("BOT_TOKEN", "123456:dash-test-token")
os.environ.setdefault("API_ID", "123456")
os.environ.setdefault("API_HASH", "dash-test-hash")

from parsehub.types import DownloadResult, VideoRef
from parsehub.types.media_file import VideoFile

from parsers.fork_bilibili import (
    DASH_MAX_QN,
    DashVideoRef,
    ForkBiliAPI,
    ForkBiliParse,
    ForkBiliVideoParseResult,
    _bili_sessdata,
    select_dash_pair,
)

BVID_URL = "https://www.bilibili.com/video/BV1Test12345?p=2"


def _pages(n: int) -> list[dict]:
    return [
        {
            "page": i,
            "part": f"第{i}P",
            "cid": 100 + i,
            "duration": 100 + i,
            "dimension": {"width": 1920, "height": 1080, "rotate": 0},
        }
        for i in range(1, n + 1)
    ]


def _view_json(n_pages: int) -> dict:
    return {
        "data": {
            "View": {
                "title": "测试视频",
                "desc": "简介文字",
                "cid": 101,
                "duration": 142,
                "dimension": {"width": 1920, "height": 1080, "rotate": 0},
                "pic": "https://example.com/cover.jpg",
                "pages": _pages(n_pages),
            }
        }
    }


def _mp4_playurl() -> dict:
    return {
        "data": {
            "durl": [
                {
                    "url": "https://example.com/video720.mp4",
                    "backup_url": [],
                    "size": 1000,
                    "length": 142000,
                }
            ]
        }
    }


def _dash_playurl() -> dict:
    return {
        "code": 0,
        "data": {
            "dash": {
                "duration": 142,
                "video": [
                    {
                        "id": 80,
                        "baseUrl": "https://example.com/v1080.m4s",
                        "bandwidth": 2000000,
                        "mimeType": "video/mp4",
                        "codecs": "avc1.640028",
                        "width": 1920,
                        "height": 1080,
                    },
                    {
                        "id": 80,
                        "baseUrl": "https://example.com/v1080-hevc.m4s",
                        "bandwidth": 1500000,
                        "mimeType": "video/mp4",
                        "codecs": "hev1.1.6.L120.90",
                        "width": 1920,
                        "height": 1080,
                    },
                    {
                        "id": 64,
                        "baseUrl": "https://example.com/v720.m4s",
                        "bandwidth": 1200000,
                        "mimeType": "video/mp4",
                        "codecs": "avc1.64001f",
                        "width": 1280,
                        "height": 720,
                    },
                ],
                "audio": [
                    {
                        "id": 30280,
                        "baseUrl": "https://example.com/a192.m4a",
                        "bandwidth": 192000,
                        "mimeType": "audio/mp4",
                        "codecs": "mp4a.40.2",
                    },
                    {
                        "id": 30216,
                        "baseUrl": "https://example.com/a64.m4a",
                        "bandwidth": 64000,
                        "mimeType": "audio/mp4",
                        "codecs": "mp4a.40.2",
                    },
                ],
            }
        },
    }


def _dash_sizes(**overrides: int) -> dict[str, int]:
    sizes = {
        "https://example.com/v1080.m4s": 30 * 1024 * 1024,
        "https://example.com/v1080-hevc.m4s": 25 * 1024 * 1024,
        "https://example.com/v720.m4s": 18 * 1024 * 1024,
        "https://example.com/a192.m4a": 3 * 1024 * 1024,
        "https://example.com/a64.m4a": 1 * 1024 * 1024,
    }
    sizes.update(overrides)
    return sizes


class _FakeResp:
    def __init__(self, status_code=200, json_data=None, headers=None):
        self.status_code = status_code
        self._json = json_data if json_data is not None else {}
        self.headers = headers or {}

    def json(self):
        return self._json

    def raise_for_status(self):
        return None


class _FakeStreamCtx:
    def __init__(self, resp):
        self._resp = resp

    async def __aenter__(self):
        return self._resp

    async def __aexit__(self, *args):
        return False


class _FakeClient:
    """只记录调用、不发真实请求的 httpx 替身。"""

    def __init__(self):
        self.get_calls: list[dict] = []
        self.stream_calls: list[dict] = []
        self.get_resp = _FakeResp()
        self.stream_resp = _FakeResp(headers={"Content-Length": "12345"})

    async def get(self, url, params=None, cookies=None, headers=None):
        self.get_calls.append({"url": url, "params": params, "cookies": cookies})
        return self.get_resp

    def stream(self, method, url, headers=None, cookies=None):
        self.stream_calls.append({"method": method, "url": url, "headers": headers, "cookies": cookies})
        return _FakeStreamCtx(self.stream_resp)

    async def aclose(self):
        return None


def _patch_bili_api(monkeypatch, *, n_pages=3, dash=None, dash_raises=False):
    """把 ForkBiliAPI 的出站请求全部换成固定 JSON。"""

    async def fake_info(self, url):
        return _view_json(n_pages)

    async def fake_buvid(self):
        return "b3-test", "b4-test"

    async def fake_playurl(self, url, cid, b3, b4):
        return _mp4_playurl()

    async def fake_dash(self, url, cid, sessdata, b3, b4):
        if dash_raises:
            raise RuntimeError("dash 接口炸了")
        return dash

    async def fake_probe(self, url, *args, **kwargs):
        return _dash_sizes().get(url, 0)

    monkeypatch.setattr(ForkBiliAPI, "get_video_info", fake_info)
    monkeypatch.setattr(ForkBiliAPI, "get_buvid", fake_buvid)
    monkeypatch.setattr(ForkBiliAPI, "get_video_playurl", fake_playurl)
    monkeypatch.setattr(ForkBiliAPI, "get_video_playurl_dash", fake_dash)
    monkeypatch.setattr(ForkBiliAPI, "probe_stream_size", fake_probe)


# --- 纯选流：AVC、≤1080p、不设大小上限 ---------------------------------------


def test_select_dash_pair_picks_highest_fitting_avc():
    pair = select_dash_pair(
        _dash_playurl()["data"]["dash"]["video"],
        _dash_playurl()["data"]["dash"]["audio"],
        _dash_sizes(),
    )
    assert pair is not None
    video, audio = pair
    assert video["baseUrl"] == "https://example.com/v1080.m4s"
    assert audio["baseUrl"] == "https://example.com/a192.m4a"


def test_select_dash_pair_picks_highest_regardless_of_size():
    # 不设上限：1080p AVC 48MB + 音频 3MB 照样选 1080p，不再落到 720p。
    pair = select_dash_pair(
        _dash_playurl()["data"]["dash"]["video"],
        _dash_playurl()["data"]["dash"]["audio"],
        _dash_sizes(**{"https://example.com/v1080.m4s": 48 * 1024 * 1024}),
    )
    assert pair is not None
    video, audio = pair
    assert video["baseUrl"] == "https://example.com/v1080.m4s"
    assert audio["baseUrl"] == "https://example.com/a192.m4a"


def test_select_dash_pair_returns_none_when_nothing_reachable():
    # 所有流都探不到大小（0）才挑不到；大小本身不再是淘汰理由。
    pair = select_dash_pair(
        _dash_playurl()["data"]["dash"]["video"],
        _dash_playurl()["data"]["dash"]["audio"],
        dict.fromkeys(_dash_sizes(), 0),
    )
    assert pair is None


def test_select_dash_pair_returns_none_without_audio():
    dash = _dash_playurl()["data"]["dash"]
    pair = select_dash_pair(dash["video"], dash["audio"], {**_dash_sizes(), "https://example.com/a192.m4a": 0, "https://example.com/a64.m4a": 0})
    assert pair is None


def test_select_dash_pair_skips_non_avc_and_above_1080p():
    dash = _dash_playurl()["data"]["dash"]
    videos = [
        {"id": 120, "baseUrl": "https://example.com/v4k.m4s", "mimeType": "video/mp4", "codecs": "avc1.640033", "width": 3840, "height": 2160},
        {"id": 80, "baseUrl": "https://example.com/v1080-hevc.m4s", "mimeType": "video/mp4", "codecs": "hev1.1.6.L120.90", "width": 1920, "height": 1080},
    ]
    pair = select_dash_pair(videos, dash["audio"], _dash_sizes())
    assert pair is not None and pair[0]["id"] == 80  # E6 HEVC 兜底，4K 仍超上限


# --- DASH 请求：qn=80、fnval=4048、带 SESSDATA ------------------------------


def test_dash_request_params_and_cookie(monkeypatch):
    client = _FakeClient()
    client.get_resp = _FakeResp(json_data=_dash_playurl())
    api = ForkBiliAPI()
    monkeypatch.setattr(api, "_get_client", lambda: client)

    result = asyncio.run(api.get_video_playurl_dash("https://www.bilibili.com/video/BV1Test12345?p=1", 101, "sess-xyz", "b3-test", "b4-test"))

    assert result["code"] == 0
    assert len(client.get_calls) == 1
    call = client.get_calls[0]
    assert call["url"] == "https://api.bilibili.com/x/player/playurl"
    assert call["params"]["qn"] == DASH_MAX_QN == 80
    assert call["params"]["fnval"] == 4048
    assert call["params"]["cid"] == 101
    assert call["cookies"]["SESSDATA"] == "sess-xyz"
    assert call["cookies"]["buvid3"] == "b3-test"


def test_probe_stream_size_uses_range_and_reads_content_range(monkeypatch):
    # .m4s 不带 Range 直接 567；带 Range: bytes=0-0 回 206，从 Content-Range 取总量。
    client = _FakeClient()
    client.stream_resp = _FakeResp(status_code=206, headers={"Content-Range": "bytes 0-0/9073844"})
    api = ForkBiliAPI()
    monkeypatch.setattr(api, "_get_client", lambda: client)

    size = asyncio.run(api.probe_stream_size("https://example.com/v.m4s?x=1&buvid=abcdef"))

    assert size == 9073844
    call = client.stream_calls[0]
    assert call["url"] == "https://example.com/v.m4s?x=1&buvid=abcdef"  # 不再动 buvid
    assert call["headers"]["Range"] == "bytes=0-0"
    assert call["headers"]["Referer"] == "https://www.bilibili.com"


def test_probe_stream_size_falls_back_to_content_length_on_200(monkeypatch):
    client = _FakeClient()
    client.stream_resp = _FakeResp(status_code=200, headers={"Content-Length": "12345"})
    api = ForkBiliAPI()
    monkeypatch.setattr(api, "_get_client", lambda: client)

    assert asyncio.run(api.probe_stream_size("https://example.com/v.m4s")) == 12345


def test_probe_stream_size_returns_zero_on_failure(monkeypatch):
    client = _FakeClient()
    client.stream_resp = _FakeResp(status_code=567, headers={})
    api = ForkBiliAPI()
    monkeypatch.setattr(api, "_get_client", lambda: client)

    assert asyncio.run(api.probe_stream_size("https://example.com/v.m4s")) == 0


# --- Range 分片下载：按 Range 一段段拿，拼起来校验总字节数 -------------------

import re as _re


class _FakeRangeResp:
    def __init__(self, status_code, headers, body=b""):
        self.status_code = status_code
        self.headers = headers
        self._body = body

    async def aread(self):
        return self._body

    async def aiter_bytes(self):
        # 分片下载已改流式读（批次 D #2），fake 也按块产出
        for i in range(0, len(self._body), 64):
            yield self._body[i : i + 64]


class _FakeRangeStreamCtx:
    def __init__(self, resp):
        self._resp = resp

    async def __aenter__(self):
        return self._resp

    async def __aexit__(self, *args):
        return False


class _FakeRangeClient:
    """按 Range 头切片返回固定 blob 的 httpx 替身；Range 0-0 只回 1 字节 + Content-Range。"""

    def __init__(self, blob: bytes, *, fail_probe: bool = False, short_chunk: bool = False):
        self.blob = blob
        self.fail_probe = fail_probe
        self.short_chunk = short_chunk
        self.calls: list[dict] = []

    def stream(self, method, url, headers=None, cookies=None):
        range_h = (headers or {}).get("Range", "")
        self.calls.append({"method": method, "url": url, "range": range_h})
        if self.fail_probe:
            return _FakeRangeStreamCtx(_FakeRangeResp(567, {}))
        m = _re.fullmatch(r"bytes=(\d+)-(\d+)", range_h)
        if not m:
            return _FakeRangeStreamCtx(_FakeRangeResp(567, {}))
        start, end = int(m.group(1)), int(m.group(2))
        body = self.blob[start : end + 1]
        if self.short_chunk and start > 0:
            body = body[:1]  # 第二片起短一截，触发大小不匹配
        return _FakeRangeStreamCtx(
            _FakeRangeResp(206, {"Content-Range": f"bytes {start}-{end}/{len(self.blob)}"}, body)
        )

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


def _patch_range_client(monkeypatch, fake):
    monkeypatch.setattr("httpx.AsyncClient", lambda *a, **k: fake)


def test_download_range_file_assembles_chunks(monkeypatch, tmp_path):
    from parsers.fork_bilibili import _download_range_file

    blob = bytes(range(256)) * 4  # 1024 字节
    fake = _FakeRangeClient(blob)
    _patch_range_client(monkeypatch, fake)

    dest = tmp_path / "v.m4s"
    out = asyncio.run(_download_range_file("https://example.com/v.m4s", dest, chunk_size=300))

    assert out == dest
    assert dest.read_bytes() == blob
    assert len(fake.calls) == 5  # 1 次探总量 + 4 片
    assert all(c["range"].startswith("bytes=") for c in fake.calls)


def test_download_range_file_fails_when_probe_fails(monkeypatch, tmp_path):
    from parsehub.errors import DownloadError

    from parsers.fork_bilibili import _download_range_file

    fake = _FakeRangeClient(b"x" * 100, fail_probe=True)
    _patch_range_client(monkeypatch, fake)

    with pytest.raises(DownloadError, match="大小探测失败"):
        asyncio.run(_download_range_file("https://example.com/v.m4s", tmp_path / "v.m4s"))


def test_download_range_file_fails_on_short_chunk(monkeypatch, tmp_path):
    from parsehub.errors import DownloadError

    from parsers.fork_bilibili import _download_range_file

    fake = _FakeRangeClient(bytes(range(256)) * 4, short_chunk=True)
    _patch_range_client(monkeypatch, fake)
    # 长度不符已纳入分片重试（批次 D #2），退避 sleep 打桩免等 7 秒
    async def _no_sleep(_seconds):
        return None

    monkeypatch.setattr(asyncio, "sleep", _no_sleep)

    with pytest.raises(DownloadError, match="分片大小不匹配"):
        asyncio.run(_download_range_file("https://example.com/v.m4s", tmp_path / "v.m4s", chunk_size=300))


# --- 分P 标注：解析结果/消息里标“第xP/共yP”，越界回退 P1 ------------------


def test_part_label_multi_page(monkeypatch):
    _patch_bili_api(monkeypatch, n_pages=3, dash=None)
    monkeypatch.setattr("parsers.fork_bilibili._bili_sessdata", lambda: None)

    result = asyncio.run(ForkBiliParse().bili_api_parse(BVID_URL))

    assert result.content.startswith("第2P/共3P\n")
    assert "简介文字" in result.content
    assert result.media.duration == 102  # P2 的时长，不是 P1 的
    assert result.media.url == "https://example.com/video720.mp4"


def test_part_label_falls_back_to_p1_when_out_of_range(monkeypatch):
    _patch_bili_api(monkeypatch, n_pages=3, dash=None)
    monkeypatch.setattr("parsers.fork_bilibili._bili_sessdata", lambda: None)

    result = asyncio.run(ForkBiliParse().bili_api_parse("https://www.bilibili.com/video/BV1Test12345?p=99"))

    assert result.content.startswith("第1P/共3P\n")
    assert result.media.duration == 101


def test_part_label_absent_for_single_page(monkeypatch):
    _patch_bili_api(monkeypatch, n_pages=1, dash=None)
    monkeypatch.setattr("parsers.fork_bilibili._bili_sessdata", lambda: None)

    result = asyncio.run(ForkBiliParse().bili_api_parse("https://www.bilibili.com/video/BV1Test12345?p=1"))

    assert "第1P" not in result.content
    assert result.content == "简介文字"


def test_non_digit_p_treated_as_p1(monkeypatch):
    _patch_bili_api(monkeypatch, n_pages=3, dash=None)
    monkeypatch.setattr("parsers.fork_bilibili._bili_sessdata", lambda: None)

    result = asyncio.run(ForkBiliParse().bili_api_parse("https://www.bilibili.com/video/BV1Test12345?p=abc"))

    assert result.content.startswith("第1P/共3P\n")


# --- 登录缺失 / DASH 失败：回退原有匿名 720p -------------------------------


def test_no_login_keeps_anonymous_mp4(monkeypatch):
    calls = {"dash": 0}

    async def fake_dash(self, url, cid, sessdata, b3, b4):
        calls["dash"] += 1
        return _dash_playurl()

    _patch_bili_api(monkeypatch, n_pages=1, dash=_dash_playurl())
    monkeypatch.setattr(ForkBiliAPI, "get_video_playurl_dash", fake_dash)
    monkeypatch.setattr("parsers.fork_bilibili._bili_sessdata", lambda: None)

    result = asyncio.run(ForkBiliParse().bili_api_parse("https://www.bilibili.com/video/BV1Test12345?p=1"))

    assert calls["dash"] == 0  # 没登录就不请求 DASH
    assert type(result.media) is VideoRef  # 不是 DashVideoRef
    assert result.media.url == "https://example.com/video720.mp4"


def test_dash_failure_falls_back_to_mp4(monkeypatch):
    _patch_bili_api(monkeypatch, n_pages=1, dash=None, dash_raises=True)
    monkeypatch.setattr("parsers.fork_bilibili._bili_sessdata", lambda: "sess-xyz")

    result = asyncio.run(ForkBiliParse().bili_api_parse("https://www.bilibili.com/video/BV1Test12345?p=1"))

    assert result.media.url == "https://example.com/video720.mp4"


# --- WARP 出口连接失败：回退直连（配了平台代理/非连接错误不回退） ----------


def _patch_warp(monkeypatch):
    monkeypatch.setattr(
        "parsers.fork_pixiv._pixiv_proxy", lambda: "socks5://127.0.0.1:40000"
    )
    monkeypatch.setattr("parsers.fork_bilibili._bili_sessdata", lambda: None)


def test_warp_proxy_error_falls_back_to_direct(monkeypatch):
    import httpx

    _patch_bili_api(monkeypatch, n_pages=1, dash=None)
    _patch_warp(monkeypatch)
    seen = []

    async def flaky_info(self, url):
        seen.append(self.proxy)
        if self.proxy:
            raise httpx.ProxyError("Proxy Server could not connect: Connection refused.")
        return _view_json(1)

    monkeypatch.setattr(ForkBiliAPI, "get_video_info", flaky_info)

    result = asyncio.run(
        ForkBiliParse().bili_api_parse("https://www.bilibili.com/video/BV1Test12345?p=1")
    )

    assert seen == ["socks5://127.0.0.1:40000", None]  # 先 WARP、失败后直连
    assert result.media.url == "https://example.com/video720.mp4"


def test_configured_proxy_error_does_not_fall_back(monkeypatch):
    import httpx

    _patch_bili_api(monkeypatch, n_pages=1, dash=None)
    _patch_warp(monkeypatch)
    seen = []

    async def dead_info(self, url):
        seen.append(self.proxy)
        raise httpx.ProxyError("Proxy Server could not connect: Connection refused.")

    monkeypatch.setattr(ForkBiliAPI, "get_video_info", dead_info)
    parser = ForkBiliParse()
    parser.proxy = "socks5://127.0.0.1:1080"  # 平台级配置代理：以配置为准

    with pytest.raises(httpx.ProxyError):
        asyncio.run(parser.bili_api_parse("https://www.bilibili.com/video/BV1Test12345?p=1"))
    assert seen == ["socks5://127.0.0.1:1080"]  # 不擅自直连绕过配置代理


def test_warp_risk_control_error_does_not_fall_back(monkeypatch):
    from parsehub.types import ParseError

    _patch_bili_api(monkeypatch, n_pages=1, dash=None)
    _patch_warp(monkeypatch)
    seen = []

    async def risk_info(self, url):
        seen.append(self.proxy)
        raise ParseError("被风控拦截: 哔哩哔哩安全风控")

    monkeypatch.setattr(ForkBiliAPI, "get_video_info", risk_info)

    with pytest.raises(ParseError, match="风控"):
        asyncio.run(
            ForkBiliParse().bili_api_parse("https://www.bilibili.com/video/BV1Test12345?p=1")
        )
    assert seen == ["socks5://127.0.0.1:40000"]  # 非连接层错误不回退直连


def test_dash_success_returns_dash_ref(monkeypatch):
    _patch_bili_api(monkeypatch, n_pages=3, dash=_dash_playurl())
    monkeypatch.setattr("parsers.fork_bilibili._bili_sessdata", lambda: "sess-xyz")

    result = asyncio.run(ForkBiliParse().bili_api_parse(BVID_URL))

    assert isinstance(result, ForkBiliVideoParseResult)
    assert isinstance(result.media, DashVideoRef)
    assert result.media.url == "https://example.com/v1080.m4s"
    assert result.media.dash_audio_url == "https://example.com/a192.m4a"
    assert (result.media.width, result.media.height) == (1920, 1080)  # 取自所选流
    assert result.content.startswith("第2P/共3P\n")


# --- 下载阶段：DASH 两轨合并 -------------------------------------------------


def _fake_download_result(tmp_path: Path) -> DownloadResult:
    video_file = tmp_path / "video.mp4"
    video_file.touch()
    mf = VideoFile(path=video_file, width=320, height=240, duration=2)
    return DownloadResult(mf, tmp_path)


def test_do_download_merges_dash_tracks(monkeypatch, tmp_path):
    calls = {}

    async def fake_range_download(url, dest, **kwargs):
        calls.setdefault("urls", []).append(url)
        Path(dest).write_bytes(b"fake-track")
        return Path(dest)

    async def fake_merge(video_path, audio_path, output_dir, *, logger):
        calls["merge"] = (video_path, audio_path)
        merged = output_dir / (video_path.stem + "_merged.mp4")
        merged.touch()
        return merged

    async def boom_super(*args, **kwargs):
        raise AssertionError("全是 DASH 轨时不该走上游下载")

    from parsehub.parsers.parser.bilibili import BiliVideoParseResult

    monkeypatch.setattr(BiliVideoParseResult, "_do_download", boom_super)
    monkeypatch.setattr("parsers.fork_bilibili._download_range_file", fake_range_download)
    monkeypatch.setattr("parsers.fork_bilibili.merge_av_tracks", fake_merge)

    ref = DashVideoRef(
        url="https://example.com/v1080.m4s",
        thumb_url=None,
        width=1920,
        height=1080,
        duration=142,
        dash_audio_url="https://example.com/a192.m4a",
    )
    result = ForkBiliVideoParseResult(title="t", content="c", video=ref)

    out = asyncio.run(result._do_download(output_dir=tmp_path))

    assert calls["urls"] == ["https://example.com/v1080.m4s", "https://example.com/a192.m4a"]
    assert calls["merge"][0].name.endswith("_video.m4s")
    assert calls["merge"][1].name.endswith("_audio.m4a")
    assert out.media.path.name.endswith("_merged.mp4")
    assert (out.media.width, out.media.height, out.media.duration) == (1920, 1080, 142)


def test_do_download_skips_merge_without_dash(monkeypatch, tmp_path):
    async def fake_parent_download(self, *, output_dir, callback=None, callback_args=(), callback_kwargs=None, proxy=None, headers=None, connections=4, concurrency=4):
        return _fake_download_result(tmp_path)

    async def boom(*args, **kwargs):
        raise AssertionError("没有 DASH 音频轨时不该下载/合并")

    from parsehub.parsers.parser.bilibili import BiliVideoParseResult

    monkeypatch.setattr(BiliVideoParseResult, "_do_download", fake_parent_download)
    monkeypatch.setattr("parsers.fork_bilibili._download_range_file", boom)
    monkeypatch.setattr("parsers.fork_bilibili.merge_av_tracks", boom)

    ref = VideoRef(url="https://example.com/video720.mp4", thumb_url=None, width=320, height=240, duration=2)
    result = ForkBiliVideoParseResult(title="t", content="c", video=ref)

    out = asyncio.run(result._do_download(output_dir=tmp_path))

    assert out.media.path == tmp_path / "video.mp4"


def test_do_download_merge_failure_raises(monkeypatch, tmp_path):
    async def fake_range_download(url, dest, **kwargs):
        Path(dest).touch()
        return Path(dest)

    async def failing_merge(video_path, audio_path, output_dir, *, logger):
        raise RuntimeError("ffmpeg 炸了")

    async def boom_super(*args, **kwargs):
        raise AssertionError("全是 DASH 轨时不该走上游下载")

    from parsehub.errors import DownloadError
    from parsehub.parsers.parser.bilibili import BiliVideoParseResult

    monkeypatch.setattr(BiliVideoParseResult, "_do_download", boom_super)
    monkeypatch.setattr("parsers.fork_bilibili._download_range_file", fake_range_download)
    monkeypatch.setattr("parsers.fork_bilibili.merge_av_tracks", failing_merge)

    ref = DashVideoRef(
        url="https://example.com/v1080.m4s",
        thumb_url=None,
        width=1920,
        height=1080,
        duration=142,
        dash_audio_url="https://example.com/a192.m4a",
    )
    result = ForkBiliVideoParseResult(title="t", content="c", video=ref)

    with pytest.raises(DownloadError, match="DASH 音视频合并失败"):
        asyncio.run(result._do_download(output_dir=tmp_path))


# --- 合并函数：真实 ffmpeg ---------------------------------------------------


def _ffmpeg(*args: str, timeout: int = 60) -> None:
    subprocess.run(["ffmpeg", "-y", "-v", "error", *args], check=True, timeout=timeout)


def test_merge_av_tracks_real_ffmpeg(tmp_path):
    from utils.media_transcode_runner import merge_av_tracks

    video_only = tmp_path / "v.mp4"
    audio_only = tmp_path / "a.m4a"
    _ffmpeg("-f", "lavfi", "-i", "testsrc=duration=2:size=320x240:rate=30", "-c:v", "libx264", "-pix_fmt", "yuv420p", "-an", str(video_only))
    _ffmpeg("-f", "lavfi", "-i", "sine=frequency=440:duration=2", "-c:a", "aac", str(audio_only))

    merged = asyncio.run(merge_av_tracks(video_only, audio_only, tmp_path, logger=lambda m: None))

    assert merged.parent == tmp_path and merged.name.endswith(".mp4")
    assert merged.exists() and merged.stat().st_size > 0
    probe = json.loads(
        subprocess.run(
            ["ffprobe", "-v", "error", "-show_entries", "stream=codec_type,codec_name", "-of", "json", str(merged)],
            capture_output=True,
            text=True,
            check=True,
            timeout=30,
        ).stdout
    )
    codecs = {(s["codec_type"], s["codec_name"]) for s in probe["streams"]}
    assert ("video", "h264") in codecs
    assert ("audio", "aac") in codecs


# --- _bili_sessdata：只读 .env，不写值 ----------------------------------------


def test_bili_sessdata_reads_settings(monkeypatch):
    monkeypatch.setattr("core.bs.bili_sessdata", SecretStr("sess-xyz"))
    assert _bili_sessdata() == "sess-xyz"


def test_bili_sessdata_none_when_unset(monkeypatch):
    monkeypatch.setattr("core.bs.bili_sessdata", None)
    assert _bili_sessdata() is None


def test_bili_sessdata_blank_counts_as_unset(monkeypatch):
    monkeypatch.setattr("core.bs.bili_sessdata", SecretStr("   "))
    assert _bili_sessdata() is None


# --- 死短链：展开后仍是 b23.tv 即永久失败（2026-12-21） ---------------------


def test_dead_b23_short_link_is_permanent_failure(monkeypatch):
    """b23.tv 死链回 200 + -404 JSON 不重定向，上游原样返回短链；
    fork 必须判定链接无效（永久失败），不能让 yt-dlp 回退假成功。"""
    from parsehub.parsers.parser.bilibili import BiliParse
    from parsehub.types import ParseError

    from services.parser import is_permanent_failure

    async def fake_super_get_raw_url(self, url, **kwargs):
        return url

    monkeypatch.setattr(BiliParse, "get_raw_url", fake_super_get_raw_url)
    parser = ForkBiliParse()
    with pytest.raises(ParseError, match="链接无效") as exc_info:
        asyncio.run(parser.get_raw_url("https://b23.tv/Dd3Ee4F5"))
    assert is_permanent_failure(exc_info.value) is True


def test_live_b23_short_link_passes_through(monkeypatch):
    from parsehub.parsers.parser.bilibili import BiliParse

    async def fake_super_get_raw_url(self, url, **kwargs):
        return "https://www.bilibili.com/video/BV1Test12345"

    monkeypatch.setattr(BiliParse, "get_raw_url", fake_super_get_raw_url)
    parser = ForkBiliParse()
    raw = asyncio.run(parser.get_raw_url("https://b23.tv/Gg5Hh6J"))
    assert raw == "https://www.bilibili.com/video/BV1Test12345"
