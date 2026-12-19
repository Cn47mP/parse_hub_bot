"""抖音 CDN IPv6 直连：国内 DoH 查 AAAA + 指定 IP 下载（mock DoH）。"""

import asyncio

import httpx
import pytest

from utils import doh_ipv6


@pytest.fixture(autouse=True)
def clear_cache():
    doh_ipv6._cache.clear()
    yield
    doh_ipv6._cache.clear()


def _doh_client(payload, calls=None):
    def handler(request):
        if calls is not None:
            calls.append(str(request.url))
        return httpx.Response(200, json=payload)

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def test_resolve_aaaa_parses_and_caches():
    calls = []
    payload = {
        "Answer": [
            {"type": 5, "TTL": 600, "data": "v3-dy-o.zjcdn.com.w.cdngslb.com."},
            {"type": 28, "TTL": 300, "data": "240e:946:6002:235:3::e"},
            {"type": 28, "TTL": 300, "data": "240e:946:6002:235:3::f"},
            {"type": 28, "TTL": 300, "data": "fe80::1"},
        ]
    }

    async def run():
        async with _doh_client(payload, calls) as client:
            first = await doh_ipv6.resolve_aaaa("v3-dy-o.zjcdn.com", client=client)
            second = await doh_ipv6.resolve_aaaa("v3-dy-o.zjcdn.com", client=client)
        return first, second

    first, second = asyncio.run(run())
    assert first == ["240e:946:6002:235:3::e", "240e:946:6002:235:3::f"]
    assert second == first
    assert len(calls) == 1  # TTL 内走缓存


def test_resolve_aaaa_sends_ecs_subnet():
    # 海外源 IP 不带 ECS 查不到 AAAA（生产机实测），必须模拟国内子网
    calls = []
    payload = {"Answer": [{"type": 28, "TTL": 60, "data": "240e:b1:9801:418:3::1c"}]}

    async def run():
        async with _doh_client(payload, calls) as client:
            return await doh_ipv6.resolve_aaaa("v3-dy-o.zjcdn.com", client=client)

    assert asyncio.run(run()) == ["240e:b1:9801:418:3::1c"]
    assert "edns_client_subnet=240e%3A940%3A%3A%2F32" in calls[0]


def test_resolve_aaaa_no_answer_returns_empty():
    async def run():
        async with _doh_client({"Answer": []}) as client:
            return await doh_ipv6.resolve_aaaa("v5-dy-o.zjcdn.com", client=client)

    assert asyncio.run(run()) == []


def test_resolve_aaaa_doh_failure_returns_empty():
    def handler(request):
        return httpx.Response(500)

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            return await doh_ipv6.resolve_aaaa("v3-dy-o.zjcdn.com", client=client)

    assert asyncio.run(run()) == []


def test_pinned_url_keeps_host_and_sni():
    url, host, extensions = doh_ipv6.pinned_url(
        "https://v3-dy-o.zjcdn.com/video/tos/a.mp4?sign=1", "240e:946:6002:235:3::e"
    )
    assert url == "https://[240e:946:6002:235:3::e]/video/tos/a.mp4?sign=1"
    assert host == "v3-dy-o.zjcdn.com"
    assert extensions == {"sni_hostname": "v3-dy-o.zjcdn.com"}


def test_douyin_download_prefers_pinned_ipv6(monkeypatch, tmp_path):
    from parsehub.types import VideoRef

    from parsers.fork_douyin import ForkDouyinVideoParseResult

    async def fake_resolve(host):
        return ["240e:946:6002:235:3::e"] if host == "v3-dy-o.zjcdn.com" else []

    monkeypatch.setattr("utils.doh_ipv6.resolve_aaaa", fake_resolve)
    calls = []

    async def fake_range(url, dest, **kwargs):
        calls.append((url, kwargs))
        dest.write_bytes(b"v" * 16)
        return dest

    monkeypatch.setattr("parsers.fork_bilibili._download_range_file", fake_range)
    result = ForkDouyinVideoParseResult(
        title="t", video=VideoRef(url="https://v3-dy-o.zjcdn.com/a.mp4?sign=1", width=720, height=1280, duration=15)
    )
    out = asyncio.run(result._do_download(output_dir=tmp_path))
    assert out.media.path.read_bytes() == b"v" * 16
    assert calls[0][0] == "https://[240e:946:6002:235:3::e]/a.mp4?sign=1"
    assert calls[0][1]["headers"]["Host"] == "v3-dy-o.zjcdn.com"
    assert calls[0][1]["extensions"] == {"sni_hostname": "v3-dy-o.zjcdn.com"}


def test_douyin_pinned_failure_falls_back_plain(monkeypatch, tmp_path):
    from parsehub.types import VideoRef

    from parsers.fork_douyin import ForkDouyinVideoParseResult

    async def fake_resolve(host):
        return ["240e:946:6002:235:3::e"]

    monkeypatch.setattr("utils.doh_ipv6.resolve_aaaa", fake_resolve)
    calls = []

    async def fake_range(url, dest, **kwargs):
        calls.append(url)
        if url.startswith("https://["):
            raise RuntimeError("v6 down")
        dest.write_bytes(b"v" * 16)
        return dest

    monkeypatch.setattr("parsers.fork_bilibili._download_range_file", fake_range)
    result = ForkDouyinVideoParseResult(
        title="t", video=VideoRef(url="https://v3-dy-o.zjcdn.com/a.mp4", width=720, height=1280, duration=15)
    )
    out = asyncio.run(result._do_download(output_dir=tmp_path))
    assert out.media.path.read_bytes() == b"v" * 16
    # pinned 全失败后先走换节点原域名，zjcdn 原域名垫底不轮到
    assert calls[-1] == "https://v3-web.douyinvod.com/a.mp4"
    assert "https://v3-dy-o.zjcdn.com/a.mp4" not in calls


def test_short_url_resolved_via_warp(monkeypatch):
    from parsers.fork_douyin import ForkDouyinParser

    async def fake_warp(url):
        return "https://www.iesdouyin.com/share/video/123/?utm_source=copy"

    monkeypatch.setattr(
        ForkDouyinParser, "_resolve_short_url_via_warp", staticmethod(fake_warp)
    )
    parser = ForkDouyinParser()
    raw = asyncio.run(parser.get_raw_url("https://v.douyin.com/FhzjanuSbr0/"))
    assert raw == "https://www.douyin.com/video/123"


def test_swap_hosts_in_attempt_pool(monkeypatch):
    from parsers.fork_douyin import _douyin_download_attempts

    async def no_aaaa(host):
        return []

    monkeypatch.setattr("utils.doh_ipv6.resolve_aaaa", no_aaaa)
    attempts = asyncio.run(
        _douyin_download_attempts("https://v3-dy-o.zjcdn.com/a.mp4?sign=1", None)
    )
    assert [a[0] for a in attempts] == [
        "https://v3-web.douyinvod.com/a.mp4?sign=1",
        "https://v3.douyinvod.com/a.mp4?sign=1",
        "https://v3-dy-o.zjcdn.com/a.mp4?sign=1",
    ]
