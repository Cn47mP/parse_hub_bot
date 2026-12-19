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


@pytest.fixture(autouse=True)
def probe_always_alive(monkeypatch):
    # 下载前探活默认放行，探活本身的行为在专门的测试里覆盖
    async def alive(url, headers, extensions, proxy):
        return True

    monkeypatch.setattr("parsers.fork_douyin._probe_douyin_attempt", alive)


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


def test_order_douyin_urls_direct_cdn_before_play_redirect():
    # 主地址 www.../aweme/v1/play/ 只回 302，分片下载不跟跳转，
    # 必须排在 zjcdn 直连地址后面（2026-12-19 生产机实测）
    from parsers.fork_douyin import _order_douyin_urls

    play = "https://www.douyin.com/aweme/v1/play/?video_id=1"
    cdn = "https://v3-dy-o.zjcdn.com/a.mp4?sign=1"
    assert _order_douyin_urls([play, cdn, cdn]) == [cdn, play]
    assert _order_douyin_urls([cdn]) == [cdn]


def test_douyin_download_skips_play_redirect_first(monkeypatch, tmp_path):
    from parsehub.types import VideoRef

    from parsers.fork_douyin import ForkDouyinVideoParseResult

    async def fake_resolve(host):
        return ["240e:946:6002:235:3::e", "240e:946:6002:235:3::f"]

    monkeypatch.setattr("utils.doh_ipv6.resolve_aaaa", fake_resolve)
    calls = []

    async def fake_range(url, dest, **kwargs):
        calls.append(url)
        dest.write_bytes(b"v" * 16)
        return dest

    monkeypatch.setattr("parsers.fork_bilibili._download_range_file", fake_range)
    result = ForkDouyinVideoParseResult(
        title="t",
        video=VideoRef(
            url="https://www.douyin.com/aweme/v1/play/?video_id=1",
            backup_urls=["https://v3-dy-o.zjcdn.com/a.mp4?sign=1"],
            width=720,
            height=1280,
            duration=15,
        ),
    )
    out = asyncio.run(result._do_download(output_dir=tmp_path))
    assert out.media.path.read_bytes() == b"v" * 16
    # 第一尝试就是 zjcdn 钉 IP，不先白试 play 跳转地址
    assert calls == ["https://[240e:946:6002:235:3::e]/a.mp4?sign=1"]


def test_attempt_pool_one_pinned_ip_per_host(monkeypatch):
    from parsers.fork_douyin import _douyin_download_attempts

    async def two_aaaa(host):
        return ["240e:946:6002:235:3::e", "240e:946:6002:235:3::f"]

    monkeypatch.setattr("utils.doh_ipv6.resolve_aaaa", two_aaaa)
    attempts = asyncio.run(
        _douyin_download_attempts("https://v3-dy-o.zjcdn.com/a.mp4?sign=1", None)
    )
    pinned = [a for a in attempts if "Host" in a[1]]
    # zjcdn + 两个换节点各钉 1 个 IP，不是每 host 2 个
    assert [a[1]["Host"] for a in pinned] == [
        "v3-dy-o.zjcdn.com",
        "v3-web.douyinvod.com",
        "v3.douyinvod.com",
    ]
    assert len(attempts) == 6



def test_douyin_probe_dead_attempt_skipped(monkeypatch, tmp_path):
    # 探活不过的尝试（挂死节点）直接跳过，不进分片下载
    from parsehub.types import VideoRef

    from parsers.fork_douyin import ForkDouyinVideoParseResult

    async def fake_resolve(host):
        return ["240e:946:6002:235:3::e"]

    monkeypatch.setattr("utils.doh_ipv6.resolve_aaaa", fake_resolve)

    async def probe(url, headers, extensions, proxy):
        return not url.startswith("https://[")

    monkeypatch.setattr("parsers.fork_douyin._probe_douyin_attempt", probe)
    calls = []

    async def fake_range(url, dest, **kwargs):
        calls.append(url)
        dest.write_bytes(b"v" * 16)
        return dest

    monkeypatch.setattr("parsers.fork_bilibili._download_range_file", fake_range)
    result = ForkDouyinVideoParseResult(
        title="t",
        video=VideoRef(url="https://v3-dy-o.zjcdn.com/a.mp4", width=720, height=1280, duration=15),
    )
    out = asyncio.run(result._do_download(output_dir=tmp_path))
    assert out.media.path.read_bytes() == b"v" * 16
    assert calls == ["https://v3-web.douyinvod.com/a.mp4"]
