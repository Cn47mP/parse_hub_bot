"""国内 DoH 查 AAAA，给 CDN 下载指定真实 IPv6 直连。

背景（2026-12-19 生产机实测）：生产机只有 IPv6、走 NAT64 访问
抖音 CDN（zjcdn）下载只有 ~22KB/s；zjcdn 域名在海外 DNS 下无
AAAA，但国内 DNS 按线路返回真实 AAAA（三大运营商段），指定该
IPv6 直连 1.69MB/s，快约 75 倍。

做法：下载前用国内 DoH（阿里 / doh.pub，application/dns-json）
查下载域名的 AAAA，拿到真实 v6 后由调用方把 URL 主机改写为该
IP、保留 Host 头并用 httpx 的 sni_hostname extension 保留 TLS
SNI 与证书校验主机名。查不到/失败返回空列表，调用方回退原路径。
不硬编码任何 IP；解析结果按 TTL 缓存。

关键（2026-12-19 生产机复测）：CDN 权威按查询来源线路分流，
生产机海外源 IP 直接查国内 DoH 只回 CNAME、无 AAAA，钉 IP
从未生效、下载仍走 NAT64 挂死。必须带 edns_client_subnet
模拟国内运营商 v6 子网（240e 电信段实测可回 AAAA），权威才
返回真实 AAAA；该 IP 生产机直连实测 ~1.0MB/s。doh.pub 从
生产机连接超时，阿里优先。
"""

from __future__ import annotations

import ipaddress
import time

import httpx

from log import logger

logger = logger.bind(name="DohIpv6")

_DOH_ENDPOINTS = (
    "https://dns.alidns.com/resolve",
    "https://doh.pub/dns-query",
)
# ECS 模拟国内运营商 v6 子网，否则海外源 IP 查不到 AAAA（见模块说明）。
# 电信/联通/移动段依次尝试，任一回 AAAA 即用。
_ECS_SUBNETS = ("240e:940::/32", "2408:8000::/32", "2409:8000::/32")
_DOH_TIMEOUT = httpx.Timeout(5.0, connect=3.0)
_MAX_CACHE_TTL = 600.0
_MIN_CACHE_TTL = 30.0
_NEGATIVE_TTL = 60.0

# host -> (过期 monotonic 时间, [ipv6, ...])
_cache: dict[str, tuple[float, list[str]]] = {}


def _is_real_ipv6(value: str) -> bool:
    try:
        addr = ipaddress.ip_address(value)
    except ValueError:
        return False
    return isinstance(addr, ipaddress.IPv6Address) and addr.is_global


def _parse_doh_answer(payload: dict) -> tuple[list[str], float]:
    """从 dns-json 响应提取 AAAA 地址与最小 TTL。"""
    ips: list[str] = []
    ttl = _MAX_CACHE_TTL
    for answer in payload.get("Answer") or []:
        if answer.get("type") != 28:  # AAAA
            continue
        data = str(answer.get("data") or "").strip()
        if _is_real_ipv6(data) and data not in ips:
            ips.append(data)
            try:
                ttl = min(ttl, float(answer.get("TTL") or _MAX_CACHE_TTL))
            except (TypeError, ValueError):
                pass
    return ips, max(_MIN_CACHE_TTL, min(ttl, _MAX_CACHE_TTL))


async def resolve_aaaa(
    host: str,
    *,
    client: httpx.AsyncClient | None = None,
    endpoints: tuple[str, ...] = _DOH_ENDPOINTS,
) -> list[str]:
    """用国内 DoH 查 host 的真实 AAAA；查不到/全失败返回 []。结果按 TTL 缓存。"""
    host = host.strip().lower().rstrip(".")
    if not host or _is_real_ipv6(host):
        return []
    now = time.monotonic()
    cached = _cache.get(host)
    if cached is not None and cached[0] > now:
        return list(cached[1])

    own_client = client is None
    if own_client:
        client = httpx.AsyncClient(timeout=_DOH_TIMEOUT)
    try:
        for endpoint in endpoints:
            for ecs in _ECS_SUBNETS:
                try:
                    response = await client.get(
                        endpoint,
                        params={
                            "name": host,
                            "type": "AAAA",
                            "edns_client_subnet": ecs,
                        },
                        headers={"Accept": "application/dns-json"},
                    )
                    response.raise_for_status()
                    ips, ttl = _parse_doh_answer(response.json())
                except Exception as e:  # DoH 失败不阻断下载，回退原路径
                    logger.debug(f"DoH 查 AAAA 失败 host={host} endpoint={endpoint}: {e}")
                    continue
                if ips:
                    _cache[host] = (now + ttl, ips)
                    logger.debug(f"DoH AAAA host={host} ips={ips} ttl={ttl:.0f}s")
                    return list(ips)
    finally:
        if own_client:
            await client.aclose()

    _cache[host] = (now + _NEGATIVE_TTL, [])
    return []


def pinned_url(url: str, ipv6: str) -> tuple[str, str, dict]:
    """把 url 主机改写为指定 IPv6，返回 (新url, 原host, httpx extensions)。

    调用方需另带 Host: 原host 头；extensions 的 sni_hostname 让
    httpcore 用原主机名做 TLS SNI 与证书校验。
    """
    parsed = httpx.URL(url)
    host = parsed.host
    new_url = str(parsed.copy_with(host=ipv6))
    return new_url, host, {"sni_hostname": host}
