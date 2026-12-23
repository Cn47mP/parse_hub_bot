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

import asyncio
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
_DOH_TIMEOUT = httpx.Timeout(2.5, connect=1.5)
# 整轮总预算：2 endpoint × 3 ECS 串行短路，任一回 AAAA 即停；
# 全挂时总耗时封顶，不再 6×5s=30s 才回退（批次 E #13）。
_DOH_TOTAL_BUDGET = 6.0
_MAX_CACHE_TTL = 600.0
_MIN_CACHE_TTL = 30.0
_NEGATIVE_TTL = 60.0
_MAX_CACHE_ENTRIES = 512

# host -> (过期 monotonic 时间, [ipv6, ...])
_cache: dict[str, tuple[float, list[str]]] = {}
# per-host 单飞：并发同 host 只查一轮，其余等同一结果
_inflight: dict[tuple[str, int | None], asyncio.Task[list[str]]] = {}

_REJECT_NETWORKS = tuple(
    ipaddress.ip_network(cidr)
    for cidr in (
        "fec0::/10",  # site-local（已废弃，is_global 误判 True）
        "ff00::/8",  # 组播
        "64:ff9b::/96",  # NAT64 well-known
        "64:ff9b:1::/48",  # NAT64 local-use
        "::ffff:0:0/96",  # IPv4-mapped
        "2002::/16",  # 6to4
        "2001::/32",  # Teredo
    )
)


def _is_real_ipv6(value: str) -> bool:
    try:
        addr = ipaddress.ip_address(value)
    except ValueError:
        return False
    if not isinstance(addr, ipaddress.IPv6Address):
        return False
    if addr.ipv4_mapped is not None or addr.sixtofour is not None or addr.teredo is not None:
        return False
    if any(addr in net for net in _REJECT_NETWORKS):
        return False
    return bool(
        addr.is_global
        and not addr.is_private
        and not addr.is_loopback
        and not addr.is_link_local
        and not addr.is_multicast
        and not addr.is_reserved
        and not addr.is_unspecified
    )


def _parse_doh_answer(payload: dict, host: str | None = None) -> tuple[list[str], float]:
    """从 dns-json 响应提取 AAAA 地址与最小 TTL。

    校验 Status（非 0 直接无答案）与 Answer name/CNAME 链：带 name
    的 AAAA 必须属于查询 host 或其 CNAME 目标，异名答案不收。
    TTL<=0 的答案可用但不缓存（返回 ttl=0）。
    """
    if not isinstance(payload, dict):
        return [], 0.0
    status = payload.get("Status", 0)
    if status not in (0, "0", None):
        return [], 0.0
    answers = [a for a in (payload.get("Answer") or []) if isinstance(a, dict)]
    # CNAME 链：host -> target -> ...，链上名字都算合法
    allowed_names: set[str] = set()
    if host:
        allowed_names.add(host.rstrip(".").lower())
        changed = True
        while changed:
            changed = False
            for a in answers:
                if a.get("type") != 5:
                    continue
                name = str(a.get("name") or "").rstrip(".").lower()
                target = str(a.get("data") or "").rstrip(".").lower()
                if name in allowed_names and target and target not in allowed_names:
                    allowed_names.add(target)
                    changed = True
    ips: list[str] = []
    ttl = _MAX_CACHE_TTL
    cacheable = True
    for answer in answers:
        if answer.get("type") != 28:  # AAAA
            continue
        name = str(answer.get("name") or "").rstrip(".").lower()
        if allowed_names and name and name not in allowed_names:
            continue
        data = str(answer.get("data") or "").strip()
        if _is_real_ipv6(data) and data not in ips:
            ips.append(data)
            try:
                raw_ttl = float(answer.get("TTL"))
            except (TypeError, ValueError):
                continue
            if raw_ttl <= 0:
                cacheable = False
            else:
                ttl = min(ttl, raw_ttl)
    if not ips:
        return [], 0.0
    if not cacheable:
        return ips, 0.0
    return ips, max(_MIN_CACHE_TTL, min(ttl, _MAX_CACHE_TTL))


def _cache_put(host: str, expires: float, ips: list[str]) -> None:
    now = time.monotonic()
    for key in [k for k, (exp, _) in _cache.items() if exp <= now]:
        del _cache[key]
    _cache[host] = (expires, list(ips))
    while len(_cache) > _MAX_CACHE_ENTRIES:
        _cache.pop(next(iter(_cache)))


async def _resolve_aaaa_uncached(
    host: str,
    client: httpx.AsyncClient,
    endpoints: tuple[str, ...],
) -> list[str]:
    deadline = time.monotonic() + _DOH_TOTAL_BUDGET
    for endpoint in endpoints:
        for ecs in _ECS_SUBNETS:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                _cache_put(host, time.monotonic() + _NEGATIVE_TTL, [])
                return []
            try:
                response = await client.get(
                    endpoint,
                    params={
                        "name": host,
                        "type": "AAAA",
                        "edns_client_subnet": ecs,
                    },
                    headers={"Accept": "application/dns-json"},
                    timeout=httpx.Timeout(min(2.5, remaining), connect=min(1.5, remaining)),
                )
                response.raise_for_status()
                ips, ttl = _parse_doh_answer(response.json(), host)
            except Exception as e:  # DoH 失败不阻断下载，回退原路径
                logger.debug(f"DoH 查 AAAA 失败 host={host} endpoint={endpoint}: {type(e).__name__}")
                continue
            if ips:
                if ttl > 0:
                    _cache_put(host, time.monotonic() + ttl, ips)
                logger.debug(f"DoH AAAA host={host} ips={ips} ttl={ttl:.0f}s")
                return list(ips)
    _cache_put(host, time.monotonic() + _NEGATIVE_TTL, [])
    return []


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
    cached = _cache.get(host)
    if cached is not None and cached[0] > time.monotonic():
        return list(cached[1])

    key = (host, id(client) if client is not None else None)
    task = _inflight.get(key)
    if task is None:

        async def run() -> list[str]:
            if client is not None:
                return await _resolve_aaaa_uncached(host, client, endpoints)
            async with httpx.AsyncClient(timeout=_DOH_TIMEOUT) as own:
                return await _resolve_aaaa_uncached(host, own, endpoints)

        task = asyncio.ensure_future(run())
        _inflight[key] = task
        task.add_done_callback(lambda _t, k=key: _inflight.pop(k, None))
    return list(await asyncio.shield(task))


def pinned_url(url: str, ipv6: str) -> tuple[str, str, dict]:
    """把 url 主机改写为指定 IPv6，返回 (新url, Host头值, httpx extensions)。

    只接受 https、无 userinfo 的 URL 与真实公网 IPv6；原 URL 带
    非 443 端口时 Host 头带端口，sni_hostname 仍是裸主机名。
    调用方需另带 Host 头；extensions 的 sni_hostname 让 httpcore
    用原主机名做 TLS SNI 与证书校验。
    """
    parsed = httpx.URL(url)
    if parsed.scheme != "https":
        raise ValueError("pinned_url 只接受 https URL")
    if parsed.username or parsed.password:
        raise ValueError("pinned_url 不接受带 userinfo 的 URL")
    host = parsed.host
    if not host:
        raise ValueError("pinned_url URL 无 host")
    if not _is_real_ipv6(ipv6):
        raise ValueError(f"pinned_url 目标不是真实公网 IPv6: {ipv6}")
    new_url = str(parsed.copy_with(host=ipv6))
    host_header = f"{host}:{parsed.port}" if parsed.port and parsed.port != 443 else host
    return new_url, host_header, {"sni_hostname": host}
