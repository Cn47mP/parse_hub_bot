"""Telegram 数据中心地址族选择：IPv4 优先，真的不通才切 IPv6。

kurigram 的 ``ipv6`` 是硬开关（True 只连 DC 的 IPv6 地址，False 只连
IPv4），库本身不做双栈回退。未配置 BOT_IPV6 时启动前探测一次：
先试 DC2 的 IPv4 地址，通就用 IPv4；不通再试 IPv6，通就切 IPv6；
两个都不通保持 IPv4，让正式连接把真实错误抛出来。
"""

from __future__ import annotations

import asyncio

# Telegram 生产数据中心地址（dc_id -> (IPv4, IPv6)）。
# 与 kurigram 文档的 DC 地址表一致；仅用于探测与 session 地址族对齐，
# 正式连接后 kurigram 会用 help.getConfig 的 dc_options 维护地址。
DC_ADDRESSES: dict[int, tuple[str, str]] = {
    1: ("149.154.175.53", "2001:b28:f23d:f001::a"),
    2: ("149.154.167.51", "2001:67c:4e8:f002::a"),
    3: ("149.154.175.100", "2001:b28:f23d:f003::a"),
    4: ("149.154.167.91", "2001:67c:4e8:f004::a"),
    5: ("91.108.56.130", "2001:b28:f23f:f005::a"),
}

_PROBE_DC = 2
_PROBE_PORT = 443
_PROBE_TIMEOUT = 3.0


def dc_address(dc_id: int, ipv6: bool) -> str | None:
    pair = DC_ADDRESSES.get(dc_id)
    if pair is None:
        return None
    return pair[1] if ipv6 else pair[0]


async def _tcp_reachable(host: str, port: int, timeout: float) -> bool:
    try:
        _, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=timeout
        )
    except (OSError, TimeoutError):
        return False
    writer.close()
    try:
        await writer.wait_closed()
    except OSError:
        pass
    return True


async def detect_ipv6(timeout: float = _PROBE_TIMEOUT) -> bool:
    """IPv4 优先探测：返回 True 表示应使用 IPv6。

    IPv4 通 -> False（不探测 IPv6）；IPv4 不通且 IPv6 通 -> True；
    两者都不通 -> False，正式连接时暴露真实错误。
    """
    ipv4, ipv6 = DC_ADDRESSES[_PROBE_DC]
    if await _tcp_reachable(ipv4, _PROBE_PORT, timeout):
        return False
    return await _tcp_reachable(ipv6, _PROBE_PORT, timeout)
