"""Telegram 数据中心地址族选择：IPv4 优先，真连不上才切 IPv6。

kurigram 的 ``ipv6`` 是硬开关（True 只连 DC 的 IPv6 地址，False 只连
IPv4），库本身不做双栈回退。未配置 BOT_IPV6 时先按 IPv4 真连，
连接失败再切 IPv6 重连一次，不做额外探测请求。
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable

# Telegram 生产数据中心地址（dc_id -> (IPv4, IPv6)）。
# 与 kurigram 文档的 DC 地址表一致；仅用于 session 地址族对齐，
# 正式连接后 kurigram 会用 help.getConfig 的 dc_options 维护地址。
DC_ADDRESSES: dict[int, tuple[str, str]] = {
    1: ("149.154.175.53", "2001:b28:f23d:f001::a"),
    2: ("149.154.167.51", "2001:67c:4e8:f002::a"),
    3: ("149.154.175.100", "2001:b28:f23d:f003::a"),
    4: ("149.154.167.91", "2001:67c:4e8:f004::a"),
    5: ("91.108.56.130", "2001:b28:f23f:f005::a"),
}


def dc_address(dc_id: int, ipv6: bool) -> str | None:
    pair = DC_ADDRESSES.get(dc_id)
    if pair is None:
        return None
    return pair[1] if ipv6 else pair[0]


async def with_ipv6_fallback[T](attempt: Callable[[bool], Awaitable[T]]) -> T:
    """先按 IPv4 执行 attempt(False)，连接类失败再按 IPv6 重试一次。

    只对 OSError/TimeoutError 回退；鉴权等其他错误与地址族无关，
    直接抛出，不重试。IPv6 也失败时抛 IPv6 那次的错误。
    """
    try:
        return await attempt(False)
    except (OSError, TimeoutError):
        return await attempt(True)
