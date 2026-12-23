"""BOT_IPV6 自动回退：IPv4 优先真连，失败才切 IPv6。"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from core.config import BotSettings
from utils.telegram_network import dc_address, with_ipv6_fallback


def _settings(**kwargs: Any) -> BotSettings:
    kwargs.setdefault("bot_token", "123:abc")
    kwargs.setdefault("api_id", "12345")
    kwargs.setdefault("api_hash", "hash")
    return BotSettings(_env_file=None, **kwargs)  # type: ignore[call-arg]


def test_bot_ipv6_default_auto(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BOT_IPV6", raising=False)
    assert _settings().bot_ipv6 is None
    assert _settings(bot_ipv6=True).bot_ipv6 is True
    assert _settings(bot_ipv6=False).bot_ipv6 is False


def test_dc_address_table() -> None:
    assert dc_address(2, ipv6=False) == "149.154.167.51"
    assert dc_address(2, ipv6=True) == "2001:67c:4e8:f002::a"
    assert dc_address(99, ipv6=True) is None


def test_ipv4_success_no_retry() -> None:
    attempts: list[bool] = []

    async def attempt(ipv6: bool) -> str:
        attempts.append(ipv6)
        return "ok"

    assert asyncio.run(with_ipv6_fallback(attempt)) == "ok"
    assert attempts == [False]


def test_ipv4_failure_falls_back_to_ipv6() -> None:
    attempts: list[bool] = []

    async def attempt(ipv6: bool) -> str:
        attempts.append(ipv6)
        if not ipv6:
            raise OSError("network unreachable")
        return "ok"

    assert asyncio.run(with_ipv6_fallback(attempt)) == "ok"
    assert attempts == [False, True]


def test_non_connection_error_no_retry() -> None:
    attempts: list[bool] = []

    async def attempt(ipv6: bool) -> str:
        attempts.append(ipv6)
        raise ValueError("auth failed")

    with pytest.raises(ValueError):
        asyncio.run(with_ipv6_fallback(attempt))
    assert attempts == [False]


def test_both_fail_raises_ipv6_error() -> None:
    async def attempt(ipv6: bool) -> str:
        raise TimeoutError("ipv6" if ipv6 else "ipv4")

    with pytest.raises(TimeoutError, match="ipv6"):
        asyncio.run(with_ipv6_fallback(attempt))
