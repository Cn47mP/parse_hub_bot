"""BOT_IPV6 自动探测：IPv4 优先，真的不通才切 IPv6。"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from core.config import BotSettings
from utils import telegram_network
from utils.telegram_network import dc_address, detect_ipv6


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


def test_detect_ipv4_first(monkeypatch: pytest.MonkeyPatch) -> None:
    probed: list[str] = []

    async def reachable(host: str, port: int, timeout: float) -> bool:
        probed.append(host)
        return True

    monkeypatch.setattr(telegram_network, "_tcp_reachable", reachable)
    assert asyncio.run(detect_ipv6()) is False
    # IPv4 通就不再探测 IPv6
    assert probed == ["149.154.167.51"]


def test_detect_falls_back_to_ipv6(monkeypatch: pytest.MonkeyPatch) -> None:
    async def reachable(host: str, port: int, timeout: float) -> bool:
        return ":" in host

    monkeypatch.setattr(telegram_network, "_tcp_reachable", reachable)
    assert asyncio.run(detect_ipv6()) is True


def test_detect_both_down_keeps_ipv4(monkeypatch: pytest.MonkeyPatch) -> None:
    async def reachable(host: str, port: int, timeout: float) -> bool:
        return False

    monkeypatch.setattr(telegram_network, "_tcp_reachable", reachable)
    assert asyncio.run(detect_ipv6()) is False
