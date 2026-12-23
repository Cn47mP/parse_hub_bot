"""Twitter 默认走 WARP：twimg 无 AAAA，生产机直连 NAT64 滴速。

2026-12-23 实测：video.twimg.com 直连 1-5KB/s、封面超时，
同一文件走 WARP 4.6-5.8MB/s。没配代理时 twitter 解析与下载
默认走 WARP；平台级/全局配置优先，disable 可强制直连。
"""

from __future__ import annotations

import pytest

import core.platform_config as pc_mod
from core.platform_config import Platform, PlatformsConfig
from services.media import is_twimg_url

WARP = "socks5://127.0.0.1:40000"


@pytest.fixture(autouse=True)
def _warp(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pc_mod.bs, "pixiv_proxy", WARP)


def test_twitter_defaults_to_warp() -> None:
    cfg = PlatformsConfig()
    assert cfg.roll_parser_proxy("twitter") == WARP
    assert cfg.roll_downloader_proxy("twitter") == WARP


def test_other_platforms_still_direct() -> None:
    cfg = PlatformsConfig()
    assert cfg.roll_parser_proxy("weibo") is None
    assert cfg.roll_downloader_proxy("weibo") is None


def test_platform_proxy_wins_over_warp() -> None:
    cfg = PlatformsConfig(
        platforms={"twitter": Platform(downloader_proxies=["http://127.0.0.1:7890"])}  # type: ignore[arg-type]
    )
    assert cfg.roll_downloader_proxy("twitter") == "http://127.0.0.1:7890/"


def test_global_proxy_wins_over_warp() -> None:
    cfg = PlatformsConfig(default_downloader_proxies=["http://127.0.0.1:7890"])  # type: ignore[arg-type]
    assert cfg.roll_downloader_proxy("twitter") == "http://127.0.0.1:7890/"


def test_disable_forces_direct() -> None:
    cfg = PlatformsConfig(
        platforms={
            "twitter": Platform(disable_parser_proxy=True, disable_downloader_proxy=True)
        }
    )
    assert cfg.roll_parser_proxy("twitter") is None
    assert cfg.roll_downloader_proxy("twitter") is None


def test_is_twimg_url() -> None:
    assert is_twimg_url("https://video.twimg.com/amplify_video/1/vid/a.mp4")
    assert is_twimg_url("https://pbs.twimg.com/media/a.jpg")
    assert not is_twimg_url("https://evil-twimg.com/a.jpg")
    assert not is_twimg_url("https://example.com/twimg.com/a.jpg")
