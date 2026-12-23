"""小红书轮播判定：imageList >= 2 即相册原图，1 张封面走普通视频。

2026-12-24：原 >= 3 是助手自加门槛（用户从未规定张数），2 图轮播
被漏判拆帧。接口实测普通视频 imageList=1、轮播为相册原图列表。
"""

import asyncio
from typing import Any

from parsehub.parsers.parser.xhs import XHSParser
from parsehub.types import VideoParseResult

from parsers.fork_xhs import ForkXhsParser, ForkXhsVideoParseResult


def _parse_with_urls(monkeypatch: Any, urls: list[str]) -> Any:
    async def fake_super(self: Any, raw_url: str) -> VideoParseResult:
        return VideoParseResult(title="t", video="https://example.com/v.mp4")

    async def fake_urls(self: Any, raw_url: str) -> list[str]:
        return urls

    monkeypatch.setattr(XHSParser, "_do_parse", fake_super)
    monkeypatch.setattr(ForkXhsParser, "_slideshow_image_urls", fake_urls)
    return asyncio.run(ForkXhsParser()._do_parse("https://www.xiaohongshu.com/explore/x"))


def test_two_images_is_carousel(monkeypatch: Any) -> None:
    result = _parse_with_urls(
        monkeypatch, ["https://example.com/1.jpg", "https://example.com/2.jpg"]
    )
    assert isinstance(result, ForkXhsVideoParseResult)
    assert len(result.slideshow_image_urls) == 2


def test_one_cover_image_is_plain_video(monkeypatch: Any) -> None:
    result = _parse_with_urls(monkeypatch, ["https://example.com/cover.jpg"])
    assert not isinstance(result, ForkXhsVideoParseResult)
