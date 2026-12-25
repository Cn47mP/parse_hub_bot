"""微信图文取图：原图优先，永不取带水印版（2026-12-18）。"""

from parsers.fork_weixin import ForkWeixinParser, collect_photos_original


def test_collect_photos_prefers_original_and_unescapes():
    data = {
        "picture_page_info_list": [
            {
                "cdn_url": "https://mmbiz.qpic.cn/clean?wx_fmt=jpeg",
                "watermark_info": {"cdn_url": "http://mmbiz.qpic.cn/watermarked"},
                "original_info": {"cdn_url": "http://x.tc.qq.com/dl?m=1&amp;filekey=2"},
            },
            {
                "cdn_url": "https://mmbiz.qpic.cn/clean2?wx_fmt=png",
                "watermark_info": {"cdn_url": "http://mmbiz.qpic.cn/watermarked2"},
            },
            {"watermark_info": {"cdn_url": "http://mmbiz.qpic.cn/only-watermark"}},
        ]
    }
    assert collect_photos_original(data) == [
        "http://x.tc.qq.com/dl?m=1&filekey=2",
        "https://mmbiz.qpic.cn/clean2?wx_fmt=png",
    ]


def test_fork_weixin_matches_mp_links():
    assert ForkWeixinParser.match("https://mp.weixin.qq.com/s/abc123")


def test_weixin_verify_page_retryable_not_permanent(monkeypatch):
    # E4: 验证页可重试，真删除空正文才永久
    import asyncio

    import pytest
    from parsehub.types import ParseError

    from services.parser import is_permanent_failure

    async def fake_fetch(self, url):
        return "<html>环境异常，完成验证后即可继续访问</html>"

    monkeypatch.setattr(ForkWeixinParser, "_fetch_html", fake_fetch)
    with pytest.raises(ParseError) as exc_info:
        asyncio.run(ForkWeixinParser()._do_parse("https://mp.weixin.qq.com/s/abc"))
    assert not is_permanent_failure(exc_info.value)
