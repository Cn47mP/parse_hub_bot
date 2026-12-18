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
