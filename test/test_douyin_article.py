"""抖音长文章（www.douyin.com/article/<id>）按富文本处理。

上游只认 video/note/modal_id 提取 aweme_id，article 路径报
「链接无效」；文章 id 本身就是 aweme_id，article_info 里有
markdown 全文（2026-12-19 生产实测 aweme_type=163）。
"""

import asyncio
import json

from parsers.fork_douyin import ForkDouyinApiResult, ForkDouyinParser


def _article_response():
    return {
        "aweme_detail": {
            "aweme_type": 163,
            "desc": "文章标题 #标签",
            "video": {"duration": 0, "play_addr": {"url_list": ["https://example.com/cover"]}},
            "article_info": {
                "article_title": "文章标题",
                "article_content": json.dumps(
                    {"long_article_abstract": "摘要", "markdown": "正文第一段\n\n![图](https://example.com/a.heic)"}
                ),
            },
        }
    }


def test_article_api_result_extracts_markdown():
    result = ForkDouyinApiResult.parse(_article_response())
    assert result.article_title == "文章标题"
    assert result.article_markdown.startswith("正文第一段")


def test_article_url_rewritten_to_video_path():
    parser = ForkDouyinParser()
    raw = asyncio.run(
        parser.get_raw_url("https://www.douyin.com/article/7719935843539897640")
    )
    assert raw == "https://www.douyin.com/video/7719935843539897640"


def test_article_do_parse_returns_richtext(monkeypatch):
    from parsehub.types import RichTextParseResult

    parser = ForkDouyinParser()

    async def fake_fetch(raw_url):
        return ForkDouyinApiResult.parse(_article_response())

    monkeypatch.setattr(parser, "_fetch_api_result", fake_fetch)
    result = asyncio.run(parser._do_parse("https://www.douyin.com/video/123"))
    assert isinstance(result, RichTextParseResult)
    assert result.title == "文章标题"
    assert "正文第一段" in result.markdown_content
