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
                    {"long_article_abstract": "摘要", "markdown": "正文第一段\n\n![图](https://p3-sign.douyinpic.com/a.heic width=1279 height=1706)"}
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



def test_article_result_carries_image_refs(monkeypatch):
    parser = ForkDouyinParser()

    async def fake_fetch(raw_url):
        return ForkDouyinApiResult.parse(_article_response())

    monkeypatch.setattr(parser, "_fetch_api_result", fake_fetch)
    result = asyncio.run(parser._do_parse("https://www.douyin.com/video/123"))
    assert [m.url for m in result.media] == ["https://p3-sign.douyinpic.com/a.heic"]


def test_article_rich_text_setting_default_on():
    from repo.settings import SettingsConfig

    assert SettingsConfig().article_rich_text is True
    assert SettingsConfig(article_rich_text=False).article_rich_text is False


def test_split_article_text_chunks():
    from plugins.parse.parse_flow import _split_article_text

    text = "\n\n".join(["段" * 1000] * 8)
    chunks = _split_article_text(text)
    assert len(chunks) >= 3
    assert all(len(c) <= 3500 for c in chunks)
    assert "".join(chunks).replace("\n\n", "") == text.replace("\n\n", "")
