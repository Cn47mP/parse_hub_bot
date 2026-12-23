"""富文本发送失败（媒体超 TG 上限）退回 Telegraph，不整任务失败。"""

import asyncio
from types import SimpleNamespace

from parsehub.types import RichTextParseResult

import plugins.parse.parse_flow as pf
from repo.settings import SettingsConfig


def test_rich_send_failure_falls_back_to_telegraph(monkeypatch):
    sent = []

    class Sender:
        async def typing(self):
            pass

        async def rich_message(self, rich_message=None):
            raise RuntimeError("RICH_MESSAGE_MEDIA_TOO_MANY")

        async def text_with_preview_above(self, caption):
            sent.append(caption)

    class Reporter:
        async def dismiss(self):
            pass

        async def report_error(self, stage, error):
            raise AssertionError(f"不应报错: {stage} {error}")

    async def fake_telegraph(cli, parse_result):
        return "https://telegra.ph/fake"

    monkeypatch.setattr(pf, "create_richtext_telegraph", fake_telegraph)
    req = SimpleNamespace(
        config=SettingsConfig(rich_mode=True),
        custom_content="",
        chat_id=123,
        cli=None,
        t_=lambda s: s,
    )
    result = RichTextParseResult(
        title="长文", media=None, markdown_content="正文 " + "![图](https://example.com/a.jpg) " * 50
    )
    ok = asyncio.run(pf.handle_rich_text(req, Sender(), Reporter(), result, "https://mp.weixin.qq.com/s/x"))
    assert ok is True
    assert sent and "telegra.ph/fake" in sent[0]



def test_filter_decorative_images():
    from plugins.helpers import filter_rich_markdown_images

    parts = ["正文"]
    parts += [f"![图](https://example.com/{i}.jpg width=1080 height=608)" for i in range(25)]
    parts.append("![图标](https://example.com/icon.png width=116 height=111)")
    parts.append("![分隔](https://example.com/sep.jpg width=640 height=146)")
    md = "\n\n".join(parts)
    out = asyncio.run(filter_rich_markdown_images(md))
    assert "icon.png" not in out
    assert "sep.jpg" not in out
    assert out.count("example.com/") == 25


def test_filter_small_articles_too():
    # 批次 C #11：≤20 张也过滤，旧数量门槛让小文章图标全漏
    from plugins.helpers import filter_rich_markdown_images

    md = "![图标](https://example.com/icon.png width=116 height=111)"
    assert asyncio.run(filter_rich_markdown_images(md)) == ""
