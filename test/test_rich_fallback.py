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


def test_telegraph_filters_decorative_images(monkeypatch):
    # Telegraph 路径与 TG 富文本一致过滤小图标/分隔图
    import plugins.helpers as helpers

    captured = {}

    async def fake_create_page(html, cli, parse_result):
        captured["html"] = html
        return "https://telegra.ph/fake"

    monkeypatch.setattr(helpers, "create_telegraph_page", fake_create_page)
    md = (
        "正文\n\n![图](https://example.com/a.jpg width=1080 height=608)\n\n"
        "![图标](https://example.com/icon.png width=116 height=111)\n\n"
        "![分隔](https://example.com/sep.jpg width=640 height=146)"
    )
    pr = RichTextParseResult(title="长文", media=None, markdown_content=md)
    url = asyncio.run(helpers.create_richtext_telegraph(None, pr))
    assert url == "https://telegra.ph/fake"
    assert "a.jpg" in captured["html"]
    assert "icon.png" not in captured["html"]
    assert "sep.jpg" not in captured["html"]


def test_article_plain_filters_decorative_images(monkeypatch, tmp_path):
    # 配图相册模式同样过滤，且 processed 与 media refs 同步删
    from PIL import Image

    from services.cache import CacheEntry, CacheParseResult

    paths = []
    for name, size in [("a.jpg", (1080, 608)), ("icon.png", (116, 111)), ("sep.jpg", (640, 146))]:
        p = tmp_path / name
        Image.new("RGB", size).save(p)
        paths.append(p)
    processed = [SimpleNamespace(source=SimpleNamespace(path=p)) for p in paths]
    refs = [SimpleNamespace(url=f"https://example.com/{p.name}") for p in paths]
    captured = {}

    async def fake_send_media(sender, pr, processed_list, caption, **kw):
        captured["processed"] = processed_list
        captured["refs"] = pr.media
        return CacheEntry(parse_result=CacheParseResult(title=pr.title, content=""))

    class FakePersistent:
        async def set(self, key, entry):
            captured["entry"] = entry

    monkeypatch.setattr(pf, "send_media", fake_send_media)
    monkeypatch.setattr(pf, "persistent_cache", FakePersistent())

    class Sender:
        texts = []

        async def text_no_preview(self, text, **kw):
            self.texts.append(text)

    class Reporter:
        async def report(self, text):
            pass

        async def dismiss(self):
            pass

        async def report_error(self, stage, error):
            raise AssertionError(f"不应报错: {stage} {error}")

    pr = RichTextParseResult(title="长文", media=refs, markdown_content="正文")
    pr.content = "正文"
    req = SimpleNamespace(
        config=SettingsConfig(article_rich_text=False),
        custom_content="",
        chat_id=123,
        cli=None,
        t_=lambda s: s,
    )
    ok = asyncio.run(
        pf.handle_article_plain(
            req, Sender(), Reporter(), SimpleNamespace(processed_list=processed), pr, "https://example.com/a"
        )
    )
    assert ok is True
    assert [p.source.path.name for p in captured["processed"]] == ["a.jpg"]
    assert [r.url.rsplit("/", 1)[-1] for r in captured["refs"]] == ["a.jpg"]
