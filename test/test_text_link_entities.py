# 超链接（text_link）消息：可见文本只有锚文本（如“Pixiv”），真实 URL
# 只在 Telegram 实体里。入口只看 text/caption 时整条静默丢弃
# （2026-12-28 实测：一批 Pixiv 超链接消息全无反应）。
from types import SimpleNamespace
from typing import Any, cast

from plugins.parse.guest import _resolve_query
from plugins.parse.handlers import _extract_parse_urls
from services.parser import (
    message_text_for_link_extraction,
    message_text_with_entity_urls,
)


def _entity(url: str, offset: int, length: int) -> SimpleNamespace:
    return SimpleNamespace(type="text_link", url=url, offset=offset, length=length)


def _message(text: str, entities: list[SimpleNamespace]) -> Any:
    return SimpleNamespace(
        text=text, caption=None, entities=entities, caption_entities=None
    )


def test_text_link_urls_extracted_in_order() -> None:
    # 锚文本全是平台名，正文里还有一条不支持的明文链接。
    text = (
        "1. Pixiv\n"
        "2. Pixiv | 说明: https://hoyo.link/example\n"
        "3. Pixiv\n"
        "4. Bilibili"
    )
    entities = [
        _entity("https://www.pixiv.net/artworks/111", 3, 5),
        _entity("https://www.pixiv.net/artworks/222", 12, 5),
        _entity("https://www.pixiv.net/artworks/333", 53, 5),
        _entity("https://www.bilibili.com/opus/444", 62, 8),
    ]
    combined = message_text_for_link_extraction(_message(text, entities))
    urls, only_blacklisted = _extract_parse_urls(combined)
    assert urls == [
        "https://www.pixiv.net/artworks/111",
        "https://www.pixiv.net/artworks/222",
        "https://www.pixiv.net/artworks/333",
        "https://www.bilibili.com/opus/444",
    ]
    assert only_blacklisted is False


def test_caption_text_link_urls_extracted() -> None:
    msg = SimpleNamespace(
        text=None,
        caption="Pixiv",
        entities=None,
        caption_entities=[_entity("https://www.pixiv.net/artworks/555", 0, 5)],
    )
    urls, _ = _extract_parse_urls(message_text_for_link_extraction(msg))
    assert urls == ["https://www.pixiv.net/artworks/555"]


def test_non_text_link_entities_ignored() -> None:
    text = "Pixiv @someone"
    entities = [
        SimpleNamespace(type="text_mention", url=None, offset=6, length=8),
        SimpleNamespace(type="bold", url=None, offset=0, length=5),
    ]
    assert message_text_with_entity_urls(text, entities) == text


def test_utf16_offset_with_emoji() -> None:
    # Telegram offset 按 UTF-16 code unit 计，emoji 占 2 个。
    text = "😀 Pixiv"
    combined = message_text_with_entity_urls(
        text, [_entity("https://www.pixiv.net/artworks/666", 3, 5)]
    )
    urls, _ = _extract_parse_urls(combined)
    assert urls == ["https://www.pixiv.net/artworks/666"]


def test_guest_resolve_query_sees_text_link() -> None:
    msg = _message(
        "Pixiv", [_entity("https://www.pixiv.net/artworks/777", 0, 5)]
    )
    msg.reply_to_message = None
    cli = SimpleNamespace(me=None)
    query = _resolve_query(cast(Any, cli), cast(Any, msg))
    assert query is not None
    assert "https://www.pixiv.net/artworks/777" in query
