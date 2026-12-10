# 微博解析适配的测试：非媒体卡片的容忍已搬进项目自己的 API 层
# （parsers/fork_weibo.py 的 sanitize_weibo_status：会抛错的 page_info
# 原地标成 article，再交给上游 WeiboContent.parse）。
# 直接测 sanitizer + 上游 parse，不再有 ForkPageInfo 这类胶水类。
# 另保留一个“上游原版复现 bug”的测试，说明项目解析器为什么存在。

import asyncio
from copy import deepcopy

import pytest
from parsehub.provider_api.weibo import MediaType, PageInfo, WeiboAPI, WeiboContent
from parsehub.types import ImageParseResult

from parsers.fork_weibo import sanitize_weibo_status
from parsers.hub import ForkParseHub


def test_unpatched_parsehub_reproduces_missing_object_type():
    with pytest.raises(KeyError, match="object_type"):
        PageInfo.parse({"type": 2, "page_title": "Linked status"})


@pytest.mark.parametrize("object_type", [None, "unknown", ""])
def test_non_media_card(object_type):
    card = {"type": 2, "page_pic": "https://example.com/card.jpg", "short_url": "https://t.cn/card"}
    if object_type is not None:
        card["object_type"] = object_type
    before = deepcopy(card)

    sanitize_weibo_status({"page_info": card})
    result = PageInfo.parse(card)

    assert result.object_type == MediaType.ARTICLE
    assert result.media_info is None
    assert result.page_pic == card["page_pic"]
    assert result.short_url == card["short_url"]
    # 清洗只改 object_type 一个字段（标成 article 让上游返回空对象），其余不动。
    assert card == {**before, "object_type": "article"}


def test_article_still_uses_original_parser():
    result = PageInfo.parse({"object_type": "article", "page_pic": "https://example.com/article.jpg"})
    assert result.object_type == MediaType.ARTICLE
    assert result.media_info is None


def test_video_still_uses_original_parser():
    result = PageInfo.parse(
        {
            "object_type": "video",
            "media_info": {
                "format": "mp4",
                "duration": 10,
                "prefetch_size": 0,
                "playback_list": [
                    {
                        "play_info": {
                            "url": "https://example.com/video.mp4",
                            "width": 1920,
                            "height": 1080,
                            "duration": 10,
                        }
                    }
                ],
            },
        }
    )
    assert result.object_type == MediaType.VIDEO
    assert result.media_url == "https://example.com/video.mp4"
    assert (result.width, result.height, result.duration) == (1920, 1080, 10)


def test_unknown_card_with_media_is_not_silently_discarded():
    card = {"object_type": "unknown", "media_info": {"duration": 10}}
    sanitize_weibo_status({"page_info": card})
    assert card["object_type"] == "unknown"
    with pytest.raises(ValueError):
        PageInfo.parse(card)


def test_malformed_video_is_not_silently_discarded():
    card = {"object_type": "video"}
    sanitize_weibo_status({"page_info": card})
    assert card["object_type"] == "video"
    with pytest.raises(KeyError):
        PageInfo.parse(card)


def test_sanitize_mix_media_video_item_and_retweet():
    status = {
        "page_info": {"type": 2, "page_pic": "https://example.com/card.jpg"},
        "mix_media_info": {
            "items": [
                {"type": "video", "data": {"type": 2, "page_pic": "https://example.com/mix.jpg"}},
                {"type": "pic", "data": {"pic_id": "1", "type": "pic", "thumbnail": {"url": "https://x/t.jpg"}, "largest": {"url": "https://x/l.jpg"}}},
            ]
        },
        "retweeted_status": {
            "page_info": {"type": 2, "short_url": "https://t.cn/rt"},
        },
    }

    out = sanitize_weibo_status(status)

    assert out is status
    assert status["page_info"]["object_type"] == "article"
    assert status["mix_media_info"]["items"][0]["data"]["object_type"] == "article"
    assert status["mix_media_info"]["items"][1]["data"]["pic_id"] == "1"
    assert status["retweeted_status"]["page_info"]["object_type"] == "article"
    # 清洗后的整条 status 能走通上游解析，不再抛 KeyError。
    content = WeiboContent.parse(deepcopy(status))
    assert content.data.page_info.object_type == MediaType.ARTICLE


def test_sanitize_leaves_good_cards_alone():
    status = {
        "page_info": {
            "object_type": "video",
            "media_info": {
                "format": "mp4",
                "duration": 10,
                "prefetch_size": 0,
                "playback_list": [
                    {"play_info": {"url": "https://example.com/v.mp4", "width": 1, "height": 1, "duration": 1}}
                ],
            },
        },
    }
    before = deepcopy(status)
    sanitize_weibo_status(status)
    assert status == before


def test_fork_weibo_api_parse_sanitizes_before_upstream_parse(monkeypatch):
    """清洗发生在项目自己的 API 层：ForkWeiboAPI.parse 取数后先清洗，
    再交给上游 WeiboContent.parse，mix 里的坏卡片不再抛 KeyError。"""
    from parsers.fork_weibo import ForkWeiboAPI

    raw = {
        "id": "123",
        "text_raw": "hello",
        "mix_media_info": {
            "items": [
                {"type": "video", "data": {"type": 2, "page_pic": "https://example.com/mix.jpg"}},
                {
                    "type": "pic",
                    "data": {
                        "pic_id": "1",
                        "type": "pic",
                        "thumbnail": {"url": "https://x/t.jpg"},
                        "largest": {"url": "https://x/l.jpg"},
                    },
                },
            ]
        },
    }

    async def statuses_show(self, bid):
        return deepcopy(raw)

    monkeypatch.setattr(WeiboAPI, "statuses_show", statuses_show)
    content = asyncio.run(ForkWeiboAPI().parse("https://weibo.com/1234567890/Abcdef123"))

    assert content.data.mix_media_info.items[0].data.object_type == MediaType.ARTICLE
    assert content.data.mix_media_info.items[0].data.page_pic == "https://example.com/mix.jpg"


def test_status_with_card_preserves_all_four_images(monkeypatch):
    # Minimal synthetic shape of the failing status; no cookies or user data.
    raw = {
        "id": "123",
        "text_raw": "Four images https://t.cn/card",
        "page_info": {"type": 2, "page_title": "Linked status", "short_url": "https://t.cn/card"},
        "pic_infos": {
            str(i): {
                "pic_id": str(i),
                "type": "pic",
                "thumbnail": {"url": f"https://example.com/thumb-{i}.jpg"},
                "largest": {"url": f"https://example.com/image-{i}.jpg", "width": 2048, "height": 2227},
            }
            for i in range(4)
        },
    }

    async def statuses_show(self, bid):
        return deepcopy(raw)

    monkeypatch.setattr(WeiboAPI, "statuses_show", statuses_show)
    result = asyncio.run(ForkParseHub().parse("https://weibo.com/1234567890/Abcdef123"))

    assert isinstance(result, ImageParseResult)
    assert len(result.media) == 4
    assert [image.url for image in result.media] == [f"https://example.com/image-{i}.jpg" for i in range(4)]
    assert all((image.width, image.height) == (2048, 2227) for image in result.media)
    assert "Four images" in result.content
    assert "https://t.cn/card" not in result.content
