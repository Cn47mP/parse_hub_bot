# 推特短视频启发式转实况（/cfg「推特短视频转实况」）：
# X 无原生动态照片，混排帖子里的 ≤3 秒视频按实况发送；
# 将来 X 官方支持后删掉这层转换，改走官方类型映射。
import asyncio
from types import SimpleNamespace

from parsehub import Platform
from parsehub.types import AniRef, ImageRef, LivePhotoRef, MultimediaParseResult, VideoRef

from plugins.parse.parse_flow import cache_key_url
from plugins.settings.models import BOOL_SWITCH_MAP, SWITCH_GROUPS
from repo.settings import SettingsConfig
from services.pipeline import ParsePipeline


def _pipeline(**overrides) -> ParsePipeline:
    kwargs = {
        "singleflight": False,
        "skip_media_processing": False,
        "twitter_live_photo": True,
        "t": lambda s: s,
    }
    kwargs.update(overrides)
    reporter = SimpleNamespace(
        report=lambda text: asyncio.sleep(0),
        report_error=lambda stage, e: asyncio.sleep(0),
        dismiss=lambda: asyncio.sleep(0),
    )
    return ParsePipeline("https://x.com/a/status/1", "https://x.com/a/status/1", reporter, **kwargs)


def _video(duration: int = 3, thumb: str | None = "https://pbs.twimg.com/thumb.jpg") -> VideoRef:
    return VideoRef(
        url="https://video.twimg.com/v.mp4",
        thumb_url=thumb,
        width=720,
        height=960,
        duration=duration,
    )


def _result(media, platform=Platform.TWITTER) -> MultimediaParseResult:
    result = MultimediaParseResult(title="t", content="c", media=media)
    result.raw_url = "https://x.com/a/status/1"
    result.platform = platform
    return result


def _mixed():
    return _result(
        [
            _video(),
            ImageRef(url="https://pbs.twimg.com/a.jpg", width=1440, height=1920),
            _video(),
        ]
    )


def test_twitter_mixed_short_videos_convert_to_live():
    source = _mixed()
    converted = _pipeline()._maybe_convert_twitter_live_photos(source)

    assert converted is not source
    kinds = [type(m).__name__ for m in converted.media]
    assert kinds == ["LivePhotoRef", "ImageRef", "LivePhotoRef"]
    live = converted.media[0]
    assert isinstance(live, LivePhotoRef)
    assert live.url == "https://pbs.twimg.com/thumb.jpg"  # 静态图 = 视频封面
    assert live.video_url == "https://video.twimg.com/v.mp4"
    assert live.duration == 3 and live.width == 720 and live.height == 960
    # 原始结果不被改动（解析缓存存它，关开关/raw 仍拿原形态）
    assert isinstance(source.media[0], VideoRef)
    assert converted.title == "t" and converted.raw_url == source.raw_url
    assert converted.platform is Platform.TWITTER


def test_twitter_live_photo_conservative_boundaries():
    # 单条短视频（无图片混排）不转
    single = _result([_video()])
    assert _pipeline()._maybe_convert_twitter_live_photos(single) is single
    # 帖内任一视频 >3 秒，整帖不转（不部分转换）
    long_mixed = _result([_video(), ImageRef(url="https://img/a.jpg"), _video(duration=5)])
    assert _pipeline()._maybe_convert_twitter_live_photos(long_mixed) is long_mixed
    # 混有 GIF 不转
    with_gif = _result([_video(), ImageRef(url="https://img/a.jpg"), AniRef(url="https://x/g.mp4")])
    assert _pipeline()._maybe_convert_twitter_live_photos(with_gif) is with_gif
    # 缺封面不转
    no_thumb = _result([_video(thumb=None), ImageRef(url="https://img/a.jpg")])
    assert _pipeline()._maybe_convert_twitter_live_photos(no_thumb) is no_thumb
    # 非推特平台不转
    other = _result(
        [_video(), ImageRef(url="https://img/a.jpg")],
        platform=Platform.WEIBO,
    )
    assert _pipeline()._maybe_convert_twitter_live_photos(other) is other


def test_twitter_live_photo_switch_and_raw_zip():
    mixed = _mixed()
    # /cfg 关闭不转
    assert _pipeline(twitter_live_photo=False)._maybe_convert_twitter_live_photos(mixed) is mixed
    # raw/zip（skip_media_processing）不转，保留原始视频文件
    assert _pipeline(skip_media_processing=True)._maybe_convert_twitter_live_photos(mixed) is mixed
    # pipeline 默认关：inline/guest 等未显式传开关的调用方保持原行为
    assert _pipeline(twitter_live_photo=False)._twitter_live_photo is False


def test_twitter_live_photo_cfg_switch_registered():
    assert SettingsConfig().twitter_live_photo is True
    switch = BOOL_SWITCH_MAP["tl"]
    assert switch.field == "twitter_live_photo"
    assert switch.get_value(SettingsConfig()) is True
    assert any("tl" in group.codes for group in SWITCH_GROUPS)


def test_twitter_live_photo_cache_key_separates_switch_states():
    on = SimpleNamespace(config=SettingsConfig(twitter_live_photo=True))
    off = SimpleNamespace(config=SettingsConfig(twitter_live_photo=False))
    url = "https://x.com/a/status/1"
    assert cache_key_url(url, on) == f"{url}#twitter_live=1"
    assert cache_key_url(url, off) == f"{url}#twitter_live=0"
    # 非推特链接的缓存键不受影响
    other = "https://www.douyin.com/video/1"
    assert cache_key_url(other, on) == other
