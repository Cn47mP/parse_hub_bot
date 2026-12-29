# 对应计划「sender 与解析入口过大」一节：handle_parse 的分发逻辑。
# handle_parse 一个函数 189 行，解析、缓存、处理流程全在一起；这里先把它的
# 分支行为钉住（缓存命中、失败/成功、富文本、GIF、RAW/ZIP、富媒体、回退），
# 以便步骤 2 拆分时有安全网。
# 用假的 ParseService / 缓存 / Pipeline / Reporter 隔离网络、数据库与 Telegram。

import asyncio
from types import SimpleNamespace
from typing import Any, cast

import pytest
from parsehub.types import AniRef, ImageFile, ImageParseResult, ImageRef, RichTextParseResult
from pyrogram.errors import FileReferenceExpired

from plugins.parse import handlers, parse_flow
from plugins.parse.context import ParseRequest
from plugins.parse.handlers import _canonicalize_short_link, _handle_parse_request, handle_parse
from repo.settings import ParseMode, SettingsConfig
from services import CacheEntry, CacheMedia, CacheMediaType, CacheParseResult
from services.pipeline import PipelineResult
from utils.rate_limit import ParseRateLimitExceeded


class FakeMessage:
    def __init__(self) -> None:
        self.chat = SimpleNamespace(id=1001)
        self.id = 8213
        self.from_user = SimpleNamespace(id=777)
        self.calls: list[dict[str, Any]] = []

    async def reply_chat_action(self, action: Any) -> None:
        return None

    def _record(self, kind: str, payload: Any, kwargs: dict[str, Any]) -> SimpleNamespace:
        self.calls.append({"kind": kind, "payload": payload, **kwargs})
        return SimpleNamespace(photo=None, video=None, animation=None, audio=None, document=None)

    async def answer(self, text: str, **kwargs: Any) -> Any:
        return self._record("text", text, kwargs)

    async def answer_rich(self, rich_message: Any, **kwargs: Any) -> Any:
        return self._record("rich", rich_message, kwargs)


REPORTER_INSTANCES: list = []


class FakeReporter:
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.reports: list[str] = []
        self.errors: list[tuple[str, Exception]] = []
        self.dismiss_calls = 0
        REPORTER_INSTANCES.append(self)

    async def report(self, text: str) -> None:
        self.reports.append(text)

    async def report_error(self, stage: str, error: Exception) -> None:
        self.errors.append((stage, error))

    async def dismiss(self) -> None:
        self.dismiss_calls += 1


class FakeCache:
    """按顺序返回预设的 get 结果；记录全部 set 调用。"""

    def __init__(self, get_results: list | None = None) -> None:
        self._get_results = list(get_results or [])
        self.get_calls: list[str] = []
        self.set_calls: list[tuple[str, Any]] = []
        self.remove_calls: list[str] = []

    async def get(self, key: str) -> Any:
        self.get_calls.append(key)
        return self._get_results.pop(0) if self._get_results else None

    async def set(self, key: str, value: Any) -> None:
        self.set_calls.append((key, value))

    async def remove(self, key: str) -> None:
        self.remove_calls.append(key)

    async def pop(self, key: str) -> None:
        self.remove_calls.append(key)


class FakeParseService:
    def __init__(self, raw_url: str = "https://raw.example/1", error: Exception | None = None) -> None:
        self._raw_url = raw_url
        self._error = error
        self.calls = 0

    async def get_raw_url(self, url: str, *args: Any, **kwargs: Any) -> str:
        self.calls += 1
        if self._error is not None:
            raise self._error
        return self._raw_url


_PIPELINE_BEHAVIORS: list[dict[str, Any]] = []
PIPELINE_INSTANCES: list = []


class FakePipeline:
    """按 _PIPELINE_BEHAVIORS 顺序吐出 run() 结果；记录每次实例化。"""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self._behavior = _PIPELINE_BEHAVIORS.pop(0) if _PIPELINE_BEHAVIORS else {"result": None, "waited": False}
        PIPELINE_INSTANCES.append(self)

    def __enter__(self) -> "FakePipeline":
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    @property
    def waited(self) -> bool:
        return self._behavior["waited"]

    def release_lane(self) -> None:
        return None

    async def run(self) -> PipelineResult | None:
        return self._behavior["result"]


def _text_result() -> PipelineResult:
    parse_result = ImageParseResult(
        title="T", photo=[ImageRef(url="https://x/p.jpg", width=1080, height=1920)], content="C"
    )
    return PipelineResult(parse_result=parse_result, processed_list=[])


def _media_result() -> PipelineResult:
    parse_result = ImageParseResult(
        title="T", photo=[ImageRef(url="https://x/p.jpg", width=1080, height=1920)], content="C"
    )
    processed = [SimpleNamespace(source=ImageFile(path="/tmp/p.jpg", width=1080, height=1920), output_paths=["/tmp/p.jpg"])]
    return PipelineResult(parse_result=parse_result, processed_list=cast(Any, processed))


def _cached_entry() -> CacheEntry:
    return CacheEntry(parse_result=CacheParseResult(title="T", content="C"))


def _req(
    msg: FakeMessage,
    *,
    mode: ParseMode = ParseMode.PREVIEW,
    bypass_cache: bool = False,
    config: SettingsConfig | None = None,
    custom_content: str = "",
) -> ParseRequest:
    return ParseRequest(
        cli=cast(Any, None),
        msg=cast(Any, msg),
        url="https://example.com/x",
        mode=mode,
        config=config or SettingsConfig(reply_msg=False, video_cover=False),
        t_=cast(Any, lambda s: s),
        bypass_cache=bypass_cache,
        delete_share_url_msg=True,
        custom_content=custom_content,
    )


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """把 handle_parse 的全部外部依赖换成假实现；各测试只填自己关心的行为。"""
    _PIPELINE_BEHAVIORS.clear()
    PIPELINE_INSTANCES.clear()
    REPORTER_INSTANCES.clear()
    persistent = FakeCache()
    parse_cache = FakeCache()
    reporter = FakeReporter()
    send_calls: dict[str, list] = {"cached": [], "raw": [], "zip": [], "media": []}
    media_entry = CacheEntry(
        parse_result=CacheParseResult(title="T", content="C"),
        media=[CacheMedia(type=CacheMediaType.PHOTO, file_id="p1")],
    )

    async def fake_send_cached(sender: Any, entry: Any, url: str, *, custom_content: str = "") -> None:
        send_calls["cached"].append((entry, url, custom_content))

    async def fake_send_raw(sender: Any, result: Any, rep: Any, *, _t: Any, custom_content: str = "") -> bool:
        send_calls["raw"].append(result)
        return True

    async def fake_send_zip(sender: Any, result: Any, rep: Any, *, _t: Any, custom_content: str = "") -> bool:
        send_calls["zip"].append(result)
        return True

    async def fake_send_media(sender: Any, parse_result: Any, processed: Any, caption: str, *, _t: Any, **kwargs: Any) -> Any:
        send_calls["media"].append((parse_result, processed, caption))
        return media_entry

    # 步骤 2 后解析流程步骤在 parse_flow 模块：依赖打到 parse_flow 上；
    # MessageStatusReporter 由 handlers.handle_parse 构造，仍打 handlers；
    # parse_cache 两处都用（handlers 查解析缓存、parse_flow 写），打同一份假实现。
    monkeypatch.setattr(parse_flow, "ParseService", lambda: FakeParseService())
    monkeypatch.setattr(parse_flow, "persistent_cache", persistent)
    monkeypatch.setattr(parse_flow, "parse_cache", parse_cache)
    monkeypatch.setattr(handlers, "parse_cache", parse_cache)
    monkeypatch.setattr(parse_flow, "ParsePipeline", FakePipeline)
    monkeypatch.setattr(handlers, "MessageStatusReporter", FakeReporter)
    monkeypatch.setattr(parse_flow, "send_cached", fake_send_cached)
    monkeypatch.setattr(parse_flow, "send_raw", fake_send_raw)
    monkeypatch.setattr(parse_flow, "send_zip", fake_send_zip)
    monkeypatch.setattr(parse_flow, "send_media", fake_send_media)
    monkeypatch.setattr(parse_flow, "build_caption", lambda *a, **k: "CAP")
    return {
        "persistent": persistent,
        "parse_cache": parse_cache,
        "reporter": reporter,
        "send_calls": send_calls,
        "media_entry": media_entry,
    }


def _run(req: ParseRequest) -> bool:
    return asyncio.run(handle_parse(req))


# --- 入口与缓存 -------------------------------------------------------------


def test_get_raw_url_failure_reports_and_returns_false(env: dict) -> None:
    msg = FakeMessage()
    import plugins.parse.parse_flow as pf

    pf.ParseService = lambda: FakeParseService(error=ValueError("boom"))  # type: ignore[method-assign]

    assert _run(_req(msg)) is False
    assert REPORTER_INSTANCES[-1].errors[0][0] == "获取原始链接"
    assert isinstance(REPORTER_INSTANCES[-1].errors[0][1], ValueError)


def test_persistent_cache_hit_sends_cached(env: dict) -> None:
    msg = FakeMessage()
    env["persistent"]._get_results.append(_cached_entry())

    assert _run(_req(msg)) is True
    assert len(env["send_calls"]["cached"]) == 1
    assert env["send_calls"]["cached"][0][1] == "https://raw.example/1"
    assert env["parse_cache"].get_calls == []  # 缓存命中不再查解析缓存


def test_persistent_cache_hit_send_failure_falls_back_to_parse(env: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """毒缓存：缓存发送失败删条目并回退解析，不再让同一链接永远失败。"""
    msg = FakeMessage()
    env["persistent"]._get_results.append(_cached_entry())
    _PIPELINE_BEHAVIORS.append({"result": _text_result(), "waited": False})

    async def failing_send_cached(*args: Any, **kwargs: Any) -> None:
        raise FileReferenceExpired()

    monkeypatch.setattr(parse_flow, "send_cached", failing_send_cached)

    assert _run(_req(msg)) is True
    assert env["persistent"].remove_calls == ["https://raw.example/1#video_cover=0"]


def test_bypass_cache_skips_both_caches(env: dict) -> None:
    _PIPELINE_BEHAVIORS.append({"result": _text_result(), "waited": False})
    msg = FakeMessage()

    assert _run(_req(msg, bypass_cache=True)) is True
    assert env["persistent"].get_calls == []
    assert env["parse_cache"].get_calls == []
    # /jxjx 重置：执行时删持久缓存条目 + 失效内存解析缓存（A1）
    assert env["persistent"].remove_calls == ["https://raw.example/1#video_cover=0"]
    assert env["parse_cache"].remove_calls == ["https://raw.example/1"]


def test_pipeline_none_not_waited_returns_false(env: dict) -> None:
    _PIPELINE_BEHAVIORS.append({"result": None, "waited": False})
    assert _run(_req(FakeMessage())) is False


def test_pipeline_waited_cache_hit_sends_cached(env: dict) -> None:
    """Singleflight 等到别人做完：重新查缓存命中，直接发送。"""
    _PIPELINE_BEHAVIORS.append({"result": None, "waited": True})
    env["persistent"]._get_results.extend([None, _cached_entry()])

    assert _run(_req(FakeMessage())) is True
    assert len(env["send_calls"]["cached"]) == 1


def test_pipeline_waited_cache_miss_retries_parse(env: dict) -> None:
    """Singleflight 等完后缓存仍未命中：递归重跑一次（delete_share_url_msg=False）。"""
    _PIPELINE_BEHAVIORS.append({"result": None, "waited": True})
    _PIPELINE_BEHAVIORS.append({"result": _text_result(), "waited": False})
    msg = FakeMessage()

    assert _run(_req(msg)) is True
    assert len(PIPELINE_INSTANCES) == 2
    assert any(c["kind"] == "text" for c in msg.calls)


# --- 结果分发 -----------------------------------------------------------------


def test_text_only_result_sends_text_and_caches(env: dict) -> None:
    _PIPELINE_BEHAVIORS.append({"result": _text_result(), "waited": False})
    msg = FakeMessage()

    assert _run(_req(msg)) is True
    assert [c["kind"] for c in msg.calls] == ["text"]
    assert env["parse_cache"].set_calls != []
    assert env["persistent"].set_calls != []
    assert env["persistent"].set_calls[0][1].parse_result.title == "T"


def test_gif_only_over_threshold_sends_button(env: dict) -> None:
    parse_result = ImageParseResult(
        title="GIFs", photo=[AniRef(url=f"https://x/{i}.gif") for i in range(6)], content="C"
    )
    _PIPELINE_BEHAVIORS.append(
        {"result": PipelineResult(parse_result=parse_result, processed_list=[]), "waited": False}
    )
    msg = FakeMessage()

    assert _run(_req(msg)) is True
    assert [c["kind"] for c in msg.calls] == ["text"]
    assert msg.calls[0]["reply_markup"] is not None  # GIF 下载按钮


def test_raw_mode_calls_send_raw(env: dict) -> None:
    _PIPELINE_BEHAVIORS.append({"result": _media_result(), "waited": False})
    assert _run(_req(FakeMessage(), mode=ParseMode.RAW)) is True
    assert len(env["send_calls"]["raw"]) == 1
    assert env["persistent"].get_calls == []  # RAW 不用缓存


def test_zip_mode_calls_send_zip(env: dict) -> None:
    _PIPELINE_BEHAVIORS.append({"result": _media_result(), "waited": False})
    assert _run(_req(FakeMessage(), mode=ParseMode.ZIP)) is True
    assert len(env["send_calls"]["zip"]) == 1


def test_media_result_calls_send_media_and_caches(env: dict) -> None:
    _PIPELINE_BEHAVIORS.append({"result": _media_result(), "waited": False})
    msg = FakeMessage()

    assert _run(_req(msg)) is True
    assert len(env["send_calls"]["media"]) == 1
    assert env["persistent"].set_calls != []
    assert env["persistent"].set_calls[0][1] == env["media_entry"]


def test_media_upload_failure_reports_and_returns_false(env: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    _PIPELINE_BEHAVIORS.append({"result": _media_result(), "waited": False})

    async def failing_send_media(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("upload boom")

    monkeypatch.setattr(parse_flow, "send_media", failing_send_media)

    assert _run(_req(FakeMessage())) is False
    assert REPORTER_INSTANCES[-1].errors[0][0] == "上传"


def test_richtext_rich_mode_sends_rich_message(env: dict) -> None:
    parse_result = RichTextParseResult(title="T", markdown_content="**hi**")
    _PIPELINE_BEHAVIORS.append(
        {"result": PipelineResult(parse_result=parse_result, processed_list=[]), "waited": False}
    )
    msg = FakeMessage()
    config = SettingsConfig(reply_msg=False, video_cover=False, rich_mode=True)

    assert _run(_req(msg, config=config)) is True
    assert [c["kind"] for c in msg.calls] == ["rich"]
    assert env["persistent"].set_calls[0][1].rich is True


def test_richtext_no_rich_mode_creates_telegraph(env: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    parse_result = RichTextParseResult(title="T", markdown_content="**hi**")
    _PIPELINE_BEHAVIORS.append(
        {"result": PipelineResult(parse_result=parse_result, processed_list=[]), "waited": False}
    )
    telegraph_calls: list = []

    async def fake_telegraph(cli: Any, result: Any) -> str:
        telegraph_calls.append(result)
        return "https://telegra.ph/x"

    monkeypatch.setattr(parse_flow, "create_richtext_telegraph", fake_telegraph)
    msg = FakeMessage()
    config = SettingsConfig(reply_msg=False, video_cover=False, rich_mode=False)

    assert _run(_req(msg, config=config)) is True
    assert telegraph_calls == [parse_result]
    assert [c["kind"] for c in msg.calls] == ["text"]
    assert env["persistent"].set_calls[0][1].telegraph_url == "https://telegra.ph/x"


def test_richtext_telegraph_failure_returns_false(env: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    parse_result = RichTextParseResult(title="T", markdown_content="**hi**")
    _PIPELINE_BEHAVIORS.append(
        {"result": PipelineResult(parse_result=parse_result, processed_list=[]), "waited": False}
    )

    async def failing_telegraph(cli: Any, result: Any) -> str:
        raise RuntimeError("telegraph boom")

    monkeypatch.setattr(parse_flow, "create_richtext_telegraph", failing_telegraph)
    config = SettingsConfig(reply_msg=False, video_cover=False, rich_mode=False)

    assert _run(_req(FakeMessage(), config=config)) is False


def test_rich_media_success_wiring(env: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """富媒体模式：build_rich_media_blocks + send_rich_media 成功后写缓存。"""
    _PIPELINE_BEHAVIORS.append({"result": _media_result(), "waited": False})
    rich_calls: list = []

    async def fake_send_rich_media(sender: Any, blocks: Any, caption_blocks: Any, *, slideshow: bool) -> Any:
        rich_calls.append((blocks, caption_blocks, slideshow))
        return [CacheMedia(type=CacheMediaType.PHOTO, file_id="p1")]

    async def fake_build_rich_media_blocks(*args: Any, **kwargs: Any) -> list:
        return []

    monkeypatch.setattr(parse_flow, "build_rich_media_blocks", fake_build_rich_media_blocks)
    monkeypatch.setattr(parse_flow, "send_rich_media", fake_send_rich_media)
    config = SettingsConfig(reply_msg=False, video_cover=False, rich_media_mode=True, rich_slideshow=False)

    assert _run(_req(FakeMessage(), config=config)) is True
    assert len(rich_calls) == 1
    assert rich_calls[0][2] is False
    assert env["persistent"].set_calls != []
    assert env["send_calls"]["media"] == []  # 富媒体成功后不再走常规发送


def test_rich_media_build_failure_falls_back_to_send_media(env: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """富媒体块构建失败：退回常规媒体发送。"""
    _PIPELINE_BEHAVIORS.append({"result": _media_result(), "waited": False})

    async def failing_build(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("blocks boom")

    monkeypatch.setattr(parse_flow, "build_rich_media_blocks", failing_build)
    config = SettingsConfig(reply_msg=False, video_cover=False, rich_media_mode=True)

    assert _run(_req(FakeMessage(), config=config)) is True
    assert len(env["send_calls"]["media"]) == 1


# --- _handle_parse_request 包装层 --------------------------------------------


def test_handle_parse_request_rate_limit_notify(env: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    async def limited(req: Any) -> bool:
        raise ParseRateLimitExceeded(5.0, should_notify=True)

    monkeypatch.setattr(handlers, "handle_parse", limited)
    msg = FakeMessage()

    assert asyncio.run(_handle_parse_request(_req(msg))) is False
    assert len(msg.calls) == 1  # 通知用户稍后重试
    assert "5.0" in msg.calls[0]["payload"]


def test_handle_parse_request_rate_limit_silent(env: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    async def limited(req: Any) -> bool:
        raise ParseRateLimitExceeded(5.0, should_notify=False)

    monkeypatch.setattr(handlers, "handle_parse", limited)
    msg = FakeMessage()

    assert asyncio.run(_handle_parse_request(_req(msg))) is False
    assert msg.calls == []


def test_handle_parse_request_passthrough(env: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    async def ok(req: Any) -> bool:
        return True

    monkeypatch.setattr(handlers, "handle_parse", ok)
    assert asyncio.run(_handle_parse_request(_req(FakeMessage()))) is True

    async def bad(req: Any) -> bool:
        return False

    monkeypatch.setattr(handlers, "handle_parse", bad)
    assert asyncio.run(_handle_parse_request(_req(FakeMessage()))) is False


# --- 短链规范化（handlers 内的小工具） ----------------------------------------


@pytest.mark.parametrize(
    "url,expected",
    [
        ("https://v.douyin.com/AbCdEf/2.87", "https://v.douyin.com/AbCdEf/"),
        ("https://v.douyin.com/AbCdEf/", "https://v.douyin.com/AbCdEf/"),
        ("https://b23.tv/Aa1Bb2C", "https://b23.tv/Aa1Bb2C"),
        # b23 code 固定 7 位，文案数字粘连码尾（8 位）按 7 位截断
        ("https://b23.tv/Dd3Ee4F5", "https://b23.tv/Dd3Ee4F"),
        ("https://www.douyin.com/video/123", "https://www.douyin.com/video/123"),
        # 微信公众号短链 token 固定 22 位，下一条抖音分享数字粘连码尾按 22 位截断
        (
            "https://mp.weixin.qq.com/s/Aa1Bb2Cc3Dd4Ee5Ff6Gg7H9.28",
            "https://mp.weixin.qq.com/s/Aa1Bb2Cc3Dd4Ee5Ff6Gg7H",
        ),
        (
            "https://mp.weixin.qq.com/s/Aa1Bb2Cc3Dd4Ee5Ff6Gg7H",
            "https://mp.weixin.qq.com/s/Aa1Bb2Cc3Dd4Ee5Ff6Gg7H",
        ),
        # 正常 query 保留；/s?__biz= 长链形态不动
        (
            "https://mp.weixin.qq.com/s/Aa1Bb2Cc3Dd4Ee5Ff6Gg7H?scene=1",
            "https://mp.weixin.qq.com/s/Aa1Bb2Cc3Dd4Ee5Ff6Gg7H?scene=1",
        ),
        (
            "https://mp.weixin.qq.com/s?__biz=MzA4MjQxNjQzMA==&mid=1&idx=1&sn=abc",
            "https://mp.weixin.qq.com/s?__biz=MzA4MjQxNjQzMA==&mid=1&idx=1&sn=abc",
        ),
        ("not-a-url", "not-a-url"),
    ],
)
def test_canonicalize_short_link(url: str, expected: str) -> None:
    assert _canonicalize_short_link(url) == expected
