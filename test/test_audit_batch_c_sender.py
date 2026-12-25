# 全面审查批次 C：Telegram 发送层回归测试。
import asyncio
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from parsehub.types import ImageFile, ImageParseResult, ImageRef, MusicFile, VideoFile
from PIL import Image
from pyrogram.errors import FloodWait, Forbidden
from pyrogram.types import InputMediaPhoto

import plugins.helpers as helpers
import plugins.parse.parse_flow as parse_flow
import plugins.parse.reporters as reporters
import plugins.parse.sender_core as sender_core
import plugins.parse.sender_live as sender_live
import plugins.parse.sender_media as sender_media
import plugins.parse.sender_modes as sender_modes
from plugins.helpers import (
    build_caption_by_str,
    filter_rich_markdown_images,
    parsed_text_len,
    plan_caption,
    split_text_chunks,
)
from plugins.parse.reporters import InlineStatusReporter, MessageStatusReporter, _error_text
from plugins.parse.rich import (
    build_rich_media_blocks,
    cached_rich_media_blocks,
    rich_media_messages,
)
from plugins.parse.sender import MessageSender
from plugins.parse.sender_cached import send_cached_multi
from plugins.parse.sender_media import build_gif_button, send_multi
from repo.settings import SettingsConfig
from services.cache import CacheEntry, CacheMedia, CacheMediaType, CacheParseResult
from services.covers import prefetch_covers
from services.pipeline import PipelineResult, ProcessedMedia
from utils.helpers import PartialSendError


def _sender(msg: Any, cli: Any = None, **cfg: Any) -> MessageSender:
    cfg.setdefault("reply_msg", False)
    return MessageSender(cli=cast(Any, cli), msg=cast(Any, msg), config=SettingsConfig(**cfg))


class _Msg:
    def __init__(self, chat_id: int = 1001) -> None:
        self.id = 42
        self.chat = SimpleNamespace(id=chat_id, is_forum=False)
        self.message_thread_id = 7
        self.direct_messages_topic_id = None
        self.business_connection_id = "bc-1"
        self.calls: list[tuple[str, Any, dict]] = []

    async def reply_chat_action(self, action: Any) -> None:
        pass

    def _rec(self, kind: str, payload: Any = None, **kw: Any) -> SimpleNamespace:
        self.calls.append((kind, payload, kw))
        return SimpleNamespace(
            id=99,
            photo=SimpleNamespace(file_id="p-id") if kind == "photo" else None,
            video=SimpleNamespace(file_id="v-id", width=720, height=1280, duration=3, video_cover=None)
            if kind == "video"
            else None,
            animation=SimpleNamespace(file_id="a-id") if kind == "animation" else None,
            audio=SimpleNamespace(file_id="au-id") if kind == "audio" else None,
            document=SimpleNamespace(file_id="d-id") if kind == "document" else None,
        )

    async def answer(self, text: str, **kw: Any) -> Any:
        return self._rec("text", text, **kw)

    async def answer_photo(self, photo: Any, **kw: Any) -> Any:
        return self._rec("photo", photo, **kw)

    async def answer_video(self, video: Any, **kw: Any) -> Any:
        return self._rec("video", video, **kw)

    async def answer_animation(self, animation: Any, **kw: Any) -> Any:
        return self._rec("animation", animation, **kw)

    async def answer_audio(self, audio: Any, **kw: Any) -> Any:
        return self._rec("audio", audio, **kw)

    async def answer_document(self, document: Any, **kw: Any) -> Any:
        return self._rec("document", document, **kw)

    async def answer_media_group(self, media: Any, **kw: Any) -> Any:
        return [self._rec("group_item", m, **kw) for m in media]


# --- #5 caption 计划 -------------------------------------------------------


def test_plan_caption_parsed_length_and_split() -> None:
    long_link = "**[" + "x" * 100 + "](https://example.com/" + "y" * 2000 + ")**"
    assert parsed_text_len(long_link) < 200  # URL 不计入解析后长度
    assert plan_caption(long_link) == (long_link, None)
    caption, overflow = plan_caption("字" * 2000)
    assert caption == "" and overflow == "字" * 2000
    chunks = split_text_chunks("段" * 9000)
    assert len(chunks) >= 3
    assert all(parsed_text_len(c) <= 4000 for c in chunks)
    assert "".join(chunks) == "段" * 9000


def test_send_media_long_caption_separated(tmp_path: Path) -> None:
    photo = tmp_path / "p.jpg"
    Image.new("RGB", (100, 100)).save(photo)
    result = ImageParseResult(title="T", photo=[ImageRef(url="https://x/p.jpg")], content="c")
    processed = ProcessedMedia(ImageFile(path=str(photo), width=100, height=100), [photo])
    msg = _Msg()
    entry = asyncio.run(
        sender_media.send_media(_sender(msg), result, [processed], "字" * 2000, _t=None)
    )
    assert entry is not None
    photo_call = next(c for c in msg.calls if c[0] == "photo")
    assert photo_call[2]["caption"] == ""
    texts = [c[1] for c in msg.calls if c[0] == "text"]
    assert texts == ["字" * 2000]


# --- #12 标题/来源转义 ------------------------------------------------------


def test_caption_title_escaped_content_preserved() -> None:
    caption = build_caption_by_str(
        title="[点我](https://evil.example) **未闭合 <a>",
        content="正文 **加粗** [链接](https://ok.example)",
        raw_url="https://example.com/a'b?x=1&y=2",
    )
    assert "[点我](https://evil.example)" not in caption
    assert "&#91;点我&#93;" in caption
    assert "**加粗**" in caption  # 正文平台 markdown 保留
    assert "href='https://example.com/a&#39;b?x=1&amp;y=2'" in caption


# --- #11 富文本图片过滤 -----------------------------------------------------


def test_filter_separator_600x220_and_icon() -> None:
    md = (
        "正文\n![sep](https://x/s.png width=600 height=220)\n"
        "![icon](https://x/i.png width=116 height=111)\n"
        "![keep](https://x/k.png width=800 height=600)"
    )
    out = asyncio.run(filter_rich_markdown_images(md))
    assert "s.png" not in out and "i.png" not in out and "k.png" in out


def test_probe_image_size_streaming_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    read_total = 0

    class _Resp:
        status_code = 200

        def raise_for_status(self) -> None:
            pass

        async def aiter_bytes(self, chunk_size: int = 8192):
            nonlocal read_total
            for _ in range(100):
                read_total += chunk_size
                yield b"\x00" * chunk_size

        async def __aenter__(self) -> "_Resp":
            return self

        async def __aexit__(self, *a: Any) -> None:
            pass

    class _Client:
        def stream(self, method: str, url: str, headers: dict | None = None) -> _Resp:
            return _Resp()

        async def __aenter__(self) -> "_Client":
            return self

        async def __aexit__(self, *a: Any) -> None:
            pass

    assert asyncio.run(helpers._probe_image_size(_Client(), "https://x/big.png")) is None
    assert read_total <= helpers._PROBE_MAX_BYTES + 16384


# --- #7 FloodWait 冷却 -------------------------------------------------------


def test_flood_cooldown_over_cap_fails_fast(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sender_core, "_flood_cooldown_until", time.monotonic() + 300)
    called = False

    async def fn() -> None:
        nonlocal called
        called = True

    with pytest.raises(FloodWait):
        asyncio.run(sender_core.flood_retry(fn))
    assert called is False  # 不发新请求


def test_flood_cooldown_rechecks_after_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    now = [1000.0]
    monkeypatch.setattr(sender_core.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(sender_core, "_flood_cooldown_until", 1005.0)
    sleeps: list[float] = []

    async def fake_sleep(d: float) -> None:
        sleeps.append(d)
        now[0] += d
        if len(sleeps) == 1:
            sender_core._flood_cooldown_until = now[0] + 3  # 睡眠期间被延长

    monkeypatch.setattr(sender_core.asyncio, "sleep", fake_sleep)
    asyncio.run(sender_core._wait_flood_cooldown())
    assert len(sleeps) == 2  # 复查后继续等
    assert now[0] >= sender_core._flood_cooldown_until


def test_document_downgrade_excludes_flood(tmp_path: Path) -> None:
    photo = tmp_path / "p.jpg"
    Image.new("RGB", (10, 10)).save(photo)

    class _FloodMsg(_Msg):
        async def answer_photo(self, photo: Any, **kw: Any) -> Any:
            raise Forbidden()

    msg = _FloodMsg()
    with pytest.raises(Forbidden):
        asyncio.run(
            sender_media.send_single(
                _sender(msg), [InputMediaPhoto(media=str(photo))], [], "CAP"
            )
        )
    assert [c for c in msg.calls if c[0] == "document"] == []


# --- #3/#9 缓存发送 ----------------------------------------------------------


def _cache_media(fid: str, t: CacheMediaType = CacheMediaType.PHOTO) -> CacheMedia:
    return CacheMedia(type=t, file_id=fid)


def test_cached_multi_partial_and_caption_by_index() -> None:
    media = [_cache_media("same")] * 12  # 同 file_id 重复：值相等会多批挂 caption
    msg = _Msg()
    groups: list[list] = []
    orig = msg.answer_media_group

    async def group(batch: Any = None, media: Any = None, **kw: Any) -> Any:
        batch = media if batch is None else batch
        groups.append(list(batch))
        if len(groups) == 2:
            raise RuntimeError("boom")
        return await orig(batch, **kw)

    msg.answer_media_group = group  # type: ignore[method-assign]
    with pytest.raises(PartialSendError) as ei:
        asyncio.run(send_cached_multi(_sender(msg), media, "CAP", video_cover=False))
    assert ei.value.sent_count == 10
    captions = [m.caption for g in groups for m in g if m.caption]
    assert captions == ["CAP"]  # 只挂末批一次（值相等判断会两批都挂）
    assert groups[1][0].caption == "CAP" and not groups[0][0].caption


def test_cached_multi_audio_not_dropped() -> None:
    media = [_cache_media("p1"), _cache_media("au1", CacheMediaType.AUDIO)]
    msg = _Msg()
    asyncio.run(send_cached_multi(_sender(msg), media, "CAP", video_cover=False))
    kinds = [c[0] for c in msg.calls]
    assert "audio" in kinds


def test_try_cached_send_partial_keeps_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    removed: list[str] = []

    class _Cache:
        async def get(self, key: str) -> CacheEntry:
            return CacheEntry(parse_result=CacheParseResult(title="T"))

        async def remove(self, key: str) -> None:
            removed.append(key)

    async def partial_send(*a: Any, **k: Any) -> None:
        raise PartialSendError("half", sent_count=3)

    monkeypatch.setattr(parse_flow, "persistent_cache", _Cache())
    monkeypatch.setattr(parse_flow, "send_cached", partial_send)
    req = SimpleNamespace(bypass_cache=False, config=SettingsConfig(), custom_content=None,
                          t_=lambda s: s)
    errors: list = []

    class _Reporter:
        async def report_error(self, stage: str, e: Exception) -> None:
            errors.append(e)

    result = asyncio.run(
        parse_flow.try_cached_send(cast(Any, None), "https://x/1", cast(Any, req), cast(Any, _Reporter()))
    )
    assert result is False  # 终结失败，不回退解析
    assert removed == []  # 保留缓存
    assert len(errors) == 1  # 通知缺失


def test_try_cached_send_flood_keeps_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    removed: list[str] = []

    class _Cache:
        async def get(self, key: str) -> CacheEntry:
            return CacheEntry(parse_result=CacheParseResult(title="T"))

        async def remove(self, key: str) -> None:
            removed.append(key)

    async def flood_send(*a: Any, **k: Any) -> None:
        raise FloodWait(60)

    monkeypatch.setattr(parse_flow, "persistent_cache", _Cache())
    monkeypatch.setattr(parse_flow, "send_cached", flood_send)
    req = SimpleNamespace(bypass_cache=False, config=SettingsConfig(), custom_content=None,
                          t_=lambda s: s)
    result = asyncio.run(parse_flow.try_cached_send(cast(Any, None), "https://x/1", cast(Any, req)))
    assert result is False and removed == []


# --- #4 多批部分成功 ----------------------------------------------------------


def test_send_multi_animation_then_album_failure_partial(tmp_path: Path) -> None:
    from pyrogram.types import InputMediaAnimation

    anim = tmp_path / "a.gif"
    anim.write_bytes(b"x")
    photo = tmp_path / "p.jpg"
    Image.new("RGB", (10, 10)).save(photo)

    class _FailGroupMsg(_Msg):
        async def answer_media_group(self, media: Any, **kw: Any) -> Any:
            raise RuntimeError("group boom")

        async def answer_document(self, document: Any, **kw: Any) -> Any:
            raise RuntimeError("doc boom")

    msg = _FailGroupMsg()
    with pytest.raises(PartialSendError) as ei:
        asyncio.run(send_multi(
            _sender(msg),
            [InputMediaPhoto(media=str(photo)), InputMediaPhoto(media=str(photo))],
            [InputMediaAnimation(media=str(anim))],
            "CAP", [], _t=lambda s: s,
        ))
    assert ei.value.sent_count >= 1  # 动画已发


def test_send_raw_partial_no_retry_and_trailing_text_best_effort(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(sender_modes, "build_caption", lambda *a, **k: "CAP")
    files = []
    for i in range(12):
        f = tmp_path / f"{i}.jpg"
        f.write_bytes(b"x")
        files.append(f)
    result = SimpleNamespace(
        parse_result=SimpleNamespace(media=[]),
        processed_list=[SimpleNamespace(output_paths=[f], source=SimpleNamespace(path=f)) for f in files],
        cleanup=lambda: None,
    )
    groups = 0
    errors: list = []

    class _Sender:
        config = SettingsConfig()

        async def upload_document(self) -> None:
            pass

        async def media_group(self, batch: Any) -> Any:
            nonlocal groups
            groups += 1
            if groups == 2:
                raise RuntimeError("second batch boom")
            return [SimpleNamespace() for _ in batch]

        async def overflow_text(self, text: str) -> None:
            pass

    class _Reporter:
        async def report(self, text: str) -> None:
            pass

        async def report_error(self, stage: str, e: Exception) -> None:
            errors.append(e)

        async def dismiss(self) -> None:
            pass

    marked: list[bool] = []
    monkeypatch.setattr(sender_modes, "mark_partial_failure", lambda: marked.append(True))
    ok = asyncio.run(
        sender_modes.send_raw(cast(Any, _Sender()), cast(Any, result), cast(Any, _Reporter()),
                              _t=cast(Any, lambda s: s))
    )
    assert ok is False and marked == [True] and len(errors) == 1


# --- #6 富媒体 ----------------------------------------------------------------


def _pipeline_result(processed: list[ProcessedMedia], tmp_path: Path) -> PipelineResult:
    return PipelineResult(
        parse_result=ImageParseResult(
            title="t",
            photo=[ImageRef(url=f"https://x/{i}.jpg") for i in range(len(processed))],
            content="",
        ),
        processed_list=processed,
        output_dir=tmp_path,
    )


def test_rich_as_photos_photo_blocks_and_unknown_document(tmp_path: Path) -> None:
    frame = tmp_path / "f.jpg"
    Image.new("RGB", (100, 100)).save(frame)
    video = tmp_path / "v.mp4"
    video.write_bytes(b"x")
    carousel = ProcessedMedia(
        VideoFile(path=str(video), width=720, height=1280, duration=3), [frame], as_photos=True
    )
    unknown = ProcessedMedia(
        cast(Any, SimpleNamespace(path=str(video), width=0, height=0, duration=0)), [video]
    )
    blocks = asyncio.run(
        build_rich_media_blocks(_pipeline_result([carousel, unknown], tmp_path), video_cover=False)
    )
    kinds = [type(b).__name__ for b in blocks]
    assert kinds == ["InputRichBlockPhoto", "InputRichBlockDocument"]


def test_rich_music_and_cached_audio_blocks(tmp_path: Path) -> None:
    audio = tmp_path / "a.mp3"
    audio.write_bytes(b"x")
    music = ProcessedMedia(MusicFile(path=str(audio)), [audio])
    blocks = asyncio.run(
        build_rich_media_blocks(_pipeline_result([music], tmp_path), video_cover=False)
    )
    assert type(blocks[0]).__name__ == "InputRichBlockAudio"
    cached = cached_rich_media_blocks([_cache_media("au", CacheMediaType.AUDIO)])
    assert type(cached[0]).__name__ == "InputRichBlockAudio"


def test_rich_standalone_counts_toward_limit() -> None:
    from pyrogram.types import InputMediaDocument, InputRichBlockDocument, InputRichBlockPhoto

    gallery = [InputRichBlockPhoto(InputMediaPhoto(media=f"p{i}")) for i in range(49)]
    docs = [
        InputRichBlockDocument(InputMediaDocument(media=f"d{i}")) for i in range(5)
    ]
    messages = rich_media_messages(gallery + docs, [], slideshow=True, limit=50)

    def media_count(blocks: list) -> int:
        n = 0
        for b in blocks:
            inner = getattr(b, "blocks", None)
            n += media_count(inner) if inner else 1
        return n

    for m in messages:
        assert media_count(m.blocks) <= 50
    assert sum(media_count(m.blocks) for m in messages) == 54


@pytest.mark.parametrize(
    "gallery_count,standalone_count",
    [(100, 49), (51, 49), (50, 1), (99, 50), (120, 30), (49, 5), (200, 49), (10, 60)],
)
def test_rich_chunks_never_exceed_limit(gallery_count: int, standalone_count: int) -> None:
    # C1: 任意 gallery/standalone 组合每条 ≤limit 且总数不丢
    from pyrogram.types import InputMediaDocument, InputRichBlockDocument, InputRichBlockPhoto

    gallery = [InputRichBlockPhoto(InputMediaPhoto(media=f"p{i}")) for i in range(gallery_count)]
    docs = [InputRichBlockDocument(InputMediaDocument(media=f"d{i}")) for i in range(standalone_count)]
    for slideshow in (True, False):
        messages = rich_media_messages(gallery + docs, [], slideshow=slideshow, limit=50)

        def media_count(blocks: list) -> int:
            n = 0
            for b in blocks:
                inner = getattr(b, "blocks", None)
                n += media_count(inner) if inner else 1
            return n

        assert all(media_count(m.blocks) <= 50 for m in messages)
        assert sum(media_count(m.blocks) for m in messages) == gallery_count + standalone_count


def test_send_rich_media_empty_raises() -> None:
    with pytest.raises(ValueError):
        asyncio.run(sender_modes.send_rich_media(cast(Any, None), [], [], slideshow=False))


# --- #1/#2 实况 ---------------------------------------------------------------


def test_live_get_messages_failure_not_fallback(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    photo = tmp_path / "p.jpg"
    Image.new("RGB", (100, 100)).save(photo)
    video = tmp_path / "v.mp4"
    video.write_bytes(b"x")
    seen: dict = {}

    async def fake_send(cli: Any, chat_id: Any, items: Any, *, caption: str, **kw: Any) -> list[int]:
        seen.update(kw)
        return [101]

    monkeypatch.setattr(sender_live, "send_live_photos", fake_send)

    class _Cli:
        async def resolve_peer(self, chat_id: Any) -> Any:
            from pyrogram import raw

            return raw.types.InputPeerUser(user_id=1, access_hash=2)

        async def get_messages(self, chat_id: int, mid: int) -> Any:
            raise RuntimeError("get boom")

    msg = _Msg()
    sender = MessageSender(
        cli=cast(Any, _Cli()), msg=cast(Any, msg),
        config=SettingsConfig(reply_msg=True), delete_after_seconds=60,
    )
    # get_messages 失败只记日志，发送成功不冒泡、不回退重发
    asyncio.run(sender_live.send_as_live_photos(sender, [(photo, video, 100, 100, 3000)], "cap"))
    assert seen["business_connection_id"] == "bc-1"
    assert seen["reply_to"] is not None
    assert seen["invoke"] is sender_core.flood_retry


# --- #8 Reporter ---------------------------------------------------------------


def test_error_text_escaped_truncated() -> None:
    text = _error_text("上传错误:", RuntimeError("```evil``` " + "x" * 10000))
    assert "```evil" not in text
    assert len(text) <= 4096
    assert text.endswith("```")


def test_reporter_dismiss_and_hide_error_best_effort() -> None:
    reporter = MessageStatusReporter.__new__(MessageStatusReporter)
    deleted: list[bool] = []

    class _Progress:
        async def delete(self) -> None:
            deleted.append(True)
            raise RuntimeError("delete boom")

    reporter._msg = cast(Any, _Progress())
    reporter._closed = False
    reporter._worker = None
    reporter._pending = None
    reporter._last_text = ""
    reporter._config = SettingsConfig(hide_error=True)
    reporter._t = lambda s: s  # type: ignore[method-assign]
    # hide_error: dismiss 进度消息，删除抛错也不冒泡
    asyncio.run(reporter.report_error("上传", RuntimeError("boom")))
    assert deleted == [True]


def test_keep_error_log_controls_auto_delete(monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    monkeypatch.setattr(reporters.asyncio, "sleep", fake_sleep)

    def make_reporter(keep: bool, deleted: list[bool]) -> MessageStatusReporter:
        reporter = MessageStatusReporter.__new__(MessageStatusReporter)

        class _Progress:
            text = ""

            async def delete(self) -> None:
                deleted.append(True)

        async def fake_edit(text: str, **kwargs: Any) -> None:
            pass

        reporter._msg = cast(Any, _Progress())
        reporter._closed = False
        reporter._worker = None
        reporter._pending = None
        reporter._error_cleanup_task = None
        reporter._config = SettingsConfig(keep_error_log=keep)
        reporter._t = lambda s: s  # type: ignore[method-assign]
        reporter._edit_text = fake_edit  # type: ignore[method-assign]
        return reporter

    async def run() -> None:
        kept_deleted: list[bool] = []
        kept = make_reporter(True, kept_deleted)
        await kept.report_error("上传", RuntimeError("boom"))
        assert kept._error_cleanup_task is None
        assert kept_deleted == []

        dropped_deleted: list[bool] = []
        dropped = make_reporter(False, dropped_deleted)
        await dropped.report_error("上传", RuntimeError("boom"))
        assert dropped._error_cleanup_task is not None
        await dropped._error_cleanup_task
        assert dropped_deleted == [True]

    asyncio.run(run())
    assert sleeps == [15]


def test_keep_error_log_controls_inline_restore(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_sleep(seconds: float) -> None:
        assert seconds == 15

    monkeypatch.setattr(reporters.asyncio, "sleep", fake_sleep)

    def make_reporter(keep: bool, edits: list[str]) -> InlineStatusReporter:
        reporter = InlineStatusReporter.__new__(InlineStatusReporter)

        async def fake_edit_inline(inline_message_id: str, text: str, **kwargs: Any) -> None:
            edits.append(text)

        reporter._mid = "mid-1"
        reporter._caption = "原说明"
        reporter._closed = False
        reporter._worker = None
        reporter._pending = None
        reporter._error_cleanup_task = None
        reporter._user_config = SettingsConfig(keep_error_log=keep)
        reporter._t = lambda s: s  # type: ignore[method-assign]
        reporter._edit_inline_text = fake_edit_inline  # type: ignore[method-assign]
        return reporter

    async def run() -> None:
        kept_edits: list[str] = []
        kept = make_reporter(True, kept_edits)
        await kept.report_error("上传", RuntimeError("boom"))
        assert kept._error_cleanup_task is None
        assert len(kept_edits) == 1 and "boom" in kept_edits[0]

        dropped_edits: list[str] = []
        dropped = make_reporter(False, dropped_edits)
        await dropped.report_error("上传", RuntimeError("boom"))
        assert dropped._error_cleanup_task is not None
        await dropped._error_cleanup_task
        assert dropped_edits[-1] == "原说明"

    asyncio.run(run())


# --- #10 封面按下标 ------------------------------------------------------------


def test_prefetch_covers_same_url_different_aspect(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    import services.covers as covers_mod
    from services.media import make_thumb

    async def fake_fetch(url: str, out_path: str, *, aspect: float | None = None, client: Any = None) -> Any:
        src = Path(out_path).with_suffix(".src.jpg")
        Image.new("RGB", (900, 900)).save(src)
        return make_thumb(src, out_path, aspect=aspect)

    monkeypatch.setattr(covers_mod, "fetch_thumb", fake_fetch)
    refs = [
        SimpleNamespace(thumb_url="https://x/c.jpg", width=720, height=1280),
        SimpleNamespace(thumb_url="https://x/c.jpg", width=1280, height=720),
    ]
    covers = asyncio.run(prefetch_covers(cast(Any, refs), [], tmp_path))
    assert set(covers) == {0, 1}
    with Image.open(covers[0]) as a, Image.open(covers[1]) as b:
        assert a.size[0] < a.size[1] and b.size[0] > b.size[1]


# --- #13 卫生 ------------------------------------------------------------------


def test_gif_button_cap() -> None:
    from parsehub.types import AniRef

    refs = [AniRef(url=f"https://x/{i}.gif") for i in range(300)]
    markup = build_gif_button(refs)
    assert sum(len(row) for row in markup.inline_keyboard) == 100


def test_chat_action_dedup_per_chat() -> None:
    from pyrogram.enums import ChatAction

    async def run() -> list[int]:
        sent: list[int] = []

        class _ActionMsg(_Msg):
            async def reply_chat_action(self, action: Any) -> None:
                sent.append(self.chat.id)

        s1 = _sender(_ActionMsg(1))
        s2 = _sender(_ActionMsg(2))
        await s1.chat_action(ChatAction.UPLOAD_PHOTO)
        await s2.chat_action(ChatAction.UPLOAD_PHOTO)  # 不同聊天不互相吞
        await s1.chat_action(ChatAction.UPLOAD_PHOTO)  # 同聊天去重
        await asyncio.sleep(0.05)
        return sent

    assert sorted(asyncio.run(run())) == [1, 2]


def test_raw_oversize_precheck(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(sender_modes, "build_caption", lambda *a, **k: "CAP")
    monkeypatch.setattr(sender_modes, "MAX_FILE_BYTES", 10)
    f = tmp_path / "big.bin"
    f.write_bytes(b"x" * 100)
    result = SimpleNamespace(
        parse_result=SimpleNamespace(media=[]),
        processed_list=[SimpleNamespace(output_paths=[f], source=SimpleNamespace(path=f))],
        cleanup=lambda: None,
    )
    sent: list = []
    errors: list = []

    class _Sender:
        config = SettingsConfig()

        async def upload_document(self) -> None:
            pass

        async def document(self, *a: Any, **k: Any) -> None:
            sent.append(a)

    class _Reporter:
        async def report(self, text: str) -> None:
            pass

        async def report_error(self, stage: str, e: Exception) -> None:
            errors.append(e)

        async def dismiss(self) -> None:
            pass

    marked: list[bool] = []
    monkeypatch.setattr(sender_modes, "mark_no_auto_retry", lambda: marked.append(True))
    ok = asyncio.run(
        sender_modes.send_raw(cast(Any, _Sender()), cast(Any, result), cast(Any, _Reporter()),
                              _t=cast(Any, lambda s: s))
    )
    assert ok is False and sent == [] and marked == [True] and len(errors) == 1


def test_overflow_text_retries_then_partial_error(monkeypatch) -> None:
    # C3: 分离文本失败只补发文本，重试耗尽抛 PartialSendError 不记成功
    import plugins.parse.sender_core as sender_core
    from utils.helpers import PartialSendError

    calls = {"n": 0}

    async def fake_text(self, text: str) -> None:
        calls["n"] += 1
        raise RuntimeError("boom")

    async def no_sleep(seconds: float) -> None:
        return None

    monkeypatch.setattr(sender_core.MessageSender, "text_no_preview", fake_text)
    monkeypatch.setattr(sender_core.asyncio, "sleep", no_sleep)
    sender = sender_core.MessageSender.__new__(sender_core.MessageSender)
    with pytest.raises(PartialSendError):
        asyncio.run(sender.overflow_text("caption 全文"))
    assert calls["n"] == 3


def test_split_text_chunks_does_not_cut_html_tag() -> None:
    from plugins.helpers import split_text_chunks

    text = "x" * 3990 + "<a href='https://example.com/very/long/path'>link</a>" + "y" * 500
    chunks = split_text_chunks(text)
    assert all("<a href" not in c or "</a>" in c for c in chunks)
    assert "".join(chunks).replace("\n", "") == text
