# 批次 B 回归：队列/入口/缓存正确性（14 项逐项锁定）。
import asyncio
import importlib.util
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import plugins.parse.handlers as handlers
import plugins.parse.parse_flow as parse_flow
import plugins.parse.queue as queue_mod
from db.base import Base
from db.models.queue import ParseQueuePending
from plugins.parse.context import ParseRequest
from plugins.parse.inline import _pick_chosen_media, build_cached_inline_results
from plugins.parse.parse_flow import cache_key_url, dispatch_result, handle_article_plain
from plugins.parse.queue import ParseQueue, _BoundedSet, done_key
from plugins.parse.sender_cached import send_cached
from repo.settings import ParseMode, SettingsConfig
from services.cache import CacheEntry, CacheMedia, CacheMediaType, CacheParseResult, parse_cache
from services.media import ProcessedMedia
from services.parser import (
    auto_retry_blocked,
    mark_no_auto_retry,
    mark_permanent_failure,
    permanent_failure_seen,
    reset_permanent_failure,
)


class FakeMsg:
    def __init__(self, *, chat_id: int = 1001, msg_id: int = 9001, user_id: int = 777) -> None:
        self.chat = SimpleNamespace(id=chat_id, type="private", is_forum=False)
        self.id = msg_id
        self.from_user = SimpleNamespace(id=user_id)
        self.message_thread_id = None
        self.reply_to_message_id = None
        self.empty = False
        self.delete_calls = 0

    async def delete(self) -> None:
        self.delete_calls += 1


def _req(msg: FakeMsg, url: str = "https://example.com/1", **kw: Any) -> ParseRequest:
    return ParseRequest(
        cli=cast(Any, None),
        msg=cast(Any, msg),
        url=url,
        mode=kw.pop("mode", ParseMode.PREVIEW),
        config=kw.pop("config", SettingsConfig()),
        t_=cast(Any, lambda s: s),
        delete_share_url_msg=True,
        **kw,
    )


def _started_queue() -> ParseQueue:
    q = ParseQueue()
    q._started = True
    return q


def _install_db(monkeypatch: Any) -> async_sessionmaker:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")

    async def _create() -> None:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

    asyncio.run(_create())
    maker = async_sessionmaker(bind=engine, expire_on_commit=False)

    @asynccontextmanager
    async def fake_get_session():
        session = maker()
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()

    monkeypatch.setattr(queue_mod, "get_session", fake_get_session)
    return maker


async def _pending_rows(maker: async_sessionmaker) -> list[ParseQueuePending]:
    async with maker() as session:
        rows = await session.execute(select(ParseQueuePending).order_by(ParseQueuePending.id))
        return list(rows.scalars())


# ── #1 永久标记跨子任务回传 ──────────────────────────────────────


def test_permanent_mark_from_gather_and_wait_for_children() -> None:
    async def main() -> None:
        reset_permanent_failure()

        async def child() -> None:
            mark_permanent_failure()

        await asyncio.gather(child())
        assert permanent_failure_seen() is True

        reset_permanent_failure()
        await asyncio.wait_for(child(), timeout=5)
        assert permanent_failure_seen() is True
        reset_permanent_failure()

    asyncio.run(main())


def test_tiny_non_media_marks_permanent_in_parent(tmp_path: Path, monkeypatch: Any) -> None:
    import services.media as media_mod

    tiny = tmp_path / "dead.bin"
    tiny.write_bytes(b'{"code":-404}')

    class FakeProcessor:
        def __init__(self, *args: Any, **kwargs: Any) -> None: ...

        async def process(self, path: Any) -> Any:
            raise ValueError("Unsupported media type: application/json")

    monkeypatch.setattr(media_mod, "MediaProcessingUnit", FakeProcessor)
    download = SimpleNamespace(
        output_dir=tmp_path, media=[SimpleNamespace(path=str(tiny))]
    )

    async def main() -> None:
        reset_permanent_failure()
        with pytest.raises(ValueError, match="Unsupported"):
            await media_mod.process_media_files(cast(Any, download))
        assert permanent_failure_seen() is True
        reset_permanent_failure()

    asyncio.run(main())


def _fake_pipeline(monkeypatch: Any, step_result: Any) -> Any:
    import services.pipeline as pipeline_mod

    class FakeReporter:
        async def report(self, text: str) -> None: ...

        async def report_error(self, stage: str, error: Exception) -> None: ...

        async def dismiss(self) -> None: ...

    async def _noop(*args: Any, **kwargs: Any) -> None: ...

    monkeypatch.setattr(pipeline_mod.lanes, "acquire_backlog", _noop)
    monkeypatch.setattr(pipeline_mod.lanes, "acquire_download", _noop)
    monkeypatch.setattr(pipeline_mod.lanes, "release_download", lambda: None)
    monkeypatch.setattr(pipeline_mod.lanes, "release_backlog", lambda: None)
    pipe = pipeline_mod.ParsePipeline(
        "https://example.com/1",
        "https://example.com/1",
        cast(Any, FakeReporter()),
        t=cast(Any, lambda s: s),
    )

    async def fake_step(*args: Any, **kwargs: Any) -> Any:
        return step_result

    monkeypatch.setattr(pipe, "_step", fake_step)
    ps = SimpleNamespace(get_platform_or_none=lambda url: SimpleNamespace(id="x"))
    return pipe, ps, SimpleNamespace(media=[])


def test_download_failure_invalidates_parse_cache(monkeypatch: Any) -> None:
    pipe, ps, parse_result = _fake_pipeline(monkeypatch, None)

    async def main() -> None:
        await parse_cache.set("https://example.com/1", object())
        assert await pipe._download_step(ps, parse_result) is None
        assert await parse_cache.get("https://example.com/1") is None

    asyncio.run(main())


def test_download_oversize_marks_permanent(tmp_path: Path, monkeypatch: Any) -> None:
    import services.pipeline as pipeline_mod

    big = tmp_path / "big.mp4"
    with big.open("wb") as f:
        f.truncate(pipeline_mod.MAX_DOWNLOAD_TOTAL_BYTES + 1)
    download = SimpleNamespace(
        output_dir=tmp_path,
        media=[SimpleNamespace(path=str(big), video_path=None)],
    )
    pipe, ps, parse_result = _fake_pipeline(monkeypatch, download)

    async def main() -> None:
        reset_permanent_failure()
        assert await pipe._download_step(ps, parse_result) is None
        assert permanent_failure_seen() is True
        reset_permanent_failure()

    asyncio.run(main())


# ── #2 done 键去 bypass ─────────────────────────────────────────


def test_jxjx_success_then_plain_resend_skipped(monkeypatch: Any) -> None:
    _install_db(monkeypatch)
    q = _started_queue()
    msg = FakeMsg()
    url = "https://example.com/jx"

    async def main() -> None:
        assert await q.submit([_req(msg, url, bypass_cache=True)]) == 1
        q._queue.get_nowait()
        await q._record_result(_req(msg, url, bypass_cache=True), succeeded=True)
        # 普通重发命中跳过
        assert await q.submit([_req(FakeMsg(msg_id=9002), url)]) == 0
        # /jxjx 仍可强制重解析
        assert await q.submit([_req(FakeMsg(msg_id=9003), url, bypass_cache=True)]) == 1

    asyncio.run(main())


def test_recover_keeps_bypass_reset_row(monkeypatch: Any) -> None:
    # A1 重置语义：/jxjx 提交即清 done，重启 recover 不得按已完成
    # 筛掉未执行的重置任务（旧行为静默丢失）。成功后崩溃的残行
    # 重启重跑一次（at-least-once），同样保留。
    maker = _install_db(monkeypatch)
    q = _started_queue()
    msg = FakeMsg()
    url = "https://example.com/residual"

    async def main() -> None:
        assert await q.submit([_req(msg, url, bypass_cache=True)]) == 1

        class FakeCli:
            async def get_messages(self, chat_id: int, msg_id: int) -> Any:
                return msg

        q2 = _started_queue()
        q2._add_done(done_key(_req(msg, url)))  # 旧版本遗留 done
        assert await q2.recover(FakeCli()) == 1
        assert len(await _pending_rows(maker)) == 1
        assert not q2._is_done(done_key(_req(msg, url)))

    asyncio.run(main())


def test_jxjx_submit_clears_done_and_plain_resend_dedupes(monkeypatch: Any) -> None:
    # A1: /jxjx 提交清已完成（内存+DB）；排队期普通重发算重复；
    # 重置失败后普通重发不跳过、可再解析。
    _install_db(monkeypatch)
    q = _started_queue()
    msg = FakeMsg()
    url = "https://example.com/reset"

    async def main() -> None:
        assert await q.submit([_req(msg, url)]) == 1
        q._queue.get_nowait()
        await q._record_result(_req(msg, url), succeeded=True)
        assert q._is_done(done_key(_req(msg, url)))
        # 普通重发跳过
        assert await q.submit([_req(FakeMsg(msg_id=9101), url)]) == 0
        # /jxjx 入队并清 done
        assert await q.submit([_req(FakeMsg(msg_id=9102), url, bypass_cache=True)]) == 1
        assert not q._is_done(done_key(_req(msg, url)))
        # 排队期普通重发算重复，不产生第二个任务
        assert await q.submit([_req(FakeMsg(msg_id=9103), url)]) == 0
        # 重置失败结算后普通重发可再解析
        q._queue.get_nowait()
        await q._record_result(_req(msg, url, bypass_cache=True), succeeded=False)
        assert await q.submit([_req(FakeMsg(msg_id=9104), url)]) == 1

    asyncio.run(main())


# ── #3 文章配图模式缓存 ─────────────────────────────────────────


class _FakeSender:
    def __init__(self, config: SettingsConfig | None = None) -> None:
        self.config = config or SettingsConfig(article_rich_text=False)
        self.texts: list[str] = []
        self.photos: list[tuple[str, str]] = []
        self.fail_text = False

    async def text_no_preview(self, text: str, **kw: Any) -> None:
        if self.fail_text:
            raise RuntimeError("send text failed")
        self.texts.append(text)

    async def upload_photo(self) -> None: ...

    async def overflow_text(self, text: str | None) -> None:
        if text:
            self.texts.append(text)

    async def photo(self, file_id: str, caption: str = "") -> None:
        self.photos.append((file_id, caption))


class _FakeReporter:
    async def report(self, text: str) -> None: ...

    async def report_error(self, stage: str, error: Exception) -> None: ...

    async def dismiss(self) -> None: ...


def test_article_plain_cache_written_after_text_with_full_text(monkeypatch: Any) -> None:
    from parsehub.types import RichTextParseResult

    order: list[str] = []
    captured: dict[str, CacheEntry] = {}

    async def fake_send_media(sender: Any, pr: Any, processed: Any, caption: str, **kw: Any) -> CacheEntry:
        order.append("media")
        return CacheEntry(
            parse_result=CacheParseResult(title=pr.title, content=pr.content),
            media=[CacheMedia(type=CacheMediaType.PHOTO, file_id="fid1")],
        )

    class FakePersistent:
        async def set(self, key: str, entry: CacheEntry) -> None:
            order.append("cache")
            captured[key] = entry

    monkeypatch.setattr(parse_flow, "send_media", fake_send_media)
    monkeypatch.setattr(parse_flow, "persistent_cache", FakePersistent())

    sender = _FakeSender()
    orig_text = sender.text_no_preview

    async def recording_text(text: str, **kw: Any) -> None:
        order.append("text")
        await orig_text(text, **kw)

    sender.text_no_preview = recording_text  # type: ignore[method-assign]
    long_text = "标题\n\n" + ("正文段落。" * 400)
    pr = RichTextParseResult(title="标题", media=[], markdown_content=long_text)
    pr.content = long_text
    result = SimpleNamespace(processed_list=[object()])
    req = _req(FakeMsg(), config=SettingsConfig(article_rich_text=False))

    ok = asyncio.run(
        handle_article_plain(req, cast(Any, sender), cast(Any, _FakeReporter()), cast(Any, result), pr, "https://example.com/a")
    )
    assert ok is True
    assert order[0] == "media" and order[-1] == "cache" and "text" in order[1:-1]
    entry = next(iter(captured.values()))
    assert entry.article_plain is True
    assert entry.parse_result.content == ""  # caption 不塞全文
    assert "正文段落" in entry.article_text
    assert sender.texts  # 全文文本块已发


def test_article_plain_text_failure_leaves_no_cache(monkeypatch: Any) -> None:
    from parsehub.types import RichTextParseResult

    captured: list[str] = []

    async def fake_send_media(*args: Any, **kwargs: Any) -> CacheEntry:
        return CacheEntry(parse_result=CacheParseResult(title="T", content="全文"))

    class FakePersistent:
        async def set(self, key: str, entry: CacheEntry) -> None:
            captured.append(key)

    monkeypatch.setattr(parse_flow, "send_media", fake_send_media)
    monkeypatch.setattr(parse_flow, "persistent_cache", FakePersistent())
    sender = _FakeSender()
    sender.fail_text = True
    pr = RichTextParseResult(title="T", media=[], markdown_content="全文")
    pr.content = "全文"
    req = _req(FakeMsg(), config=SettingsConfig(article_rich_text=False))
    # 配图已发后文本失败：部分成功记失败通知缺失、不整任务重试（批次 C #4）
    ok = asyncio.run(
        handle_article_plain(
            req, cast(Any, sender), cast(Any, _FakeReporter()),
            cast(Any, SimpleNamespace(processed_list=[object()])), pr, "https://example.com/a",
        )
    )
    assert ok is False
    assert captured == []  # 不留假成功条目


def test_send_cached_article_plain_resends_text_chunks() -> None:
    sender = _FakeSender()
    entry = CacheEntry(
        parse_result=CacheParseResult(title="标题", content=""),
        media=[CacheMedia(type=CacheMediaType.PHOTO, file_id="fid1")],
        article_plain=True,
        article_text="第一段\n\n" + "长" * 4000,
    )
    asyncio.run(send_cached(cast(Any, sender), entry, "https://example.com/a"))
    assert sender.photos == [("fid1", "**标题**")]
    assert len(sender.texts) >= 2
    assert "第一段" in sender.texts[0]


# ── #4 缓存键统一 + rich 形态 ───────────────────────────────────


def test_cache_key_url_rich_and_config_unwrap() -> None:
    raw = "https://mp.weixin.qq.com/s/abc"
    rich_on = SettingsConfig(rich_mode=True)
    rich_off = SettingsConfig(rich_mode=False)
    plain = SettingsConfig(rich_mode=True, article_rich_text=False)
    assert cache_key_url(raw, rich_on) == f"{raw}#video_cover=1#rich_mode=1"
    assert cache_key_url(raw, rich_off) == f"{raw}#video_cover=1"
    assert cache_key_url(raw, plain) == f"{raw}#video_cover=1#article_plain=1"
    # req 与 config 两种传法等价（inline/guest 传 config）
    req = _req(FakeMsg(), config=rich_on)
    assert cache_key_url(raw, req) == cache_key_url(raw, rich_on)


def test_build_cached_inline_rich_entry() -> None:
    from pyrogram.types import InputRichMessageContent

    entry = CacheEntry(
        parse_result=CacheParseResult(title="T", content="# markdown 全文"),
        rich=True,
    )
    results = build_cached_inline_results(
        entry, "https://example.com/a", "zh-hans", SettingsConfig(rich_mode=True)
    )
    assert len(results) == 1
    assert isinstance(results[0].input_message_content, InputRichMessageContent)
    # rich_mode 关：不把 markdown 原文发出去，按未命中
    assert build_cached_inline_results(
        entry, "https://example.com/a", "zh-hans", SettingsConfig(rich_mode=False)
    ) == []
    plain_entry = CacheEntry(
        parse_result=CacheParseResult(title="T", content=""),
        article_plain=True,
        article_text="全文",
    )
    assert build_cached_inline_results(
        plain_entry, "https://example.com/a", "zh-hans", SettingsConfig(article_rich_text=False)
    ) == []


# ── #5 xsec_token 不跨用户泄漏 ──────────────────────────────────


def test_dispatch_does_not_leak_xsec_token_into_parse_cache(monkeypatch: Any) -> None:
    captured: dict[str, Any] = {}

    class FakeParseCache:
        async def set(self, key: str, value: Any) -> None:
            captured[key] = value

    seen_raw_urls: list[str] = []

    async def fake_handle_plain(req: Any, sender: Any, reporter: Any, result: Any, pr: Any, caption: str, raw_url: str, **kw: Any) -> bool:
        seen_raw_urls.append(pr.raw_url)
        return True

    monkeypatch.setattr(parse_flow, "parse_cache", FakeParseCache())
    monkeypatch.setattr(parse_flow, "handle_plain_result", fake_handle_plain)

    normalized = "https://www.xiaohongshu.com/explore/abc123"
    shared = SimpleNamespace(
        platform=SimpleNamespace(id="xhs"),
        raw_url=normalized,
        title="T",
        content="C",
        media=[],
    )
    result = SimpleNamespace(
        parse_result=shared,
        source_parse_result=None,
        processed_list=[],
        prepared_covers={},
    )
    req = _req(FakeMsg(), url=f"{normalized}?xsec_token=SECRET_A&xsec_source=app_share")
    ok = asyncio.run(
        dispatch_result(req, cast(Any, object()), cast(Any, _FakeReporter()), cast(Any, result), normalized)
    )
    assert ok is True
    # 入共享缓存的是归一化链接拷贝，本用户 Source 保留 token，共享对象未被改
    assert captured[normalized].raw_url == normalized
    assert "SECRET_A" in seen_raw_urls[0]
    assert shared.raw_url == normalized


# ── #6 /stopqueue 清 held + 结算 ────────────────────────────────


def test_clear_pending_clears_held_task_and_settles(monkeypatch: Any) -> None:
    maker = _install_db(monkeypatch)
    q = _started_queue()
    msg = FakeMsg()
    notice = FakeMsg(msg_id=9002)
    ran: list[str] = []

    async def fake_handle(req: ParseRequest) -> bool:
        ran.append(req.url)
        return True

    monkeypatch.setattr(handlers, "_handle_parse_request", fake_handle)

    async def main() -> None:
        q.pause()
        assert await q.submit([_req(msg, "https://example.com/held")]) == 1
        await q.register_notice(msg, notice)
        dispatcher = asyncio.ensure_future(q._dispatch_loop())
        await asyncio.sleep(0.05)
        assert q._held_req is not None  # 已被调度器取走卡在 resume 等待
        assert await q.clear_pending() == 1
        assert await _pending_rows(maker) == []
        q.resume()
        await asyncio.sleep(0.05)
        dispatcher.cancel()
        await asyncio.gather(dispatcher, return_exceptions=True)
        assert ran == []  # resume 后不照跑
        assert notice.delete_calls == 1  # 结算删提示
        assert msg.delete_calls == 0  # 失败结算保留原消息
        assert q._message_stages == {}
        # 清后立即重发：新行不被删行竞态吃掉
        assert await q.submit([_req(FakeMsg(msg_id=9003), "https://example.com/held")]) == 1
        assert len(await _pending_rows(maker)) == 1

    asyncio.run(main())


# ── #7 recover 退避与超时 ───────────────────────────────────────


def test_recover_respects_next_retry_at(monkeypatch: Any) -> None:
    maker = _install_db(monkeypatch)
    q = _started_queue()
    msg = FakeMsg()
    url = "https://example.com/backoff"

    async def main() -> None:
        assert await q.submit([_req(msg, url)]) == 1
        async with maker() as session:
            await session.execute(
                update(ParseQueuePending).values(
                    attempts=1, next_retry_at=datetime.now(tz=UTC) + timedelta(seconds=600)
                )
            )
            await session.commit()

        class FakeCli:
            async def get_messages(self, chat_id: int, msg_id: int) -> Any:
                return msg

        import services

        class FakeUserService:
            def __init__(self, session: Any) -> None: ...

            async def get_lang(self, uid: int) -> str:
                return "zh"

        class FakeSettingsService:
            def __init__(self, session: Any) -> None: ...

            async def get_config(self, target: Any) -> SettingsConfig:
                return SettingsConfig()

        monkeypatch.setattr(services, "UserService", FakeUserService)
        monkeypatch.setattr(services, "SettingsService", FakeSettingsService)
        monkeypatch.setattr("plugins.context.get_config_target", lambda m: None)

        q2 = _started_queue()
        assert await q2.recover(FakeCli()) == 1
        assert q2._queue.qsize() == 0  # 退避未到期不立即入队
        assert len(q2._retry_waiting) == 1
        assert await q2.clear_pending() == 1

    asyncio.run(main())


def test_recover_get_messages_timeout_keeps_row(monkeypatch: Any) -> None:
    maker = _install_db(monkeypatch)
    q = _started_queue()
    msg = FakeMsg()

    async def main() -> None:
        assert await q.submit([_req(msg, "https://example.com/slow")]) == 1

        class SlowCli:
            async def get_messages(self, chat_id: int, msg_id: int) -> Any:
                await asyncio.sleep(10)
                return msg

        q2 = _started_queue()
        assert await q2.recover(SlowCli(), timeout=0.2) == 0
        assert len(await _pending_rows(maker)) == 1  # 超时保留行

    asyncio.run(main())


# ── #8 chosen 媒体映射 ──────────────────────────────────────────


def test_pick_chosen_media_mapping() -> None:
    from parsehub.types import ImageRef, LivePhotoFile, VideoRef

    video_ref = VideoRef(url="https://cdn/v.mp4", thumb_url="https://cdn/t.jpg")
    image_ref = ImageRef(url="https://cdn/i.jpg")

    def result(refs: list, processed: list) -> Any:
        return SimpleNamespace(
            source_parse_result=SimpleNamespace(media=refs),
            parse_result=SimpleNamespace(media=refs),
            processed_list=processed,
        )

    video_processed = ProcessedMedia(
        cast(Any, SimpleNamespace(path=Path("/tmp/v.mp4"))), [Path("/tmp/v.mp4")]
    )
    picked = _pick_chosen_media(result([image_ref, video_ref], [video_processed, video_processed]), 1)
    assert picked is not None and picked[2] == "/tmp/v.mp4"
    # 负下标/越界/图片 ref 不发
    assert _pick_chosen_media(result([video_ref], [video_processed]), -1) is None
    assert _pick_chosen_media(result([video_ref], [video_processed]), 5) is None
    assert _pick_chosen_media(result([image_ref], [video_processed]), 0) is None
    # 轮播拆图数量错位（1 视频 -> 3 图）不发错媒体
    assert _pick_chosen_media(result([video_ref], [video_processed] * 3), 0) is None
    # as_photos 拆帧不发
    photos = ProcessedMedia(cast(Any, SimpleNamespace(path=Path("/tmp/v.mp4"))), [Path("/tmp/f.jpg")], None, True)
    assert _pick_chosen_media(result([video_ref], [photos]), 0) is None
    # 推特实况转换：发视频段
    live_file = object.__new__(LivePhotoFile)
    live_file.path = Path("/tmp/i.jpg")  # type: ignore[attr-defined]
    live_file.video_path = Path("/tmp/live.mp4")  # type: ignore[attr-defined]
    live = ProcessedMedia(cast(Any, live_file), [Path("/tmp/i.jpg")])
    picked = _pick_chosen_media(result([video_ref], [live]), 0)
    assert picked is not None and picked[2] == "/tmp/live.mp4"


# ── #9 多链接保序 ───────────────────────────────────────────────


def test_extract_parse_urls_preserves_order(monkeypatch: Any) -> None:
    class FakeParseService:
        def get_platform_or_none(self, url: str) -> Any:
            return object() if "example.com" in url else None

    monkeypatch.setattr(handlers, "ParseService", FakeParseService)
    text = "https://example.com/3 https://example.com/1 https://example.com/2 https://example.com/1"
    urls, only_blacklisted = handlers._extract_parse_urls(text)
    assert urls == ["https://example.com/3", "https://example.com/1", "https://example.com/2"]
    assert only_blacklisted is False


# ── #10 dedup custom_content + xsec 归一化 ──────────────────────


def test_dedupe_custom_content_and_xsec(monkeypatch: Any) -> None:
    _install_db(monkeypatch)
    q = _started_queue()
    msg = FakeMsg()
    url = "https://example.com/custom"

    async def main() -> None:
        # 同链接不同文案并发：两个都入队，第二个不被吞
        assert await q.submit([
            _req(msg, url, custom_content="文案A"),
            _req(FakeMsg(msg_id=9002), url, custom_content="文案B"),
        ]) == 2
        # 同文案重复：吞
        assert await q.submit([_req(FakeMsg(msg_id=9003), url, custom_content="文案A")]) == 0
        # 小红书同笔记不同 token 并发：只跑一条
        xhs = "https://www.xiaohongshu.com/explore/abc"
        assert await q.submit([_req(FakeMsg(msg_id=9004), f"{xhs}?xsec_token=T1")]) == 1
        assert await q.submit([_req(FakeMsg(msg_id=9005), f"{xhs}?xsec_token=T2")]) == 0

    asyncio.run(main())


def test_done_custom_content_exact(monkeypatch: Any) -> None:
    _install_db(monkeypatch)
    q = _started_queue()
    msg = FakeMsg()
    url = "https://example.com/done-custom"
    q._add_done(done_key(_req(msg, url, custom_content="文案A")))

    async def main() -> None:
        # 普通重发（无文案）：与带文案产物不同，入队（A5 精确匹配）
        assert await q.submit([_req(FakeMsg(msg_id=9010), url)]) == 1
        # 同文案重发：跳过
        assert await q.submit([_req(FakeMsg(msg_id=9011), url, custom_content="文案A")]) == 0
        # 新文案：是新产物，入队
        assert await q.submit([_req(FakeMsg(msg_id=9012), url, custom_content="文案B")]) == 1

    asyncio.run(main())


# ── #11 限速不自动重试 ──────────────────────────────────────────


def test_rate_limit_marks_no_auto_retry(monkeypatch: Any) -> None:
    from utils.rate_limit import ParseRateLimitExceeded

    async def limited(req: ParseRequest) -> bool:
        raise ParseRateLimitExceeded(30, should_notify=True)

    async def fake_report(req: ParseRequest, exc: Any) -> None: ...

    monkeypatch.setattr(handlers, "handle_parse", limited)
    monkeypatch.setattr(handlers, "report_rate_limit", fake_report)

    async def main() -> None:
        reset_permanent_failure()
        assert await handlers._handle_parse_request(_req(FakeMsg())) is False
        assert auto_retry_blocked() is True
        assert permanent_failure_seen() is False  # 不是永久失败，只是限速
        reset_permanent_failure()

    asyncio.run(main())


def test_queue_does_not_retry_rate_limited(monkeypatch: Any) -> None:
    _install_db(monkeypatch)
    q = _started_queue()
    msg = FakeMsg()
    req = _req(msg, "https://example.com/limited")

    async def limited(r: ParseRequest) -> bool:
        mark_no_auto_retry()
        return False

    monkeypatch.setattr(handlers, "_handle_parse_request", limited)

    async def main() -> None:
        assert await q.submit([req]) == 1
        queued = q._queue.get_nowait()
        await q._run_one(queued)
        assert q._retry_waiting == {}  # 直接结算，不退避重跑
        assert msg.delete_calls == 0

    asyncio.run(main())


# ── #13 recover 多链接部分恢复 ──────────────────────────────────


def _patch_recover_services(monkeypatch: Any) -> None:
    import services

    class FakeUserService:
        def __init__(self, session: Any) -> None: ...

        async def get_lang(self, uid: int) -> str:
            return "zh"

    class FakeSettingsService:
        def __init__(self, session: Any) -> None: ...

        async def get_config(self, target: Any) -> SettingsConfig:
            return SettingsConfig()

    monkeypatch.setattr(services, "UserService", FakeUserService)
    monkeypatch.setattr(services, "SettingsService", FakeSettingsService)
    monkeypatch.setattr("plugins.context.get_config_target", lambda m: None)


@pytest.mark.parametrize("first_succeeded", [True, False])
def test_recover_partial_batch_keeps_failed_context(
    monkeypatch: Any, first_succeeded: bool
) -> None:
    _install_db(monkeypatch)
    _patch_recover_services(monkeypatch)
    msg = FakeMsg(msg_id=9100)
    urls = ["https://example.com/a1", "https://example.com/a2"]

    async def main() -> None:
        q1 = _started_queue()
        reqs = [_req(msg, u) for u in urls]
        assert await q1.submit(reqs) == 2
        # 第一条在旧进程最终结算（成功/失败），第二条没跑完就重启
        q1._pending_urls.discard(queue_mod.dedupe_key(reqs[0]))
        await q1._record_result(reqs[0], succeeded=first_succeeded)
        await q1._settle_message(reqs[0], succeeded=first_succeeded)
        assert msg.delete_calls == 0  # 还有一条没结束

        class FakeCli:
            async def get_messages(self, chat_id: int, msg_id: int) -> Any:
                return msg

        q2 = _started_queue()
        assert await q2.recover(FakeCli()) == 1
        recovered = q2._queue.get_nowait()
        q2._pending_urls.discard(queue_mod.dedupe_key(recovered))
        await q2._record_result(recovered, succeeded=True)
        await q2._settle_message(recovered, succeeded=True)
        if first_succeeded:
            assert msg.delete_calls == 1  # 全部成功统一删
        else:
            assert msg.delete_calls == 0  # 有失败链接，保留原消息上下文

    asyncio.run(main())


# ── #14 有界增长 ────────────────────────────────────────────────


def test_bounded_set_and_done_memory_limit(monkeypatch: Any) -> None:
    bounded: _BoundedSet[int] = _BoundedSet(3)
    for i in range(5):
        bounded.add(i)
    assert len(bounded) == 3
    assert 0 not in bounded and 4 in bounded

    monkeypatch.setattr(queue_mod, "DONE_MEMORY_LIMIT", 3)
    q = _started_queue()
    msg = FakeMsg()
    for i in range(5):
        q._add_done(done_key(_req(msg, f"https://example.com/{i}")))
    assert len(q._done_urls) == 3
    assert q._is_done(done_key(_req(msg, "https://example.com/4")))
    assert not q._is_done(done_key(_req(msg, "https://example.com/0")))


def test_send_gates_cleaned_when_idle() -> None:
    from services import lanes as lanes_mod

    async def main() -> None:
        async with lanes_mod.send_lock(424242):
            assert 424242 in lanes_mod._send_gates
        assert 424242 not in lanes_mod._send_gates

        # 有等待者时不误摘：第二个等锁，第一个释放后 gate 仍在
        entered = asyncio.Event()
        release = asyncio.Event()

        async def holder() -> None:
            async with lanes_mod.send_lock(434343):
                entered.set()
                await release.wait()

        async def waiter() -> None:
            async with lanes_mod.send_lock(434343):
                pass

        h = asyncio.ensure_future(holder())
        await entered.wait()
        w = asyncio.ensure_future(waiter())
        await asyncio.sleep(0.02)
        release.set()
        await asyncio.gather(h, w)
        assert 434343 not in lanes_mod._send_gates

    asyncio.run(main())


# ── DB 迁移兼容旧生产行 ─────────────────────────────────────────


def test_migration_merges_old_done_rows(tmp_path: Path) -> None:
    import sqlalchemy as sa
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    engine = sa.create_engine(f"sqlite:///{tmp_path}/old.db")
    with engine.begin() as conn:
        conn.execute(sa.text(
            "CREATE TABLE parse_queue_done ("
            "user_id BIGINT NOT NULL DEFAULT 0, chat_id BIGINT NOT NULL DEFAULT 0, "
            "mode VARCHAR(32) NOT NULL DEFAULT 'preview', "
            "bypass_cache BOOLEAN NOT NULL DEFAULT 0, url TEXT NOT NULL, "
            "finished_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, "
            "PRIMARY KEY (user_id, chat_id, mode, bypass_cache, url))"
        ))
        conn.execute(sa.text(
            "CREATE INDEX ix_parse_queue_done_finished_at ON parse_queue_done (finished_at)"
        ))
        # 同链接普通完成 + /jxjx 完成两行（生产旧形态）
        conn.execute(sa.text(
            "INSERT INTO parse_queue_done VALUES "
            "(777, 1001, 'preview', 0, 'https://example.com/1', '2026-12-20 00:00:00'),"
            "(777, 1001, 'preview', 1, 'https://example.com/1', '2026-12-21 00:00:00'),"
            "(777, 1001, 'preview', 1, 'https://example.com/2', '2026-12-21 00:00:00')"
        ))
        conn.execute(sa.text(
            "CREATE TABLE parse_queue_pending ("
            "id INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT, user_id BIGINT NOT NULL, "
            "chat_id BIGINT NOT NULL, msg_id BIGINT NOT NULL, url TEXT NOT NULL, "
            "mode VARCHAR(32) NOT NULL DEFAULT 'preview', "
            "bypass_cache BOOLEAN NOT NULL DEFAULT 0, "
            "delete_share_url_msg BOOLEAN NOT NULL DEFAULT 0, "
            "custom_content TEXT NOT NULL DEFAULT '', "
            "attempts INTEGER NOT NULL DEFAULT 0, next_retry_at DATETIME, "
            "created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, "
            "CONSTRAINT uq_parse_queue_pending_dedupe "
            "UNIQUE (user_id, chat_id, mode, bypass_cache, url))"
        ))
        conn.execute(sa.text(
            "INSERT INTO parse_queue_pending "
            "(user_id, chat_id, msg_id, url, attempts, next_retry_at) VALUES "
            "(777, 1001, 9001, 'https://example.com/3', 2, '2026-12-24 00:00:00')"
        ))
        conn.execute(sa.text(
            "CREATE TABLE parse_message_batch_done ("
            "id INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT, "
            "msg_key VARCHAR(128) NOT NULL, url VARCHAR(2048) NOT NULL, "
            "finished_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, "
            "CONSTRAINT uq_parse_message_batch_msg_url UNIQUE (msg_key, url))"
        ))
        conn.execute(sa.text(
            "INSERT INTO parse_message_batch_done (msg_key, url) "
            "VALUES ('1001:9001', 'https://example.com/1')"
        ))

    spec = importlib.util.spec_from_file_location(
        "migration_b",
        Path(__file__).parent.parent
        / "alembic/versions/b7c9d2a41f08_queue_done_key_and_batch_outcome.py",
    )
    assert spec is not None and spec.loader is not None
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)

    with engine.begin() as conn:
        ctx = MigrationContext.configure(conn)
        with Operations.context(ctx):
            migration.upgrade()
        done = conn.execute(sa.text(
            "SELECT user_id, chat_id, mode, url, custom_content, finished_at "
            "FROM parse_queue_done ORDER BY url"
        )).fetchall()
        # bypass 两行合并为一行保留最早时间；纯 bypass 行也保留
        assert [(r[3], r[4]) for r in done] == [
            ("https://example.com/1", ""),
            ("https://example.com/2", ""),
        ]
        assert str(done[0][5]).startswith("2026-12-20")
        pending = conn.execute(sa.text(
            "SELECT url, attempts, next_retry_at FROM parse_queue_pending"
        )).fetchall()
        assert pending[0][0] == "https://example.com/3"
        assert pending[0][1] == 2
        assert pending[0][2] is not None
        batch = conn.execute(sa.text(
            "SELECT succeeded FROM parse_message_batch_done"
        )).fetchall()
        assert batch[0][0] in (1, True)
        # 新唯一约束允许同链接不同文案两行
        conn.execute(sa.text(
            "INSERT INTO parse_queue_pending "
            "(user_id, chat_id, msg_id, url, custom_content) VALUES "
            "(777, 1001, 9002, 'https://example.com/3', '文案')"
        ))


def test_guest_pipeline_gets_config_form_params(monkeypatch: Any) -> None:
    from parsehub.types import VideoRef

    import plugins.parse.guest as guest_mod

    captured: dict[str, Any] = {}

    class FakeCache:
        async def get(self, key: str) -> Any:
            return None

    class FakeParseCache:
        async def get(self, key: str) -> Any:
            return SimpleNamespace(
                media=[VideoRef(url="https://cdn/v.mp4")],
                title="T",
                content="C",
                raw_url="https://example.com/g",
            )

    class FakePipeline:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            captured.update(kwargs)
            self.waited = False

        def __enter__(self) -> Any:
            return self

        def __exit__(self, *exc: Any) -> None: ...

        async def run(self) -> Any:
            return SimpleNamespace(processed_list=[object()])

    async def fake_rich(pr: Any, config: Any) -> Any:
        return object()

    class FakeResponder:
        answered = False

        async def answer(self, result: Any, fallback: Any = None) -> None:
            self.answered = True

    monkeypatch.setattr(guest_mod, "persistent_cache", FakeCache())
    monkeypatch.setattr(guest_mod, "parse_cache", FakeParseCache())
    monkeypatch.setattr(guest_mod, "ParsePipeline", FakePipeline)
    monkeypatch.setattr(guest_mod, "_to_guest_rich", fake_rich)
    monkeypatch.setattr(
        guest_mod.ParseService, "get_raw_url",
        lambda self, q, **kw: asyncio.sleep(0, result="https://example.com/g"),
    )
    config = SettingsConfig(slideshow_keep_music=True, twitter_live_photo=False)
    responder = FakeResponder()
    asyncio.run(
        guest_mod._guest_parse(
            cast(Any, object()), cast(Any, responder), "https://example.com/g",
            "zh-hans", config, cast(Any, lambda s: s),
        )
    )
    assert captured["slideshow_keep_music"] is True
    assert captured["twitter_live_photo"] is False
    assert captured["singleflight"] is True
    assert responder.answered is True


def test_chosen_rate_limited_before_download(monkeypatch: Any) -> None:
    import plugins.parse.inline as inline_mod
    from utils.rate_limit import ParseRateLimitExceeded

    edits: list[str] = []

    class FakeCli:
        async def edit_inline_text(self, **kw: Any) -> None:
            edits.append(kw.get("text", ""))

    class FakeUserService:
        def __init__(self, session: Any) -> None: ...

        async def get_lang(self, uid: int) -> str:
            return "zh-hans"

    class FakeSettingsService:
        def __init__(self, session: Any) -> None: ...

        async def get_config_by_user(self, uid: int) -> SettingsConfig:
            return SettingsConfig()

    @asynccontextmanager
    async def fake_session():
        yield object()

    async def limited(user_id: int) -> None:
        raise ParseRateLimitExceeded(12, should_notify=True)

    def boom_pipeline(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("限速时不应启动 pipeline")

    monkeypatch.setattr(inline_mod, "get_session", fake_session)
    monkeypatch.setattr(inline_mod, "UserService", FakeUserService)
    monkeypatch.setattr(inline_mod, "SettingsService", FakeSettingsService)
    monkeypatch.setattr(inline_mod.parse_rate_limiter, "check", limited)
    monkeypatch.setattr(inline_mod, "ParsePipeline", boom_pipeline)

    chosen = SimpleNamespace(
        result_id="download_0",
        inline_message_id="mid1",
        from_user=SimpleNamespace(id=777),
        query="https://example.com/v",
    )
    asyncio.run(inline_mod.inline_result_download(cast(Any, FakeCli()), cast(Any, chosen)))
    assert edits and "12" in edits[0]
