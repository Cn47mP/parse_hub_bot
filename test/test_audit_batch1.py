# 优化审计第一批（2026-12-19）：日志脱敏、轮播缓存键、毒缓存、
# 队列先落库后入队、恢复瞬时错误保留、去重键含 chat/mode/bypass。

import asyncio
from types import SimpleNamespace
from typing import Any, cast

import pytest
from pyrogram.errors import FileReferenceExpired

import plugins.parse.parse_flow as parse_flow
from log import _redact_record, redact_url
from plugins.parse.context import ParseRequest
from plugins.parse.parse_flow import cache_key_url, try_cached_send
from plugins.parse.queue import ParseQueue
from repo.settings import ParseMode, SettingsConfig
from services.cache import CacheEntry, CacheParseResult


def test_redact_url_masks_sensitive_params() -> None:
    url = "https://www.xiaohongshu.com/explore/abc?xsec_token=SECRET&xsec_source=pc_feed"
    redacted = redact_url(url)
    assert "SECRET" not in redacted
    assert "xsec_source=pc_feed" in redacted
    assert redact_url("https://example.com/a?b=1") == "https://example.com/a?b=1"


def test_log_patcher_redacts_message_urls() -> None:
    record: dict[str, Any] = {
        "message": "收到解析请求: url=https://xhslink.com/o/x?xsec_token=SECRET, mode=preview"
    }
    _redact_record(record)
    assert "SECRET" not in record["message"]


class FakeMsg:
    def __init__(self, *, chat_id: int = 1001, msg_id: int = 9001, user_id: int = 777) -> None:
        self.chat = SimpleNamespace(id=chat_id)
        self.id = msg_id
        self.from_user = SimpleNamespace(id=user_id)
        self.empty = False

    async def delete(self) -> None: ...


def _req(msg: FakeMsg, url: str = "https://example.com/0", **kwargs: Any) -> ParseRequest:
    return ParseRequest(
        cli=cast(Any, None),
        msg=cast(Any, msg),
        url=url,
        mode=kwargs.pop("mode", ParseMode.PREVIEW),
        config=kwargs.pop("config", SettingsConfig()),
        t_=cast(Any, lambda s: s),
        delete_share_url_msg=True,
        **kwargs,
    )


def test_cache_key_url_slideshow_variant() -> None:
    raw = "https://raw.example/1"
    off = _req(FakeMsg(), config=SettingsConfig(slideshow_keep_music=False))
    on = _req(FakeMsg(), config=SettingsConfig(slideshow_keep_music=True))
    assert cache_key_url(raw, off) == raw
    assert cache_key_url(raw, on) != raw
    assert cache_key_url(raw, on).startswith(raw)


def test_try_cached_send_get_error_degrades_to_miss(monkeypatch: pytest.MonkeyPatch) -> None:
    class BoomCache:
        async def get(self, key: str) -> Any:
            raise RuntimeError("db locked")

    monkeypatch.setattr(parse_flow, "persistent_cache", BoomCache())
    result = asyncio.run(try_cached_send(cast(Any, None), "https://raw.example/1", _req(FakeMsg())))
    assert result is None


def test_try_cached_send_failure_removes_entry_and_falls_back(monkeypatch: pytest.MonkeyPatch) -> None:
    removed: list[str] = []

    class FakePersistent:
        async def get(self, key: str) -> CacheEntry:
            return CacheEntry(parse_result=CacheParseResult(title="T"))

        async def remove(self, key: str) -> None:
            removed.append(key)

    async def failing_send(*args: Any, **kwargs: Any) -> None:
        raise FileReferenceExpired()

    monkeypatch.setattr(parse_flow, "persistent_cache", FakePersistent())
    monkeypatch.setattr(parse_flow, "send_cached", failing_send)
    result = asyncio.run(try_cached_send(cast(Any, None), "https://raw.example/1", _req(FakeMsg())))
    assert result is None  # 回退解析
    assert removed == ["https://raw.example/1"]


def _started_queue() -> ParseQueue:
    q = ParseQueue()
    q._started = True
    return q


def test_submit_persists_before_enqueue() -> None:
    q = _started_queue()
    seen_queue_sizes: list[int] = []

    async def fake_persist(requests: list[ParseRequest]) -> None:
        seen_queue_sizes.append(q._queue.qsize())

    q._persist_pending = fake_persist  # type: ignore[method-assign]
    enqueued = asyncio.run(q.submit([_req(FakeMsg(), f"https://example.com/{i}") for i in range(3)]))
    assert enqueued == 3
    assert seen_queue_sizes == [0]  # 落库时队列里还没有任务
    assert q._queue.qsize() == 3


def test_dedupe_key_separates_chat_and_mode() -> None:
    q = _started_queue()

    async def fake_persist(requests: list[ParseRequest]) -> None: ...

    q._persist_pending = fake_persist  # type: ignore[method-assign]
    url = "https://example.com/0"
    reqs = [
        _req(FakeMsg(chat_id=1001, msg_id=1), url),
        _req(FakeMsg(chat_id=2002, msg_id=2), url),  # 不同聊天：不吞
        _req(FakeMsg(chat_id=1001, msg_id=3), url, mode=ParseMode.RAW),  # 不同模式：不吞
        _req(FakeMsg(chat_id=1001, msg_id=4), url, bypass_cache=True),  # /jxjx 重置与普通任务同链接：算重复吞（A1）
        _req(FakeMsg(chat_id=1001, msg_id=5), url),  # 完全相同：吞
    ]
    assert asyncio.run(q.submit(reqs)) == 3


def test_recover_transient_error_keeps_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    from contextlib import asynccontextmanager

    from sqlalchemy import select
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    import plugins.parse.queue as queue_mod
    from db.base import Base
    from db.models.queue import ParseQueuePending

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

    async def _pending_urls() -> list[str]:
        async with maker() as session:
            rows = await session.execute(select(ParseQueuePending.url))
            return list(rows.scalars())
    msg = FakeMsg(msg_id=9001)
    url = "https://example.com/0"
    q1 = _started_queue()
    asyncio.run(q1.submit([_req(msg, url)]))
    assert asyncio.run(_pending_urls()) == [url]

    class FloodCli:
        async def get_messages(self, chat_id: int, msg_id: int) -> Any:
            raise RuntimeError("FloodWait 30s")

    q2 = _started_queue()
    assert asyncio.run(q2.recover(FloodCli())) == 0
    # 瞬时错误不删行，下次启动还能恢复。
    assert asyncio.run(_pending_urls()) == [url]
