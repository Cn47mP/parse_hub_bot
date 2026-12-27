# 队列可恢复：入队落库待处理记录，结束删行，重启后 recover 重新入队。
# 2026-12-14 实测事故：50 条批量链接处理中重启 bot，32 条待处理被纯内存队列丢弃。

import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any, cast

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import plugins.parse.queue as queue_mod
from db.base import Base
from db.models.queue import ParseQueuePending
from plugins.parse.context import ParseRequest
from plugins.parse.queue import ParseQueue, done_key
from repo.settings import ParseMode, SettingsConfig


class FakeMsg:
    def __init__(self, *, chat_id: int = 1001, msg_id: int = 9001, user_id: int | None = 777) -> None:
        self.chat = SimpleNamespace(id=chat_id)
        self.id = msg_id
        self.from_user = SimpleNamespace(id=user_id) if user_id is not None else None
        self.empty = False
        self.delete_calls = 0

    async def delete(self) -> None:
        self.delete_calls += 1


def _req(msg: FakeMsg, url: str, **kwargs: Any) -> ParseRequest:
    return ParseRequest(
        cli=cast(Any, None),
        msg=cast(Any, msg),
        url=url,
        mode=kwargs.pop("mode", ParseMode.PREVIEW),
        config=SettingsConfig(),
        t_=cast(Any, lambda s: s),
        delete_share_url_msg=True,
        **kwargs,
    )


def _install_memory_db(monkeypatch: Any) -> async_sessionmaker:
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


async def _pending_urls(maker: async_sessionmaker) -> list[str]:
    from sqlalchemy import select

    async with maker() as session:
        rows = await session.execute(select(ParseQueuePending.url).order_by(ParseQueuePending.id))
        return list(rows.scalars())


def _started_queue() -> ParseQueue:
    q = ParseQueue()
    q._started = True
    return q


def test_submit_persists_pending_and_record_result_deletes(monkeypatch: Any) -> None:
    maker = _install_memory_db(monkeypatch)
    q = _started_queue()
    msg = FakeMsg()
    urls = [f"https://example.com/{i}" for i in range(3)]

    enqueued = asyncio.run(q.submit([_req(msg, u) for u in urls]))
    assert enqueued == 3
    assert asyncio.run(_pending_urls(maker)) == urls

    # 成功与失败都结束任务：待处理行都应删除。
    asyncio.run(q._record_result(_req(msg, urls[0]), succeeded=True))
    asyncio.run(q._record_result(_req(msg, urls[1]), succeeded=False))
    assert asyncio.run(_pending_urls(maker)) == [urls[2]]


def test_clear_done_for_reset_deletes_db_rows(monkeypatch: Any) -> None:
    """/jxjx 重置清已完成记录：内存+DB 全文案变体都删，其他链接保留。

    ParseQueueDone 是复合主键无 id 列，此前按 .id 删行必失败、
    只清内存（2026-12-27 生产日志实测）。
    """
    from db.models.queue import ParseQueueDone

    maker = _install_memory_db(monkeypatch)
    q = _started_queue()
    msg = FakeMsg()
    url = "https://example.com/a?xsec_token=tok1"
    other = "https://example.com/b"

    async def seed() -> None:
        async with maker() as session:
            session.add_all(
                [
                    ParseQueueDone(
                        user_id=777, chat_id=1001, mode="preview", url=url, custom_content=""
                    ),
                    ParseQueueDone(
                        user_id=777,
                        chat_id=1001,
                        mode="preview",
                        url="https://example.com/a?xsec_token=tok2",
                        custom_content="文案",
                    ),
                    ParseQueueDone(
                        user_id=777, chat_id=1001, mode="preview", url=other, custom_content=""
                    ),
                ]
            )
            await session.commit()

    asyncio.run(seed())
    q._add_done(done_key(_req(msg, url)))
    asyncio.run(q._clear_done_for_reset(_req(msg, url, bypass_cache=True)))

    async def remaining() -> list[str]:
        from sqlalchemy import select

        async with maker() as session:
            rows = await session.execute(select(ParseQueueDone.url))
            return list(rows.scalars())

    assert asyncio.run(remaining()) == [other]
    assert done_key(_req(msg, url)) not in q._done_urls


def test_clear_pending_deletes_rows(monkeypatch: Any) -> None:
    maker = _install_memory_db(monkeypatch)
    q = _started_queue()
    msg = FakeMsg()
    urls = [f"https://example.com/{i}" for i in range(2)]
    asyncio.run(q.submit([_req(msg, u) for u in urls]))
    assert asyncio.run(_pending_urls(maker)) == urls

    async def _clear() -> int:
        cleared = await q.clear_pending()
        await asyncio.sleep(0.05)  # 等 ensure_future 的删行任务跑完
        return cleared

    assert asyncio.run(_clear()) == 2
    assert asyncio.run(_pending_urls(maker)) == []


def test_recover_reenqueues_and_filters_done_and_missing(monkeypatch: Any) -> None:
    maker = _install_memory_db(monkeypatch)
    msg = FakeMsg(msg_id=9001)
    gone_msg = FakeMsg(msg_id=9002)
    urls = [f"https://example.com/{i}" for i in range(3)]

    # 模拟上个进程：3 条入队落库，其中 1 条其实已成功（残行），另 1 条原消息已删。
    q1 = _started_queue()
    asyncio.run(q1.submit([_req(msg, urls[0]), _req(msg, urls[1]), _req(gone_msg, urls[2])]))
    assert asyncio.run(_pending_urls(maker)) == urls

    class FakeCli:
        async def get_messages(self, chat_id: int, msg_id: int) -> Any:
            return msg if msg_id == 9001 else None

    # recover 内重读 config/lang：隔离数据库服务层。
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
    q2._add_done(done_key(_req(msg, urls[0])))  # 已成功的残行应被过滤
    enqueued = asyncio.run(q2.recover(FakeCli()))

    assert enqueued == 1
    assert q2.pending == 1
    # 残行与原消息已删的行被清掉，只剩重新入队的那条。
    assert asyncio.run(_pending_urls(maker)) == [urls[1]]


def test_stopping_interrupted_task_keeps_pending_row(monkeypatch: Any) -> None:
    """部署重启打断上传：任务以失败返回时不能删 pending 行，
    否则重启后 recover 无行可恢复（zip 上传被打断实测）。"""
    maker = _install_memory_db(monkeypatch)
    q = _started_queue()
    msg = FakeMsg()
    req = _req(msg, "https://example.com/zip1", mode=ParseMode.ZIP)
    asyncio.run(q.submit([req]))
    assert asyncio.run(_pending_urls(maker)) == [req.url]

    import plugins.parse.handlers as handlers

    async def interrupted(r: ParseRequest) -> bool:
        return False  # 上传被停机打断，表现为普通失败

    monkeypatch.setattr(handlers, "_handle_parse_request", interrupted)
    q._stopping = True
    asyncio.run(q._run_one(req))
    # 行保留：下次启动 recover 能整任务重跑（含 zip 模式）
    assert asyncio.run(_pending_urls(maker)) == [req.url]
    assert done_key(req) not in q._done_urls


def test_stopping_succeeded_task_records_done(monkeypatch: Any) -> None:
    """停机前已成功的任务照常记 done 删行，重启不重复发送。"""
    maker = _install_memory_db(monkeypatch)
    q = _started_queue()
    msg = FakeMsg()
    req = _req(msg, "https://example.com/zip2", mode=ParseMode.ZIP)
    asyncio.run(q.submit([req]))

    import plugins.parse.handlers as handlers

    async def done(r: ParseRequest) -> bool:
        return True

    monkeypatch.setattr(handlers, "_handle_parse_request", done)
    q._stopping = True
    asyncio.run(q._run_one(req))
    assert asyncio.run(_pending_urls(maker)) == []
    assert done_key(req) in q._done_urls


def test_cancelled_task_keeps_pending_row(monkeypatch: Any) -> None:
    maker = _install_memory_db(monkeypatch)
    q = _started_queue()
    msg = FakeMsg()
    req = _req(msg, "https://example.com/raw1", mode=ParseMode.RAW)
    asyncio.run(q.submit([req]))

    import plugins.parse.handlers as handlers

    async def cancelled(r: ParseRequest) -> bool:
        raise asyncio.CancelledError

    monkeypatch.setattr(handlers, "_handle_parse_request", cancelled)
    q._stopping = True
    try:
        asyncio.run(q._run_one(req))
    except asyncio.CancelledError:
        pass
    assert asyncio.run(_pending_urls(maker)) == [req.url]
