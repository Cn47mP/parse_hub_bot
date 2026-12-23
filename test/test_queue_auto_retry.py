# 失败自动重试：退避重入队，pending 行/去重键保留，成功或超次才删行结算。
import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any, cast

from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import plugins.parse.handlers as handlers
import plugins.parse.queue as queue_mod
from db.base import Base
from db.models.queue import ParseQueuePending
from plugins.parse.context import ParseRequest
from plugins.parse.queue import ParseQueue, dedupe_key, done_key
from repo.settings import ParseMode, SettingsConfig


class FakeMsg:
    def __init__(self) -> None:
        self.chat = SimpleNamespace(id=1001)
        self.id = 9001
        self.from_user = SimpleNamespace(id=777)
        self.empty = False
        self.delete_calls = 0

    async def delete(self) -> None:
        self.delete_calls += 1


def _req(msg: FakeMsg, url: str = "https://example.com/1", **kw: Any) -> ParseRequest:
    return ParseRequest(
        cli=cast(Any, None), msg=cast(Any, msg), url=url, mode=ParseMode.PREVIEW,
        config=SettingsConfig(), t_=cast(Any, lambda s: s),
        delete_share_url_msg=True, **kw,
    )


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


async def _rows(maker: async_sessionmaker) -> list[tuple[str, int]]:
    async with maker() as session:
        rows = await session.execute(
            select(ParseQueuePending.url, ParseQueuePending.attempts)
        )
        return [(u, a) for u, a in rows]


def _queue(monkeypatch: Any) -> ParseQueue:
    monkeypatch.setattr(queue_mod, "RETRY_DELAYS", (0.01, 0.01, 0.01))
    q = ParseQueue()
    q._started = True
    return q


def test_failure_schedules_retry_keeps_row_and_dedupe(monkeypatch: Any) -> None:
    maker = _install_db(monkeypatch)
    q = _queue(monkeypatch)
    msg = FakeMsg()
    req = _req(msg)

    async def main() -> None:
        await q.submit([req])
        q._queue.get_nowait()  # 测试绕过 dispatcher 直接 _run_one
        calls = 0

        async def flaky(r: ParseRequest) -> bool:
            nonlocal calls
            calls += 1
            return calls >= 2  # 第一次失败，重试成功

        monkeypatch.setattr(handlers, "_handle_parse_request", flaky)
        await q._run_one(req)
        # 退避中：行保留、attempts=1、去重键保留、消息未结算删除
        assert await _rows(maker) == [(req.url, 1)]
        assert dedupe_key(req) in q._pending_urls
        assert msg.delete_calls == 0
        assert q.pending == 1  # 退避等待计入 pending
        # 重发同链接被去重，不双发
        assert await q.submit([_req(msg)]) == 0
        await asyncio.sleep(0.05)  # 退避结束重入队
        retry_req = q._queue.get_nowait()
        assert retry_req.attempt == 1
        await q._run_one(retry_req)
        assert await _rows(maker) == []  # 成功删行
        assert done_key(req) in q._done_urls
        assert msg.delete_calls == 1  # 最终成功才结算删消息

    asyncio.run(main())


def test_retry_exhaustion_deletes_row_and_settles_failure(monkeypatch: Any) -> None:
    maker = _install_db(monkeypatch)
    q = _queue(monkeypatch)
    msg = FakeMsg()
    req = _req(msg)

    async def main() -> None:
        await q.submit([req])
        q._queue.get_nowait()  # 测试绕过 dispatcher 直接 _run_one

        async def always_fail(r: ParseRequest) -> bool:
            return False

        monkeypatch.setattr(handlers, "_handle_parse_request", always_fail)
        cur = req
        for expected_attempts in (1, 2, 3):
            await q._run_one(cur)
            assert await _rows(maker) == [(req.url, expected_attempts)]
            await asyncio.sleep(0.05)
            cur = q._queue.get_nowait()
            assert cur.attempt == expected_attempts
        # 第 4 次失败（attempt=3 已达上限）：删行、结算失败、消息保留
        await q._run_one(cur)
        assert await _rows(maker) == []
        assert dedupe_key(req) not in q._pending_urls
        assert done_key(req) not in q._done_urls
        assert msg.delete_calls == 0

    asyncio.run(main())


def test_clear_pending_cancels_retry_waiting(monkeypatch: Any) -> None:
    maker = _install_db(monkeypatch)
    monkeypatch.setattr(queue_mod, "RETRY_DELAYS", (60, 300, 900))
    q = ParseQueue()
    q._started = True
    msg = FakeMsg()
    req = _req(msg)

    async def main() -> None:
        await q.submit([req])
        q._queue.get_nowait()  # 测试绕过 dispatcher 直接 _run_one

        async def fail(r: ParseRequest) -> bool:
            return False

        monkeypatch.setattr(handlers, "_handle_parse_request", fail)
        await q._run_one(req)
        assert len(q._retry_waiting) == 1
        assert await q.clear_pending() == 1
        await asyncio.sleep(0.05)
        assert await _rows(maker) == []
        assert q.pending == 0

    asyncio.run(main())
