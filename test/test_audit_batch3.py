# 审计第三批（健壮性 #15-22）回归测试。
import asyncio
import zipfile
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from parsehub.errors import ContentUnavailableError, DownloadError, FallbackAttempt, FallbackError, ParseError
from pyrogram.errors import FloodPremiumWait, FloodWait
from pyrogram.types import InputMediaPhoto

from plugins.parse import sender_core
from plugins.parse.sender_core import MessageSender, flood_retry
from plugins.parse.sender_media import send_multi
from repo.settings import SettingsConfig
from services.parser import _is_retryable
from utils.helpers import PartialSendError, run_subprocess
from utils.media_transcode_runner import TRANSCODE_TIMEOUT_CAP, run_transcode


@pytest.fixture(autouse=True)
def _reset_cooldown():
    sender_core._flood_cooldown_until = 0.0
    yield
    sender_core._flood_cooldown_until = 0.0


# --- #15 FloodWait -------------------------------------------------------


def test_flood_wait_over_cap_fails_fast(monkeypatch):
    async def _no_sleep(*args, **kwargs):
        return None

    monkeypatch.setattr(asyncio, "sleep", _no_sleep)

    async def _always_flood():
        raise FloodWait(int(sender_core.MAX_FLOOD_WAIT) + 3600)

    with pytest.raises(FloodWait):
        asyncio.run(flood_retry(_always_flood))


def test_flood_premium_wait_retried(monkeypatch):
    async def _no_sleep(*args, **kwargs):
        return None

    monkeypatch.setattr(asyncio, "sleep", _no_sleep)
    calls = {"n": 0}

    async def _flaky():
        calls["n"] += 1
        if calls["n"] == 1:
            raise FloodPremiumWait(0)
        return "ok"

    assert asyncio.run(flood_retry(_flaky)) == "ok"
    assert calls["n"] == 2


def test_chat_action_failure_ignored():
    class _Msg:
        async def reply_chat_action(self, action):
            raise FloodWait(9999)

    sender = MessageSender(cli=cast(Any, None), msg=cast(Any, _Msg()), config=SettingsConfig())
    asyncio.run(sender.typing())  # 不抛错


# --- #16 孤儿子进程 -------------------------------------------------------


def test_run_subprocess_cancel_kills_child():
    async def _run():
        task = asyncio.create_task(run_subprocess(["sleep", "30"], timeout=60))
        await asyncio.sleep(0.2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(asyncio.wait_for(_run(), timeout=10))


def test_run_subprocess_timeout_kills_child():
    async def _run():
        with pytest.raises(TimeoutError):
            await run_subprocess(["sleep", "30"], timeout=0.2)

    asyncio.run(asyncio.wait_for(_run(), timeout=10))


# --- #17 转码超时上限 -----------------------------------------------------


def test_transcode_timeout_capped():
    seen = {}

    async def _executor(cmd, timeout):
        seen["timeout"] = timeout
        return 0, ""

    ok = asyncio.run(
        run_transcode(["ffmpeg", "-y", "out.mp4"], duration=7200, logger=lambda *a: None, executor=_executor)
    )
    assert ok is True
    assert seen["timeout"] == TRANSCODE_TIMEOUT_CAP


# --- #18 部分成功只补发 ---------------------------------------------------


def test_send_multi_fallback_only_remaining():
    sent_groups: list[list[Any]] = []
    calls = {"n": 0}

    class _Sender:
        async def upload_photo(self):
            return None

        async def upload_document(self):
            return None

        async def media_group(self, media):
            calls["n"] += 1
            if calls["n"] == 2:
                raise RuntimeError("batch2 failed")
            sent_groups.append(list(media))
            return [SimpleNamespace(photo=SimpleNamespace(file_id=f"f{i}"), video=None, document=None, animation=None, audio=None) for i, _ in enumerate(media)]

    photos = [InputMediaPhoto(media=f"/tmp/{i}.jpg") for i in range(25)]
    result = asyncio.run(
        send_multi(cast(Any, _Sender()), photos, [], "cap", [], _t=lambda s: s)  # type: ignore[arg-type]
    )
    assert result is None  # 兼容模式不写缓存
    # 第一批 10 张正常发出；补发只发剩余 15 张（10+5），不重发已成功的
    assert [len(g) for g in sent_groups] == [10, 10, 5]


# --- #19 重试分类 ---------------------------------------------------------


def test_retry_classification():
    assert _is_retryable(ContentUnavailableError("x")) is False
    assert _is_retryable(ParseError("被风控拦截")) is False
    assert _is_retryable(ParseError("网络连接错误")) is True
    assert _is_retryable(TimeoutError()) is True
    assert _is_retryable(DownloadError("x", status_code=404)) is False
    assert _is_retryable(DownloadError("x", status_code=429)) is True
    assert _is_retryable(DownloadError("x", status_code=503)) is True
    deterministic = FallbackError([FallbackAttempt("a", ParseError("被风控拦截"))])
    assert _is_retryable(deterministic) is False
    mixed = FallbackError(
        [FallbackAttempt("a", ParseError("被风控拦截")), FallbackAttempt("b", TimeoutError())]
    )
    assert _is_retryable(mixed) is True


# --- #20 singleflight 共享结果 --------------------------------------------


def test_singleflight_owner_failure_one_takeover(monkeypatch):
    from services import pipeline as pipeline_mod

    pipeline_mod._inflight.clear()
    executions = {"n": 0}

    class _Reporter:
        async def report(self, text):
            return None

        async def report_error(self, stage, error):
            return None

        async def dismiss(self):
            return None

    def _make():
        p = pipeline_mod.ParsePipeline(
            "https://example.com/x", "https://example.com/x", _Reporter(), t=lambda s: s  # type: ignore[arg-type]
        )

        async def _execute():
            executions["n"] += 1
            await asyncio.sleep(0.05)
            if executions["n"] == 1:
                return None  # owner 失败
            return pipeline_mod.PipelineResult(parse_result=cast(Any, SimpleNamespace()))

        p._execute = _execute  # type: ignore[method-assign]
        return p

    async def _run():
        pipelines = [_make() for _ in range(4)]

        async def _one(p):
            result = await p.run()
            p.finish()  # 生产里 dispatch 完成后 with 退出时 finish
            return result

        return await asyncio.gather(*(_one(p) for p in pipelines))

    results = asyncio.run(asyncio.wait_for(_run(), timeout=10))
    # owner 失败后只一个等待者接手重跑：总执行 2 次，不是 4 次
    assert executions["n"] == 2
    assert sum(1 for r in results if r is not None) == 1
    pipeline_mod._inflight.clear()


# --- #21 大小上限 ---------------------------------------------------------


def test_ugoira_extract_size_cap(tmp_path: Path):
    from parsehub.errors import DownloadError as DE

    from parsers.fork_pixiv import PixivUgoiraParseResult

    zip_path = tmp_path / "u.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("000.jpg", b"x" * 1024)
    frames = [("000.jpg", 100)]
    # 正常解压
    paths = PixivUgoiraParseResult._extract_frames(zip_path, tmp_path / "work", frames)
    assert len(paths) == 1
    # 帧数超限
    with pytest.raises(DE):
        PixivUgoiraParseResult._extract_frames(
            zip_path, tmp_path / "work2", [("000.jpg", 100)] * 2001
        )


def test_partial_send_error_carries_count():
    e = PartialSendError("x", sent_count=3)
    assert e.sent_count == 3


# --- #22 缓存 upsert 原子性（同 key 并发写不抛 IntegrityError）----------


def test_cache_upsert_on_conflict(tmp_path: Path):
    from datetime import UTC, datetime

    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from db.base import Base
    from repo.cache import CacheRepo

    async def _run():
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path}/c.db")
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        maker = async_sessionmaker(engine, expire_on_commit=False)
        now = datetime.now(UTC)
        async with maker() as session:
            repo = CacheRepo(session)
            await repo.upsert(key="k" * 64, url="u1", entry_json={"a": 1}, accessed_at=now)
            await session.commit()
        async with maker() as session:
            repo = CacheRepo(session)
            await repo.upsert(key="k" * 64, url="u2", entry_json={"a": 2}, accessed_at=now)
            await session.commit()
            row = await repo.get("k" * 64)
            assert row is not None and row.url == "u2" and row.entry_json == {"a": 2}
        await engine.dispose()

    asyncio.run(_run())
