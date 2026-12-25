"""批次 F 回归：迁移链完整性、设置并发/迁移/读路径、cwd 锚定、小项。"""

import asyncio
import os
import sqlite3
import subprocess
import sys
from datetime import UTC
from pathlib import Path

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

ROOT = Path(__file__).resolve().parent.parent


def _alembic(db_path: Path, *args: str, cwd: Path | None = None) -> subprocess.CompletedProcess:
    env = {
        **os.environ,
        "BOT_TOKEN": "test",
        "API_ID": "1",
        "API_HASH": "test",
        "DATABASE_URL": f"sqlite+aiosqlite:///{db_path}",
    }
    return subprocess.run(
        [sys.executable, "-m", "alembic", "-c", str(ROOT / "alembic.ini"), *args],
        cwd=cwd or ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )


def _tables(db_path: Path) -> set[str]:
    return {
        r[0]
        for r in sqlite3.connect(db_path).execute(
            "select name from sqlite_master where type='table'"
        )
    }


def test_alembic_empty_db_upgrade_head_all_tables(tmp_path):
    """空库单独 upgrade head（任意 cwd）表齐全，不靠 create_all。"""
    db = tmp_path / "empty.db"
    result = _alembic(db, "upgrade", "head", cwd=tmp_path)
    assert result.returncode == 0, result.stderr[-2000:]
    assert {
        "users", "chats", "settings", "cache", "parse_queue_pending",
        "forum_topics", "parse_queue_done", "parse_message_batch_done",
    } <= _tables(db)


def test_alembic_downgrade_upgrade_roundtrip(tmp_path):
    """head -> downgrade 一步（b7c9 pending 唯一键回退）-> upgrade head。

    全程降到 base 会经过 b3a0/purge 的不可降级迁移（已文档化，
    需备份恢复），不在此往返范围内。
    """
    db = tmp_path / "roundtrip.db"
    assert _alembic(db, "upgrade", "head").returncode == 0
    result = _alembic(db, "downgrade", "-1")
    assert result.returncode == 0, result.stderr[-2000:]
    result = _alembic(db, "upgrade", "head")
    assert result.returncode == 0, result.stderr[-2000:]
    assert "parse_queue_pending" in _tables(db)


def test_alembic_legacy_user_settings_missing_schema_version(tmp_path):
    """旧 user_settings 缺 schema_version 键、settings 已有 user 行时不崩不误报。"""
    db = tmp_path / "legacy.db"
    conn = sqlite3.connect(db)
    # 先升到初始迁移建基础表，再手工造旧表与已有 settings 行
    assert _alembic(db, "upgrade", "a43d3810bad8").returncode == 0
    conn.execute(
        "INSERT INTO users (id, telegram_user_id, language_code) VALUES (1, 111, 'zh-hans')"
    )
    conn.execute(
        "INSERT INTO users (id, telegram_user_id, language_code) VALUES (2, 222, 'zh-hans')"
    )
    conn.execute(
        "CREATE TABLE user_settings (user_id INTEGER PRIMARY KEY, settings_json JSON, "
        "lock_version INTEGER, created_at DATETIME, updated_at DATETIME)"
    )
    conn.execute(
        "INSERT INTO user_settings VALUES (1, '{\"hide_title\": true}', 0, '2026-01-01', '2026-01-01')"
    )
    conn.execute(
        "INSERT INTO user_settings VALUES (2, '{\"hide_desc\": true}', 0, '2026-01-01', '2026-01-01')"
    )
    # user 2 在 settings 已有更新的行，应跳过不覆盖、不误报
    conn.execute(
        "INSERT INTO settings (scope, user_id, config, schema_version, lock_version) "
        "VALUES ('user', 2, '{\"hide_source\": true}', 1, 0)"
    )
    conn.commit()
    conn.close()
    result = _alembic(db, "upgrade", "head")
    assert result.returncode == 0, result.stderr[-2000:]
    rows = sqlite3.connect(db).execute(
        "SELECT user_id, config FROM settings WHERE scope='user' ORDER BY user_id"
    ).fetchall()
    assert len(rows) == 2
    assert "hide_title" in rows[0][1]
    assert "hide_source" in rows[1][1]  # 未被旧表覆盖


async def _make_session_factory(tmp_path):
    import db.models  # noqa: F401
    from db.base import Base

    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path}/settings.db")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return engine, async_sessionmaker(bind=engine, expire_on_commit=False)


def test_settings_concurrent_patch_and_toggle(tmp_path):
    async def run():
        from services.settings import SettingsService, UserSettingsTarget

        engine, factory = await _make_session_factory(tmp_path)
        target = UserSettingsTarget(telegram_user_id=424242)

        async def patch(field, value):
            async with factory() as session:
                await SettingsService(session).patch_config(target, **{field: value})
                await session.commit()

        # 并发 patch 不同字段（含首写撞唯一键）全部落库不抛
        await asyncio.gather(
            patch("hide_title", True),
            patch("hide_desc", True),
            patch("hide_source", True),
        )
        async with factory() as session:
            config = await SettingsService(session).get_config(target)
        assert config.hide_title and config.hide_desc and config.hide_source

        # 并发 toggle 两次回到原值
        async def toggle():
            async with factory() as session:
                await SettingsService(session).toggle_bool(target, "hide_title")
                await session.commit()

        await asyncio.gather(toggle(), toggle())
        async with factory() as session:
            config = await SettingsService(session).get_config(target)
        assert config.hide_title is True
        await engine.dispose()

    asyncio.run(run())


def test_settings_read_path_creates_no_rows(tmp_path):
    async def run():
        from db.models.chat import Chat
        from db.models.user import User
        from services.settings import GroupMemberSettingsTarget, SettingsService

        engine, factory = await _make_session_factory(tmp_path)
        async with factory() as session:
            config = await SettingsService(session).get_config(
                GroupMemberSettingsTarget(telegram_chat_id=-100999, telegram_user_id=777)
            )
            await session.commit()
        assert config is not None
        async with factory() as session:
            assert (await session.scalars(select(User))).all() == []
            assert (await session.scalars(select(Chat))).all() == []
        await engine.dispose()

    asyncio.run(run())


def test_settings_schema_migrate_loop_increments(tmp_path, monkeypatch):
    """构造 v1->v2 假迁移：局部版本变量必须递增，不死循环。"""
    async def run():
        import repo.settings.repo as repo_mod
        from repo.settings.repo import SettingsRepo, SettingsTarget
        from services.user import UserService

        engine, factory = await _make_session_factory(tmp_path)
        monkeypatch.setattr(repo_mod, "CURRENT_SCHEMA_VERSION", 2)
        monkeypatch.setitem(
            repo_mod.REGISTRY, 1, lambda cfg: {**cfg, "hide_title": True}
        )
        async with factory() as session:
            user = await UserService(session).ensure(313131)
            repo = SettingsRepo(session)
            await repo.add(SettingsTarget.user(user_id=user.id))
            await session.commit()
        async with factory() as session:
            repo = SettingsRepo(session)
            migrated = await asyncio.wait_for(
                repo.migrate(SettingsTarget.user(user_id=user.id)), timeout=5
            )
            assert migrated is not None
            assert migrated.schema_version == 2
            assert migrated.config.get("hide_title") is True
        await engine.dispose()

    asyncio.run(run())


def test_settings_corrupt_config_falls_back_to_default(tmp_path):
    async def run():
        from db.models.settings import Settings, SettingsScope
        from services.settings import SettingsService, UserSettingsTarget
        from services.user import UserService

        engine, factory = await _make_session_factory(tmp_path)
        async with factory() as session:
            user = await UserService(session).ensure(515151)
            session.add(
                Settings(
                    scope=SettingsScope.USER,
                    user_id=user.id,
                    config={"hide_title": "not-a-bool-at-all-xyz", "rich_mode": [1, 2]},
                )
            )
            await session.commit()
        async with factory() as session:
            config = await SettingsService(session).get_config(
                UserSettingsTarget(telegram_user_id=515151)
            )
        assert config.hide_title is False  # 默认值，不崩
        await engine.dispose()

    asyncio.run(run())


def test_config_paths_anchored_to_project_root(monkeypatch):
    from core.config import PROJECT_ROOT, BotSettings

    monkeypatch.chdir("/tmp")
    settings = BotSettings(
        bot_token="1:test", api_id="1", api_hash="test",
        data_path="data", download_dir="downloads",
        database_url="sqlite+aiosqlite:///data/bot.db",
    )
    assert settings.data_path == PROJECT_ROOT / "data"
    assert settings.download_dir == PROJECT_ROOT / "downloads"
    assert str(PROJECT_ROOT / "data" / "bot.db") in settings.database_url


def test_database_url_rejects_non_sqlite():
    from pydantic import ValidationError

    from core.config import BotSettings

    with pytest.raises(ValidationError):
        BotSettings(
            bot_token="1:test", api_id="1", api_hash="test",
            database_url="postgresql+asyncpg://u:p@localhost/db",
        )


def test_model_repr_masks_sensitive_and_skips_relationships():
    from db.models.cache import Cache

    cache = Cache(key="k" * 64, url="https://example.com/secret?token=x",
                  entry_json={"a": "b" * 500})
    text = repr(cache)
    assert "secret" not in text
    assert "b" * 100 not in text


def test_cache_remove_by_keys_actual_count(tmp_path):
    async def run():
        from datetime import datetime

        from repo.cache import CacheRepo

        engine, factory = await _make_session_factory(tmp_path)
        now = datetime.now(UTC)
        async with factory() as session:
            repo = CacheRepo(session)
            await repo.upsert(key="a", url="u1", entry_json={}, accessed_at=now)
            await repo.upsert(key="b", url="u2", entry_json={}, accessed_at=now)
            await session.commit()
        async with factory() as session:
            repo = CacheRepo(session)
            deleted = await repo.remove_by_keys(["a", "b", "missing", "a"])
            await session.commit()
        assert deleted == 2
        await engine.dispose()

    asyncio.run(run())


# ---------- E 批残余：分类 ----------
def test_download_fallback_classification():
    from parsehub.errors import DownloadFallbackError, UnknownPlatform
    from parsehub.types import DownloadError, FallbackAttempt

    from services.parser import _is_retryable, is_permanent_failure
    from utils.retry import is_retryable_error

    def fb(*codes):
        return DownloadFallbackError(
            [FallbackAttempt(f"layer{i}", DownloadError("x", status_code=c)) for i, c in enumerate(codes)]
        )

    assert is_permanent_failure(fb(404, 410))
    assert not is_permanent_failure(fb(404, 503))
    assert not is_permanent_failure(fb(503))
    assert _is_retryable(fb(503))
    assert not _is_retryable(fb(404, 410))
    assert not is_retryable_error(fb(404, 410))
    assert is_retryable_error(fb(404, 503))
    assert is_permanent_failure(UnknownPlatform("x"))
    assert not _is_retryable(UnknownPlatform("x"))


def test_unknown_platform_marks_permanent():
    from services.parser import ParseService, permanent_failure_seen, reset_permanent_failure

    reset_permanent_failure()
    with pytest.raises(ValueError):
        ParseService().get_platform("https://unknown.example.com/abc")
    assert permanent_failure_seen()


def test_cookie_health_network_not_counted():
    import httpx
    from parsehub.types import LoginRequiredError, ParseError

    from services.cookie_health import CookieHealth

    health = CookieHealth()
    for err in (
        httpx.ConnectError("boom"),
        httpx.ProxyError("boom"),
        TimeoutError("boom"),
    ):
        health.record_failure("douyin", "c1", err, "https://example.com/x")
    try:
        raise ParseError("wrapped") from httpx.ConnectError("boom")
    except ParseError as e:
        health.record_failure("douyin", "c1", e, "https://example.com/x")
    assert health.get("c1", "douyin") is None
    assert health.last_failed_url("douyin") is None
    health.record_failure("douyin", "c1", LoginRequiredError("login"), "https://example.com/y")
    stat = health.get("c1", "douyin")
    assert stat is not None and stat.fail_streak == 1


def test_telegraph_flood_wait_and_title_truncation(monkeypatch):
    from telegraph.exceptions import RetryAfterError

    from utils import ph

    calls = {"n": 0, "titles": []}

    class FakeAPI:
        def __init__(self, **kw):
            self._telegraph = type("T", (), {"session": None})()

        async def create_page(self, title, *a):
            calls["n"] += 1
            calls["titles"].append(title)
            if calls["n"] == 1:
                raise RetryAfterError(1)
            return {"path": "p", "url": "u", "title": title, "description": "",
                    "views": 0, "can_edit": True}

    monkeypatch.setattr(ph, "TelegraphAPI", FakeAPI)
    sleeps = []

    async def fake_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(ph.asyncio, "sleep", fake_sleep)

    async def run():
        async with ph.Telegraph(token="t") as tg:
            page = await tg.create_page("题" * 300, html_content="<p>x</p>")
        assert page.url == "u"

    asyncio.run(run())
    assert calls["n"] == 2 and sleeps == [1]
    assert len(calls["titles"][-1]) == 256


def test_weixin_empty_article_and_text_raise(monkeypatch):
    from types import SimpleNamespace

    from parsehub.provider_api.weixin import WXItemShowType
    from parsehub.types import ContentUnavailableError

    import parsers.fork_weixin as wx_mod

    parser = wx_mod.ForkWeixinParser.__new__(wx_mod.ForkWeixinParser)

    async def fake_fetch(url):
        return "<html></html>"

    monkeypatch.setattr(parser, "_fetch_html", fake_fetch, raising=False)
    monkeypatch.setattr(wx_mod, "_load_payload", lambda html: {"item_show_type": 0})

    empty_article = SimpleNamespace(
        item_show_type=WXItemShowType.ARTICLE, title="只有标题",
        markdown_content="", imgs=[], photos=[], text_content="",
    )
    monkeypatch.setattr(wx_mod.WX, "_parse_data", staticmethod(lambda html: empty_article))
    with pytest.raises(ContentUnavailableError):
        asyncio.run(parser._do_parse("https://mp.weixin.qq.com/s/x"))

    monkeypatch.setattr(wx_mod, "_load_payload", lambda html: {"item_show_type": 10})
    empty_text = SimpleNamespace(
        item_show_type=WXItemShowType.TEXT, title="",
        markdown_content="", imgs=[], photos=[], text_content="  ",
    )
    monkeypatch.setattr(wx_mod.WX, "_parse_data", staticmethod(lambda html: empty_text))
    with pytest.raises(ContentUnavailableError):
        asyncio.run(parser._do_parse("https://mp.weixin.qq.com/s/x"))


def test_pixiv_id_validation_and_delay_clamp():
    from parsers.fork_pixiv import MAX_UGOIRA_FRAME_DELAY_MS, ForkPixivParser

    for bad in ("0", "000123", "1234567890123456"):
        assert ForkPixivParser._extract_illust_id(f"https://www.pixiv.net/artworks/{bad}") is None
        assert ForkPixivParser._extract_novel_id(
            f"https://www.pixiv.net/novel/show.php?id={bad}"
        ) is None
    assert ForkPixivParser._extract_illust_id("https://www.pixiv.net/artworks/123456789") == "123456789"
    assert MAX_UGOIRA_FRAME_DELAY_MS == 60_000


def test_pixiv_deterministic_failures_permanent():
    from parsehub.errors import InvalidUrlError
    from parsehub.types import ContentUnavailableError

    from parsers.fork_pixiv import ForkPixivParser
    from services.parser import is_permanent_failure

    parser = ForkPixivParser.__new__(ForkPixivParser)
    with pytest.raises(InvalidUrlError) as ei:
        asyncio.run(parser._do_parse("https://www.pixiv.net/artworks/0"))
    assert is_permanent_failure(ei.value)
    assert is_permanent_failure(ContentUnavailableError("Pixiv 小说正文为空"))


# ---------- 管理员面板过期/ref ----------
def test_admin_pending_selection_expiry():
    import time as time_mod

    from plugins.admin import handlers as adm

    adm.PENDING.clear()
    adm.SELECTIONS.clear()
    pending = adm.PendingInput("cookie", "douyin", 1, 2, "prompt",
                               expires_at=time_mod.monotonic() - 1)
    adm.PENDING[(1, 3)] = pending
    adm.SELECTIONS[(1, 2)] = ("douyin", {"c": {"secret"}}, time_mod.monotonic() - 1)
    adm._sweep_expired()
    assert adm.PENDING == {} and adm.SELECTIONS == {}
    # 未过期 selection 滑动续期
    sel = adm._selection(1, 2, "douyin", create=True)
    sel["c"] = {"x"}
    before = adm.SELECTIONS[(1, 2)][2]
    assert adm._selection(1, 2, "douyin")["c"] == {"x"}
    assert adm.SELECTIONS[(1, 2)][2] >= before
    adm.SELECTIONS.clear()
