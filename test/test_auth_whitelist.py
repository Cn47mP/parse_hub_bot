"""步骤 5 收拢测试：白名单统一鉴权入口。

覆盖 core/auth.py 的判断语义（未配置白名单 / 名单内 / 名单外 /
管理员默认放行 / 无 from_user）与共用 filter，以及访客路径
guest.py 的放行/拦截。
全部用假用户、假消息隔离 Telegram，不发真实请求。
"""

import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

import core.auth as auth
from core import admin_filter, allowed_users_filter, is_admin, is_allowed_user

IN_LIST = 111
OUT_LIST = 999


def _set_allowlist(monkeypatch, users, admins=()):
    monkeypatch.setattr(auth, "ALLOWED_PARSE_USERS", list(users))
    monkeypatch.setattr(auth, "ADMIN_IDS", list(admins))


def _fake_update(user_id):
    from_user = SimpleNamespace(id=user_id) if user_id is not None else None
    return SimpleNamespace(from_user=from_user)


# ---- is_allowed_user：名单非空 ----


def test_in_list_allowed(monkeypatch):
    _set_allowlist(monkeypatch, [IN_LIST, 222])
    assert is_allowed_user(IN_LIST) is True


def test_out_of_list_denied(monkeypatch):
    _set_allowlist(monkeypatch, [IN_LIST, 222])
    assert is_allowed_user(OUT_LIST) is False


def test_no_from_user_denied(monkeypatch):
    _set_allowlist(monkeypatch, [IN_LIST])
    assert is_allowed_user(None) is False


# ---- is_allowed_user：未配置白名单 ----


def test_empty_list_means_no_allowlist(monkeypatch):
    """没有生效的配置行 = 没有白名单，不作限制。"""
    _set_allowlist(monkeypatch, [])
    assert is_allowed_user(IN_LIST) is True
    assert is_allowed_user(OUT_LIST) is True
    assert is_allowed_user(None) is True


@pytest.mark.parametrize("value", ["1", "true", "0", "false", ""])
def test_override_env_no_longer_has_effect(monkeypatch, value):
    """旧 ALLOWED_USERS_OVERRIDE 已删除：残留该环境变量不改变语义。"""
    monkeypatch.setenv("ALLOWED_USERS_OVERRIDE", value)
    _set_allowlist(monkeypatch, [])
    assert is_allowed_user(OUT_LIST) is True
    _set_allowlist(monkeypatch, [IN_LIST])
    assert is_allowed_user(IN_LIST) is True
    assert is_allowed_user(OUT_LIST) is False
    assert is_allowed_user(None) is False


def test_admin_allowed_even_when_not_in_list(monkeypatch):
    """管理员默认放行，避免运营者把自己关在门外。"""
    _set_allowlist(monkeypatch, [IN_LIST], admins=[OUT_LIST])
    assert is_allowed_user(OUT_LIST) is True


# ---- 共用 filter：按更新的 from_user 判断 ----


def test_filter_allows_in_list(monkeypatch):
    _set_allowlist(monkeypatch, [IN_LIST])
    assert asyncio.run(allowed_users_filter(None, _fake_update(IN_LIST))) is True


def test_filter_denies_out_of_list(monkeypatch):
    _set_allowlist(monkeypatch, [IN_LIST])
    assert asyncio.run(allowed_users_filter(None, _fake_update(OUT_LIST))) is False


def test_filter_empty_list_allows_everyone(monkeypatch):
    _set_allowlist(monkeypatch, [])
    assert asyncio.run(allowed_users_filter(None, _fake_update(OUT_LIST))) is True
    assert asyncio.run(allowed_users_filter(None, _fake_update(None))) is True


def test_filter_admin_allowed_when_not_in_list(monkeypatch):
    _set_allowlist(monkeypatch, [IN_LIST], admins=[OUT_LIST])
    assert asyncio.run(allowed_users_filter(None, _fake_update(OUT_LIST))) is True


def test_filter_no_from_user_denied(monkeypatch):
    _set_allowlist(monkeypatch, [IN_LIST])
    assert asyncio.run(allowed_users_filter(None, _fake_update(None))) is False


# ---- 访客路径 guest.py：共用同一判断 ----


def _fake_guest_message(user_id):
    return SimpleNamespace(
        guest_query_id="123",
        from_user=SimpleNamespace(id=user_id) if user_id is not None else None,
        text="hello",
        caption=None,
        entities=None,
        caption_entities=None,
        reply_to_message=None,
    )


def test_guest_denies_out_of_list_without_touching_db(monkeypatch):
    """名单外访客直接忽略，且在查库之前就返回（get_session 不应被调用）。"""
    import plugins.parse.guest as guest

    _set_allowlist(monkeypatch, [IN_LIST])
    monkeypatch.setattr(
        guest,
        "get_session",
        AsyncMock(side_effect=AssertionError("白名单拦截前不应查库")),
    )
    asyncio.run(
        guest.call_guest_parse(
            SimpleNamespace(me=SimpleNamespace(username="testbot")),
            _fake_guest_message(OUT_LIST),
        )
    )


def test_guest_no_from_user_ignored_without_allowlist(monkeypatch):
    """未配置白名单时无 from_user 不被白名单拦截，但 guest 需用户
    身份读语言与设置，仍应安静忽略且不查库、不崩溃。"""
    import plugins.parse.guest as guest

    _set_allowlist(monkeypatch, [])
    monkeypatch.setattr(
        guest,
        "get_session",
        AsyncMock(side_effect=AssertionError("无 from_user 不应查库")),
    )
    asyncio.run(
        guest.call_guest_parse(
            SimpleNamespace(me=SimpleNamespace(username="testbot")),
            _fake_guest_message(None),
        )
    )


@pytest.mark.parametrize("users", [[IN_LIST], []])
def test_guest_allows_in_list_and_without_allowlist(monkeypatch, users):
    """名单内访客、以及未配置白名单时，均进入后续流程（假服务隔离）。"""
    import plugins.parse.guest as guest
    from repo.settings import SettingsConfig

    _set_allowlist(monkeypatch, users)

    class _FakeSession:
        async def __aenter__(self):
            return SimpleNamespace()

        async def __aexit__(self, *exc):
            return False

    class _FakeUserService:
        def __init__(self, session):
            pass

        async def get_lang(self, user_id):
            return "zh-hans"

    class _FakeSettingsService:
        def __init__(self, session):
            pass

        async def get_config_by_user(self, user_id):
            return SettingsConfig()

    class _FakeParseService:
        def __init__(self):
            self.parser = SimpleNamespace(get_platform=lambda q: None)

        def get_platform_or_none(self, url):
            return self.parser.get_platform(url)

    monkeypatch.setattr(guest, "get_session", lambda: _FakeSession())
    monkeypatch.setattr(guest, "UserService", _FakeUserService)
    monkeypatch.setattr(guest, "SettingsService", _FakeSettingsService)
    monkeypatch.setattr(guest, "ParseService", _FakeParseService)
    # 无有效链接且未 @bot：应安静返回，不抛错
    asyncio.run(
        guest.call_guest_parse(
            SimpleNamespace(me=SimpleNamespace(username="testbot")),
            _fake_guest_message(IN_LIST),
        )
    )


# ---- 结构护栏：插件层不再直接引用 ALLOWED_PARSE_USERS ----


def test_no_plugin_references_allowlist_directly():
    """收拢后白名单判断只允许出现在 core/；插件层只用统一入口。"""
    root = Path(__file__).resolve().parent.parent
    offenders = []
    for path in list((root / "plugins").rglob("*.py")) + [root / "bot.py"]:
        if "ALLOWED_PARSE_USERS" in path.read_text(encoding="utf-8"):
            offenders.append(str(path.relative_to(root)))
    assert offenders == []


# ---- 管理员统一入口：队列控制命令只认 admin ----

ADMIN_ID = 555
WHITELISTED_NON_ADMIN = 111


def _set_admins(monkeypatch, users):
    monkeypatch.setattr(auth, "ADMIN_IDS", list(users))


def test_admin_in_list_allowed(monkeypatch):
    _set_admins(monkeypatch, [ADMIN_ID])
    assert is_admin(ADMIN_ID) is True


def test_admin_whitelisted_non_admin_denied(monkeypatch):
    """白名单内但非 admin 的用户不是管理员。"""
    _set_admins(monkeypatch, [ADMIN_ID])
    assert is_admin(WHITELISTED_NON_ADMIN) is False


def test_admin_out_of_list_denied(monkeypatch):
    _set_admins(monkeypatch, [ADMIN_ID])
    assert is_admin(999) is False


def test_admin_no_from_user_denied(monkeypatch):
    _set_admins(monkeypatch, [ADMIN_ID])
    assert is_admin(None) is False


def test_admin_empty_list_denies_everyone(monkeypatch):
    """admin_ids 为空时无人可用。"""
    _set_admins(monkeypatch, [])
    assert is_admin(ADMIN_ID) is False
    assert is_admin(WHITELISTED_NON_ADMIN) is False


def test_admin_filter_allows_admin(monkeypatch):
    _set_admins(monkeypatch, [ADMIN_ID])
    assert asyncio.run(admin_filter(None, _fake_update(ADMIN_ID))) is True


def test_admin_filter_denies_whitelisted_non_admin(monkeypatch):
    _set_admins(monkeypatch, [ADMIN_ID])
    assert asyncio.run(admin_filter(None, _fake_update(WHITELISTED_NON_ADMIN))) is False


def test_admin_filter_no_from_user_denied(monkeypatch):
    _set_admins(monkeypatch, [ADMIN_ID])
    assert asyncio.run(admin_filter(None, _fake_update(None))) is False


def test_queue_control_uses_admin_filter():
    """结构护栏：全局队列控制在 /admin 面板，回调走 admin_filter；
    parse handlers 不再有全局队列指令。"""
    root = Path(__file__).resolve().parent.parent
    admin_text = (root / "plugins" / "admin" / "handlers.py").read_text(encoding="utf-8")
    idx = admin_text.index("async def admin_callback")
    decorator = admin_text[max(0, idx - 200):idx]
    assert "admin_filter" in decorator
    parse_text = (root / "plugins" / "parse" / "handlers.py").read_text(encoding="utf-8")
    for cmd in ('"gpause"', '"gresume"', '"gstop"', '"status"'):
        assert cmd not in parse_text


# ---- 配置解析：缺失/空值 = 未配置白名单 ----


def _bot_settings(monkeypatch, **kwargs):
    from core.config import BotSettings

    monkeypatch.delenv("ALLOWED_USERS", raising=False)
    kwargs.setdefault("bot_token", "123:abc")
    kwargs.setdefault("api_id", "12345")
    kwargs.setdefault("api_hash", "hash")
    return BotSettings(_env_file=None, **kwargs)  # type: ignore[call-arg]


def test_allowed_users_missing_or_empty_is_unconfigured(monkeypatch):
    assert _bot_settings(monkeypatch).allowed_users == []
    assert _bot_settings(monkeypatch, allowed_users="").allowed_users == []
    assert _bot_settings(monkeypatch, allowed_users=[]).allowed_users == []


def test_allowed_users_parsed_and_deduped(monkeypatch):
    assert _bot_settings(monkeypatch, allowed_users="111, 222,111").allowed_users == [111, 222]
