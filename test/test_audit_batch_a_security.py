# 安全审查批次 A（2026-12-23）：鉴权、平台 host 路由、日志泄漏、
# 平台配置导入、回调畸形、inline is_personal、配置校验。
import asyncio
import os
import stat
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

import plugins.admin.handlers as admin_handlers
import plugins.lang as lang_plugin
import plugins.parse.guest as guest_plugin
import plugins.parse.inline as inline_plugin
import plugins.settings.handlers as cfg_handlers
from core.config import SUPPORTED_LANGUAGES, BotSettings, WatchdogSettings
from core.platform_config import PlatformConfigError, PlatformsConfig
from i18n import LANG_MAP
from log import formatter, logger, redact_text, redact_url
from parsers.fork_bilibili import ForkBiliAPI
from parsers.fork_xhs import ForkXhsParser
from parsers.hub import ForkParseHub, host_allowed
from plugins.settings.models import CfgAction, CfgCQData, CfgScopeCode, CfgTargetOption, SettingsViewModel
from plugins.settings.render_legacy import build_cfg_markup
from repo.settings import SettingsConfig
from services import ParseService, UserSettingsTarget
from utils.helpers import mask_secret

ROOT = Path(__file__).resolve().parents[1]


# ---- 1/2. 回调与 chosen inline 白名单 -------------------------------------


def test_cfg_lang_chosen_callbacks_have_allowlist_filter() -> None:
    cfg_src = (ROOT / "plugins/settings/handlers.py").read_text(encoding="utf-8")
    lang_src = (ROOT / "plugins/lang.py").read_text(encoding="utf-8")
    inline_src = (ROOT / "plugins/parse/inline.py").read_text(encoding="utf-8")
    assert 'filters.regex(r"^cfg") & allowed_users_filter' in cfg_src
    assert 'filters.regex(r"^lang") & allowed_users_filter' in lang_src
    assert "@Client.on_chosen_inline_result(allowed_users_filter)" in inline_src


def test_legacy_target_markup_carries_user_id() -> None:
    target = UserSettingsTarget(telegram_user_id=4242)
    vm = SettingsViewModel(
        config=SettingsConfig(),
        target=None,
        allowed_fields=frozenset(),
        target_label=None,
        target_options=(CfgTargetOption("个人配置", CfgScopeCode.USER, target),),
    )
    markup = build_cfg_markup(cast(Any, lambda s: s), vm)
    data = CfgCQData.parse(markup.inline_keyboard[0][0].callback_data)
    assert data.user_id == 4242
    assert data.scope is CfgScopeCode.USER


def test_guest_without_from_user_rejected() -> None:
    msg = SimpleNamespace(guest_query_id="1", from_user=None)
    # 无 from_user 直接忽略，不进 DB/解析（此前转 0 绕过 None 拒绝）。
    assert asyncio.run(guest_plugin.call_guest_parse(cast(Any, None), cast(Any, msg))) is None


# ---- 3. 平台 host 白名单路由 ----------------------------------------------

LEGIT_URLS = [
    ("xhs", "https://www.xiaohongshu.com/explore/abc?xsec_token=SECRET"),
    ("xhs", "https://xhslink.com/o/abc"),
    ("xhs", "https://www.rednote.com/discovery/item/abc"),
    ("bilibili", "BV1xx4111117"),
    ("bilibili", "https://b23.tv/Dd3Ee4F"),
    ("bilibili", "https://bili2233.cn/abc"),
    ("bilibili", "https://www.bilibili.com/video/BV1xx4111117"),
    ("bilibili", "https://m.bilibili.com/video/BV1xx4111117"),
    ("bilibili", "https://www.bilibili.tv/en/play/1/2"),
    ("douyin", "https://v.douyin.com/AbCdEf/"),
    ("douyin", "https://www.douyin.com/video/123"),
    ("douyin", "https://www.iesdouyin.com/share/video/123/"),
    ("pixiv", "https://www.pixiv.net/artworks/123"),
    ("twitter", "https://x.com/a/status/1"),
    ("youtube", "https://youtu.be/abc"),
    ("youtube", "https://m.youtube.com/watch?v=abc"),
    ("weixin", "https://mp.weixin.qq.com/s/abc"),
    ("weixin_channels", "https://weixin.qq.com/sph/abc123"),
    ("weibo", "https://m.weibo.cn/detail/123"),
    ("instagram", "https://www.instagram.com/p/abc/"),
    ("threads", "https://www.threads.com/@a/post/abc"),
    ("tieba", "https://tieba.baidu.com/p/123"),
    ("zhihu", "https://zhuanlan.zhihu.com/p/123"),
    ("bangumi", "https://bgm.tv/blog/123"),
    ("coolapk", "https://www.coolapk.com/feed/123"),
    ("douban", "https://douc.cc/abc"),
    ("tiktok", "https://vt.tiktok.com/abc/"),
    ("toutiao", "https://www.toutiao.com/article/123"),
    ("medium", "https://author.medium.com/title-1234abcd"),
    ("facebook", "https://www.facebook.com/watch?v=123"),
    ("jandan", "https://jandan.net/t/123"),
    ("kuaishou", "https://v.kuaishou.com/abc"),
    ("pipix", "https://h5.pipix.com/s/abc"),
    ("xiaoheihe", "https://www.xiaoheihe.cn/app/bbs/link/123"),
    ("zuiyou", "https://s.izuiyou.com/s/abc"),
    ("snapchat", "https://www.snapchat.com/@a/abc123"),
    ("xhs", "www.xiaohongshu.com/explore/abc"),
    ("douyin", "v.douyin.com/AbCdEf/"),
]

SPOOF_URLS = [
    "https://attacker.com/xiaohongshu.com/explore/abc",
    "https://evilxiaohongshu.com/explore/abc",
    "https://1.2.3.4/xiaohongshu.com/explore/abc",
    "https://attacker.com/?u=xiaohongshu.com/explore/abc",
    "https://attacker.com/#xiaohongshu.com/explore/abc",
    "https://www.xiaohongshu.com@attacker.com/explore/abc",
    "https://evildouyin.com/video/123",
    "https://evilx.com/a/status/1",
    "https://notyoutube.com/watch?v=abc",
    "https://attacker.com/b23.tv/abc",
    "https://b23.tv.evil.com/abc",
    "https://www.bilibili.com.evil.com/video/BV1xx4111117",
    "https://mp.weixin.qq.com.evil.com/s/abc",
    "https://www.pixiv.net.evil.com/artworks/123",
    "https://xtieba.baidu.com/p/123",
    "https://www.xiaohongshu.com:8443/explore/abc",
    "ftp://www.xiaohongshu.com/explore/abc",
]


@pytest.mark.parametrize(("platform_id", "url"), LEGIT_URLS)
def test_legit_platform_urls_still_route(platform_id: str, url: str) -> None:
    platform = ParseService().get_platform_or_none(url)
    assert platform is not None and platform.id == platform_id


@pytest.mark.parametrize("url", SPOOF_URLS)
def test_spoofed_host_urls_do_not_route(url: str) -> None:
    assert ParseService().get_platform_or_none(url) is None


def test_redirect_to_foreign_host_rejected_before_cookie(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_raw(self: Any, url: str, **kwargs: Any) -> str:
        return "https://attacker.com/explore/abc"

    async def fake_parse(self: Any, url: str) -> Any:
        raise AssertionError("cookie 注入/解析不应发生")

    monkeypatch.setattr(ForkXhsParser, "get_raw_url", fake_raw)
    monkeypatch.setattr(ForkXhsParser, "parse", fake_parse)

    async def no_short(parser_cls: Any, url: str, proxy: Any, cookie: Any = None) -> None:
        return None

    monkeypatch.setattr("parsers.hub._resolve_short_link", no_short)
    with pytest.raises(Exception, match="重定向到不支持的主机"):
        asyncio.run(ForkParseHub().parse("https://xhslink.com/o/abc", cookie="a=b"))
    with pytest.raises(Exception, match="重定向到不支持的主机"):
        asyncio.run(ForkParseHub().get_raw_url("https://xhslink.com/o/abc"))


def test_redirect_to_legit_host_injects_cookie(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    async def fake_raw(self: Any, url: str, **kwargs: Any) -> str:
        return "https://www.xiaohongshu.com/explore/abc"

    async def fake_parse(self: Any, url: str) -> str:
        seen["url"] = url
        seen["cookie"] = self.cookie.get_value()
        return "ok"

    monkeypatch.setattr(ForkXhsParser, "get_raw_url", fake_raw)
    monkeypatch.setattr(ForkXhsParser, "parse", fake_parse)
    async def no_short(parser_cls: Any, url: str, proxy: Any, cookie: Any = None) -> None:
        return None

    monkeypatch.setattr("parsers.hub._resolve_short_link", no_short)
    result = asyncio.run(ForkParseHub().parse("https://xhslink.com/o/abc", cookie="a=b"))
    assert result == "ok"
    assert seen == {"url": "https://www.xiaohongshu.com/explore/abc", "cookie": {"a": "b"}}


def test_host_allowed_unknown_platform_fails_closed() -> None:
    assert not host_allowed("no_such_platform", "https://www.xiaohongshu.com/explore/abc")


# ---- 4. B站探活不带 cookie -------------------------------------------------


def test_bili_probe_sends_no_cookies(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[dict[str, Any]] = []

    class FakeResp:
        status_code = 206
        headers = {"Content-Range": "bytes 0-0/9073844"}

        async def __aenter__(self) -> "FakeResp":
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

    class FakeClient:
        def stream(self, method: str, url: str, **kwargs: Any) -> FakeResp:
            calls.append({"method": method, "url": url, **kwargs})
            return FakeResp()

    api = ForkBiliAPI()
    monkeypatch.setattr(api, "_get_client", lambda: FakeClient())
    size = asyncio.run(api.probe_stream_size("https://cdn.example.com/v.m4s?sign=abc"))
    assert size == 9073844  # 假响应仍能探到大小
    assert "cookies" not in calls[0]
    assert calls[0]["headers"]["Range"] == "bytes=0-0"


# ---- 5. 日志脱敏 ------------------------------------------------------------


@pytest.mark.parametrize(
    "url",
    [
        "https://user:pass@host.com/a?sig=1&code=2&PHPSESSID=x&SESSDATA=y&api_hash=z#frag-secret",
        "socks5://user:pass@127.0.0.1:40000",
        "https://www.xiaohongshu.com/explore/abc?xsec_token=SECRET&xsec_source=pc_feed",
    ],
)
def test_redact_url_strips_userinfo_fragment_and_sensitive_params(url: str) -> None:
    redacted = redact_url(url)
    for secret in ("pass", "frag-secret", "SECRET", "sig=1", "code=2", "PHPSESSID=x", "SESSDATA=y", "api_hash=z"):
        assert secret not in redacted


def test_redact_text_cookie_header_and_kv() -> None:
    text = "Cookie: SESSDATA=abc123; PHPSESSID=xyz api_hash=deadbeef proxy=socks5://u:p@h:1080"
    redacted = redact_text(text)
    for secret in ("abc123", "xyz", "deadbeef", "u:p@"):
        assert secret not in redacted


def test_exception_traceback_redacted_in_log_output() -> None:
    # A4: traceback 末行异常信息里的签名 URL/cookie 不能明文进日志
    lines: list[str] = []
    sink_id = logger.add(lines.append, format=formatter, level="ERROR")
    try:
        try:
            raise RuntimeError("GET https://cdn.example.com/v.mp4?sign=SECRET1 Cookie: SESSDATA=SECRET2")
        except RuntimeError:
            logger.exception("下载失败")
    finally:
        logger.remove(sink_id)
    out = "".join(lines)
    assert "RuntimeError" in out
    assert "SECRET1" not in out
    assert "SECRET2" not in out


def test_mask_secret_short_values_fully_masked() -> None:
    assert mask_secret("ab") == "******"
    assert mask_secret("abcdefgh") == "******"
    masked = mask_secret("abcdefghijklmnop")
    assert "abcdefghijklmnop" not in masked
    assert masked.startswith("a") and masked.endswith("p")


def test_bot_token_and_api_hash_are_secret() -> None:
    settings = BotSettings(
        _env_file=None,  # type: ignore[call-arg]
        bot_token="123456:SECRETTOKEN",
        api_id="12345",
        api_hash="SECRETAPIHASH",
    )
    assert "SECRETTOKEN" not in repr(settings)
    assert "SECRETAPIHASH" not in repr(settings)
    assert settings.bot_session_name == "bot_123456"
    assert settings.bot_token.get_secret_value() == "123456:SECRETTOKEN"


# ---- 6. 平台配置导入 --------------------------------------------------------


@pytest.mark.parametrize(
    "data",
    [
        {"platfroms": {"xhs": {"cookies": ["a=b"]}}},  # 拼写错误不再静默丢弃
        {"platforms": ["xhs"]},
        {"platforms": "xhs"},
        {"platforms": {"xhs": "not-a-dict"}},
        {"platforms": {"xhs": {"parser_proxies": ["ftp://u:secret@h"]}}},
        {"default_downloader_proxies": ["gopher://h"]},
    ],
)
def test_platform_config_import_rejects_bad_data(data: dict[str, Any]) -> None:
    with pytest.raises(PlatformConfigError) as excinfo:
        PlatformsConfig.from_data(data)
    assert "secret" not in str(excinfo.value)


def test_platform_config_error_does_not_leak_cookie() -> None:
    with pytest.raises(PlatformConfigError) as excinfo:
        PlatformsConfig.from_data({"platforms": {"xhs": {"cookies": [12345]}}})
    assert "12345" not in str(excinfo.value)
    with pytest.raises(PlatformConfigError) as excinfo:
        PlatformsConfig.parse_text("platforms:\n  xhs:\n    cookies: [secret-cookie-value\n")
    assert "secret-cookie-value" not in str(excinfo.value)


def test_platform_config_pixiv_allowed() -> None:
    cfg = PlatformsConfig.from_data({"platforms": {"pixiv": {"cookies": ["PHPSESSID=abc"]}}})
    assert cfg.roll_cookie("pixiv") is not None


def test_platform_config_save_preserves_mode(tmp_path: Path) -> None:
    cfg = PlatformsConfig.from_data({"platforms": {"xhs": {"cookies": ["a=b"]}}})
    existing = tmp_path / "platform_config.yaml"
    existing.write_text("old", encoding="utf-8")
    os.chmod(existing, 0o600)
    cfg.save(existing)
    assert stat.S_IMODE(existing.stat().st_mode) == 0o600
    assert "a=b" in existing.read_text(encoding="utf-8")

    fresh = tmp_path / "fresh.yaml"
    cfg.save(fresh)
    assert stat.S_IMODE(fresh.stat().st_mode) == 0o600
    assert not (tmp_path / "fresh.yaml.tmp").exists()


# ---- 7. 回调畸形 / 非法值 ---------------------------------------------------


def _fake_session_cm() -> Any:
    @asynccontextmanager
    async def cm() -> Any:
        yield object()

    return cm


class _FakeUserService:
    set_calls: list[tuple[int, str]] = []

    def __init__(self, session: Any) -> None:
        pass

    async def get_lang(self, user_id: int) -> str:
        return "zh-hans"

    async def set_lang(self, user_id: int, lang: str) -> Any:
        type(self).set_calls.append((user_id, lang))
        return SimpleNamespace(language_code=lang)


def _fake_cq(data: str, user_id: int = 111) -> Any:
    return SimpleNamespace(
        data=data,
        from_user=SimpleNamespace(id=user_id),
        message=SimpleNamespace(
            rich_message=None,
            chat=SimpleNamespace(id=100, type="private"),
            id=5,
            reply_to_message=None,
        ),
        answer=AsyncMock(),
    )


def test_cfg_callback_malformed_data_answers_alert(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cfg_handlers, "get_session", _fake_session_cm())
    monkeypatch.setattr(cfg_handlers, "UserService", _FakeUserService)
    for data in ("cfg", "cfg|z|v", "cfg|m|bogus|u||notint", "cfgx|m|preview|u"):
        cq = _fake_cq(data)
        asyncio.run(cfg_handlers.cfg_callback(cast(Any, None), cq))
        cq.answer.assert_awaited()
        assert cq.answer.await_args.kwargs.get("show_alert") is True


def test_cfg_callback_invalid_mode_and_platform_not_saved(monkeypatch: pytest.MonkeyPatch) -> None:
    patches: list[dict[str, Any]] = []

    class FakeSettings:
        def __init__(self, session: Any) -> None:
            pass

        async def get_config(self, target: Any) -> SettingsConfig:
            return SettingsConfig()

        async def patch_config(self, target: Any, **kwargs: Any) -> SettingsConfig:
            patches.append(kwargs)
            return SettingsConfig()

    monkeypatch.setattr(cfg_handlers, "get_session", _fake_session_cm())
    monkeypatch.setattr(cfg_handlers, "UserService", _FakeUserService)
    monkeypatch.setattr(cfg_handlers, "SettingsService", FakeSettings)
    for action, value in ((CfgAction.SET_MODE, "bogus"), (CfgAction.TOGGLE_PLATFORM, "bogus_platform")):
        data = CfgCQData(action=action, value=value, scope=CfgScopeCode.USER, user_id=111).unparse()
        cq = _fake_cq(data)
        asyncio.run(cfg_handlers.cfg_callback(cast(Any, None), cq))
        assert cq.answer.await_args.kwargs.get("show_alert") is True
    assert patches == []


def test_lang_callback_malformed_and_invalid_not_saved(monkeypatch: pytest.MonkeyPatch) -> None:
    _FakeUserService.set_calls = []
    monkeypatch.setattr(lang_plugin, "get_session", _fake_session_cm())
    monkeypatch.setattr(lang_plugin, "UserService", _FakeUserService)
    for data in ("lang", "lang|abc|en-us", "lang|111|xx-xx", "lang|999|en-us"):
        cq = _fake_cq(data)
        cq.message.edit = AsyncMock()
        asyncio.run(lang_plugin.selected_lang(cast(Any, None), cq))
    assert _FakeUserService.set_calls == []


def test_admin_callback_malformed_answers_alert(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_get_t(user_id: int) -> Any:
        return lambda s: s

    monkeypatch.setattr(admin_handlers, "_get_t", fake_get_t)
    for data in ("adm|open", "adm|mode|boguspid|p|direct", "adm|mode|xhs|z|direct",
                 "adm|mode|xhs|p|bogus", "adm|test|xhs|p|notint", "adm|sel|xhs"):
        cq = _fake_cq(data)
        asyncio.run(admin_handlers.admin_callback(cast(Any, None), cq))
        cq.answer.assert_awaited()
        assert cq.answer.await_args.kwargs.get("show_alert") is True


# ---- 8. inline is_personal / 失败回包 --------------------------------------


def test_inline_parse_failure_answers_personal_error(monkeypatch: pytest.MonkeyPatch) -> None:
    class BoomService:
        async def get_raw_url(self, query: str) -> str:
            raise RuntimeError("boom https://www.xiaohongshu.com/explore/a?xsec_token=SECRET")

    monkeypatch.setattr(inline_plugin, "ParseService", BoomService)
    answers: list[dict[str, Any]] = []

    async def answer(**kwargs: Any) -> None:
        answers.append(kwargs)

    query = SimpleNamespace(query="https://xhslink.com/o/abc", from_user=SimpleNamespace(id=111), answer=answer)
    asyncio.run(inline_plugin.call_inline_parse(cast(Any, None), cast(Any, query)))
    assert len(answers) == 1
    assert answers[0]["is_personal"] is True
    assert "SECRET" not in answers[0]["results"][0].description


def test_inline_answers_are_personal_in_source() -> None:
    src = (ROOT / "plugins/parse/inline.py").read_text(encoding="utf-8")
    assert src.count(".answer(") == src.count("is_personal=True")


# ---- 9. 配置校验一致性 ------------------------------------------------------


def _settings(**kwargs: Any) -> BotSettings:
    kwargs.setdefault("bot_token", "123:abc")
    kwargs.setdefault("api_id", "12345")
    kwargs.setdefault("api_hash", "hash")
    return BotSettings(_env_file=None, **kwargs)  # type: ignore[call-arg]


def test_allowed_users_illegal_entry_errors_like_admin_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ALLOWED_USERS", raising=False)
    with pytest.raises(ValidationError):
        _settings(allowed_users="111,abc,222")
    with pytest.raises(ValidationError):
        _settings(admin_ids="111,abc")
    assert _settings(allowed_users="111,222,111").allowed_users == [111, 222]


def test_language_and_api_id_validation() -> None:
    with pytest.raises(ValidationError):
        _settings(language="xx-xx")
    with pytest.raises(ValidationError):
        _settings(api_id="not-digits")
    with pytest.raises(ValidationError):
        _settings(api_id="")
    assert _settings(api_id=" 12345 ").api_id == "12345"
    assert SUPPORTED_LANGUAGES == frozenset(LANG_MAP)


def test_watchdog_env_preset_and_grace_floor(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WD_EXIT_FLAG", "true")
    monkeypatch.setenv("WD_RECONNECT_GRACE_SECONDS", "30")
    ws = WatchdogSettings()
    assert ws.exit_flag is False  # 预置不生效，运行时赋值才算
    ws.exit_flag = True
    assert ws.exit_flag is True
    monkeypatch.setenv("WD_RECONNECT_GRACE_SECONDS", "-5")
    with pytest.raises(ValidationError):
        WatchdogSettings()
    monkeypatch.setenv("WD_RECONNECT_GRACE_SECONDS", "0")
    with pytest.raises(ValidationError):
        WatchdogSettings()


def test_unwrap_xhs_login_redirect():
    from parsers.hub import _unwrap_login_redirect

    u = ("https://www.rednote.com/website-login/error?redirectPath="
         "http%3A%2F%2Fwww.rednote.com%2Fexplore%2Fabc%3Fxsec_token%3Dxyz")
    assert _unwrap_login_redirect(u) == "http://www.rednote.com/explore/abc?xsec_token=xyz"
    assert _unwrap_login_redirect("https://www.xiaohongshu.com/explore/abc") == \
        "https://www.xiaohongshu.com/explore/abc"
