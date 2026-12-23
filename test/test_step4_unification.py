"""步骤 4 收拢测试: settings / cache / render 的单一来源。

只锁定收拢本身（字段集一致、helper 身份、委托关系、rich 提取行为），
不测业务逻辑；业务行为由原有测试覆盖。
"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from db.models.settings import SettingsScope
from plugins.parse.cache import cache_media_from_message, cache_media_from_rich_message
from plugins.settings import render as cfg_render
from plugins.settings import render_legacy as cfg_render_legacy
from plugins.settings.models import PARSE_MODE_COMMANDS
from plugins.settings.target import get_allowed_fields
from repo.settings import ConfigPatch as RepoConfigPatch
from repo.settings import ParseMode, SettingsConfig
from repo.settings.schema import ConfigPatch as SchemaConfigPatch
from repo.settings.schema import (
    fields_for_scope,
    get_config_metadata,
)
from services import settings as settings_service_module
from services.cache import CacheMediaType
from services.settings import ConfigPatch as ServiceConfigPatch
from services.settings import (
    GroupSettingsTarget,
    SettingsService,
    UserSettingsTarget,
)


def test_config_patch_field_set_matches_schema() -> None:
    """ConfigPatch 的字段集必须与 SettingsConfig 完全一致（单一来源的护栏）。"""
    assert set(SchemaConfigPatch.__annotations__) == set(SettingsConfig.model_fields)
    assert ServiceConfigPatch is SchemaConfigPatch
    assert RepoConfigPatch is SchemaConfigPatch


def test_config_metadata_single_source() -> None:
    assert get_config_metadata("default_mode").scopes == frozenset(SettingsScope)
    assert get_config_metadata("enable_inline_raw_url").scopes == frozenset([SettingsScope.USER])
    assert get_config_metadata("disabled_platforms").merge_strategy.name == "POLICY"
    with pytest.raises(KeyError):
        get_config_metadata("不存在的字段")


def test_fields_for_scope() -> None:
    user_fields = fields_for_scope(SettingsScope.USER)
    assert "enable_inline_raw_url" in user_fields
    assert "custom_content" in user_fields
    group_fields = fields_for_scope(SettingsScope.GROUP)
    assert "enable_inline_raw_url" not in group_fields
    assert "disabled_platforms" in group_fields
    assert "custom_content" not in group_fields
    member_fields = fields_for_scope(SettingsScope.GROUP_MEMBER)
    assert "disabled_platforms" not in member_fields
    assert "default_mode" in member_fields


def test_get_allowed_fields_is_thin_layer() -> None:
    assert get_allowed_fields(SettingsScope.USER) == fields_for_scope(SettingsScope.USER)
    assert get_allowed_fields(SettingsScope.GROUP) == fields_for_scope(SettingsScope.GROUP)


def test_validate_config_patch_uses_schema_metadata() -> None:
    # GROUP 不能写仅 USER 的字段；USER 可以。
    with pytest.raises(ValueError):
        SettingsService._validate_config_patch(
            GroupSettingsTarget(telegram_chat_id=1), {"enable_inline_raw_url": True}
        )
    SettingsService._validate_config_patch(
        UserSettingsTarget(telegram_user_id=1), {"enable_inline_raw_url": True}
    )


def test_resolve_delegates_to_config_chain() -> None:
    """_resolve == _resolve_config_chain 的首个目标，不再另写一份 6 分支分发。"""
    from repo.settings.repo import SettingsTarget

    async def _run() -> None:
        svc = SettingsService.__new__(SettingsService)
        chain = [SettingsTarget.user(user_id=7), SettingsTarget.group(chat_id=3)]
        svc._resolve_config_chain = AsyncMock(return_value=chain)
        assert await svc._resolve(UserSettingsTarget(telegram_user_id=1)) == chain[0]
        svc._resolve_config_chain.assert_awaited_once()

    asyncio.run(_run())


def test_render_helpers_single_source() -> None:
    """render_legacy 的两个 helper 与 render.py 是同一对象，不是两份定义。"""
    assert cfg_render_legacy.cfg_page_label is cfg_render.cfg_page_label
    assert cfg_render_legacy.reply_bool_style is cfg_render.reply_bool_style
    assert PARSE_MODE_COMMANDS == {
        ParseMode.PREVIEW: "/jx",
        ParseMode.RAW: "/raw",
        ParseMode.ZIP: "/zip",
    }


def _video_ns(*, file_id: str, cover_file_id: str | None = None) -> SimpleNamespace:
    thumbs = [SimpleNamespace(file_id=cover_file_id)] if cover_file_id else []
    return SimpleNamespace(
        file_id=file_id, thumbs=thumbs, video_cover=None, width=1920, height=1080, duration=12.5
    )


def test_cache_media_from_rich_message_reuses_message_extraction() -> None:
    """rich 提取复用 cache_media_from_message：封面取 thumbs[0]、音频块入缓存（批次 C #6）、嵌套块递归。"""
    photo_block = SimpleNamespace(photo=SimpleNamespace(file_id="p1"))
    video_block = SimpleNamespace(video=_video_ns(file_id="v1", cover_file_id="c1"))
    audio_block = SimpleNamespace(audio=SimpleNamespace(file_id="a1"))
    nested = SimpleNamespace(
        blocks=[
            SimpleNamespace(animation=SimpleNamespace(file_id="an1")),
            SimpleNamespace(document=SimpleNamespace(file_id="d1")),
        ]
    )
    msg = SimpleNamespace(
        rich_message=SimpleNamespace(blocks=[photo_block, video_block, audio_block, nested])
    )
    media = cache_media_from_rich_message(msg)
    assert [(m.type, m.file_id) for m in media] == [
        (CacheMediaType.PHOTO, "p1"),
        (CacheMediaType.VIDEO, "v1"),
        (CacheMediaType.AUDIO, "a1"),
        (CacheMediaType.ANIMATION, "an1"),
        (CacheMediaType.DOCUMENT, "d1"),
    ]
    assert media[1].cover_file_id == "c1"
    assert media[1].width == 1920
    assert media[1].duration == 12


def test_cache_media_from_message_audio_switch() -> None:
    """普通 Message 默认收音频；显式 include_audio=False 时不收（rich 路径用）。"""
    msg = SimpleNamespace(audio=SimpleNamespace(file_id="a1"))
    assert cache_media_from_message(msg).type == CacheMediaType.AUDIO
    assert cache_media_from_message(msg, include_audio=False) is None


def test_no_duplicate_hydrate_in_services_settings() -> None:
    """services.settings 不再自带 _hydrate_config，统一用 repo 的 _hydrate_config_patch。"""
    assert not hasattr(settings_service_module, "_hydrate_config")
    assert not hasattr(settings_service_module, "_get_config_metadata")
    from repo.settings.repo import _hydrate_config_patch

    assert _hydrate_config_patch({}) == SettingsConfig()
