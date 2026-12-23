import asyncio
from dataclasses import dataclass
from typing import Any, Literal, Unpack

from sqlalchemy.ext.asyncio import AsyncSession

from db.models.settings import SettingsScope
from repo.settings import ConfigPatch, SettingsConfig, SettingsRepo
from repo.settings.repo import SettingsTarget, _hydrate_config_patch_safe
from repo.settings.schema import MergeStrategy, get_config_metadata
from services.chat import ChatService
from services.forum_topic import ForumTopicService
from services.user import UserService


@dataclass(frozen=True, slots=True, kw_only=True)
class UserSettingsTarget:
    scope: Literal[SettingsScope.USER] = SettingsScope.USER
    telegram_user_id: int


@dataclass(frozen=True, slots=True, kw_only=True)
class GroupSettingsTarget:
    scope: Literal[SettingsScope.GROUP] = SettingsScope.GROUP
    telegram_chat_id: int


@dataclass(frozen=True, slots=True, kw_only=True)
class GroupMemberSettingsTarget:
    scope: Literal[SettingsScope.GROUP_MEMBER] = SettingsScope.GROUP_MEMBER
    telegram_user_id: int
    telegram_chat_id: int


@dataclass(frozen=True, slots=True, kw_only=True)
class ForumTopicSettingsTarget:
    scope: Literal[SettingsScope.FORUM_TOPIC] = SettingsScope.FORUM_TOPIC
    telegram_chat_id: int
    telegram_thread_id: int


@dataclass(frozen=True, slots=True, kw_only=True)
class ForumTopicMemberSettingsTarget:
    scope: Literal[SettingsScope.FORUM_TOPIC_MEMBER] = SettingsScope.FORUM_TOPIC_MEMBER
    telegram_user_id: int
    telegram_chat_id: int
    telegram_thread_id: int


@dataclass(frozen=True, slots=True, kw_only=True)
class ChannelSettingsTarget:
    scope: Literal[SettingsScope.CHANNEL] = SettingsScope.CHANNEL
    telegram_chat_id: int


type AnySettingsTarget = (
    UserSettingsTarget
    | GroupSettingsTarget
    | GroupMemberSettingsTarget
    | ForumTopicSettingsTarget
    | ForumTopicMemberSettingsTarget
    | ChannelSettingsTarget
)


class SettingsService:
    def __init__(self, session: AsyncSession) -> None:
        self.user = UserService(session)
        self.chat = ChatService(session)
        self.forum_topic = ForumTopicService(session)
        self.settings = SettingsRepo(session)

    async def get_config(self, target: AnySettingsTarget) -> SettingsConfig:
        # 读路径不建行：user/chat/topic 不存在即该 scope 无配置，
        # 用默认即可；非白名单用户发链接不再污染 DB（批次 F）。
        chain = await self._resolve_config_chain(target, create=False)

        scoped_patches = [
            (settings_target.scope, await self.settings.get_raw_config(settings_target)) for settings_target in chain
        ]

        merged_patch = _merge_config_patches(scoped_patches)
        return _hydrate_config_patch_safe(merged_patch)

    async def get_config_by_user(self, telegram_user_id: int) -> SettingsConfig:
        return await self.get_config(UserSettingsTarget(telegram_user_id=telegram_user_id))

    async def patch_config(self, target: AnySettingsTarget, **kwargs: Unpack[ConfigPatch]) -> SettingsConfig:
        self._validate_config_patch(target, kwargs)
        return await self.settings.patch_config(await self._resolve(target), **kwargs)

    # toggle 是「读有效值→取反→写目标 scope」两步：同一 target 的
    # toggle 串行化（单进程 bot，进程内锁足够），双击/两管理员同改
    # 不再读到同一旧值丢一次翻转（批次 F）。
    _toggle_locks: dict[str, asyncio.Lock] = {}

    @classmethod
    def _toggle_lock(cls, target: AnySettingsTarget) -> asyncio.Lock:
        key = repr(target)
        lock = cls._toggle_locks.get(key)
        if lock is None:
            if len(cls._toggle_locks) > 10000:
                cls._toggle_locks = {k: v for k, v in cls._toggle_locks.items() if v.locked()}
            lock = cls._toggle_locks[key] = asyncio.Lock()
        return lock

    async def toggle_bool(self, target: AnySettingsTarget, field: str) -> SettingsConfig:
        async with self._toggle_lock(target):
            config = await self.get_config(target)
            return await self.patch_config(target, **{field: not getattr(config, field)})

    async def toggle_platform(self, target: AnySettingsTarget, platform_id: str) -> SettingsConfig:
        async with self._toggle_lock(target):
            config = await self.get_config(target)
            disabled = list(config.disabled_platforms)
            if platform_id in disabled:
                disabled.remove(platform_id)
            else:
                disabled.append(platform_id)
            return await self.patch_config(target, disabled_platforms=disabled)

    @staticmethod
    def _validate_config_patch(target: AnySettingsTarget, config_patch: ConfigPatch) -> None:
        for field_name in config_patch:
            metadata = get_config_metadata(field_name)
            if target.scope not in metadata.scopes:
                raise ValueError(f"配置字段 {field_name} 不支持写入 {target.scope.value} 范围")

    async def _resolve(self, target: AnySettingsTarget) -> SettingsTarget:
        """解析为 DB 层目标: 即配置链的首个(最具体)目标, 与 _resolve_config_chain 共用同一份分发。"""
        return (await self._resolve_config_chain(target))[0]

    async def _resolve_config_chain(
        self, target: AnySettingsTarget, *, create: bool = True
    ) -> list[SettingsTarget]:
        """解析配置链。create=True（写路径）ensure 建行；create=False
        （读路径）只查已有行，缺哪层跳哪层，不写库。"""
        async def user_id(tg_id: int) -> int | None:
            if create:
                return (await self.user.ensure(tg_id)).id
            user = await self.user.get(tg_id)
            return user.id if user else None

        async def chat_id(tg_id: int, *, channel: bool = False) -> int | None:
            if create:
                chat = (
                    await self.chat.ensure_channel(tg_id)
                    if channel
                    else await self.chat.ensure_group(tg_id)
                )
                return chat.id
            chat = await self.chat.get(tg_id)
            return chat.id if chat else None

        async def topic_id(tg_chat_id: int, thread_id: int) -> int | None:
            if create:
                return (await self.forum_topic.ensure(tg_chat_id, thread_id)).id
            topic = await self.forum_topic.get(tg_chat_id, thread_id)
            return topic.id if topic else None

        match target:
            case UserSettingsTarget(telegram_user_id=telegram_user_id):
                uid = await user_id(telegram_user_id)
                return [SettingsTarget.user(user_id=uid)] if uid is not None else []

            case GroupSettingsTarget(telegram_chat_id=telegram_chat_id):
                cid = await chat_id(telegram_chat_id)
                return [SettingsTarget.group(chat_id=cid)] if cid is not None else []

            case GroupMemberSettingsTarget(telegram_chat_id=telegram_chat_id, telegram_user_id=telegram_user_id):
                cid = await chat_id(telegram_chat_id)
                uid = await user_id(telegram_user_id)
                chain = []
                if cid is not None and uid is not None:
                    chain.append(SettingsTarget.group_member(chat_id=cid, user_id=uid))
                if cid is not None:
                    chain.append(SettingsTarget.group(chat_id=cid))
                if uid is not None:
                    chain.append(SettingsTarget.user(user_id=uid))
                return chain

            case ForumTopicSettingsTarget(telegram_chat_id=telegram_chat_id, telegram_thread_id=telegram_thread_id):
                cid = await chat_id(telegram_chat_id)
                tid = await topic_id(telegram_chat_id, telegram_thread_id)
                chain = []
                if tid is not None:
                    chain.append(SettingsTarget.forum_topic(forum_topic_id=tid))
                if cid is not None:
                    chain.append(SettingsTarget.group(chat_id=cid))
                return chain

            case ForumTopicMemberSettingsTarget(
                telegram_chat_id=telegram_chat_id,
                telegram_thread_id=telegram_thread_id,
                telegram_user_id=telegram_user_id,
            ):
                cid = await chat_id(telegram_chat_id)
                tid = await topic_id(telegram_chat_id, telegram_thread_id)
                uid = await user_id(telegram_user_id)
                chain = []
                if tid is not None and uid is not None:
                    chain.append(SettingsTarget.forum_topic_member(forum_topic_id=tid, user_id=uid))
                if tid is not None:
                    chain.append(SettingsTarget.forum_topic(forum_topic_id=tid))
                if cid is not None and uid is not None:
                    chain.append(SettingsTarget.group_member(chat_id=cid, user_id=uid))
                if cid is not None:
                    chain.append(SettingsTarget.group(chat_id=cid))
                if uid is not None:
                    chain.append(SettingsTarget.user(user_id=uid))
                return chain

            case ChannelSettingsTarget(telegram_chat_id=telegram_chat_id):
                cid = await chat_id(telegram_chat_id, channel=True)
                return [SettingsTarget.channel(chat_id=cid)] if cid is not None else []


def _merge_config_patches(scoped_patches: list[tuple[SettingsScope, dict[str, Any]]]) -> dict[str, Any]:
    merged: dict[str, Any] = {}

    for field_name in SettingsConfig.model_fields:
        metadata = get_config_metadata(field_name)

        values = [
            value
            for scope, patch in scoped_patches
            if scope in metadata.scopes and field_name in patch
            for value in [patch[field_name]]
        ]

        if not values:
            continue

        match metadata.merge_strategy:
            case MergeStrategy.UNION:
                result = []
                for value in values:
                    for item in value:
                        if item not in result:
                            result.append(item)
                merged[field_name] = result

            case MergeStrategy.POLICY | MergeStrategy.PREFERENCE | MergeStrategy.STRICT:
                merged[field_name] = values[0]

    return merged
