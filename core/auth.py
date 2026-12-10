"""白名单统一鉴权入口（重构步骤 5）+ 管理员统一入口。

此前白名单检查散在 9 处：8 处用 ``filters.user(ALLOWED_PARSE_USERS)``、
guest.py 一处手写 ``if ALLOWED_PARSE_USERS and ...``。现在所有入口共用
``is_allowed_user()`` / ``allowed_users_filter``，判断只写在这里。

队列控制命令（/pause、/resume、/stopqueue、/queuestatus）是管理操作，
不走白名单，改走这里的 ``is_admin()`` / ``admin_filter``：只有
``core/config.py`` 的 ``admin_ids``（.env 的 ``ADMIN_IDS``）内的用户可用。
``admin_ids`` 为空时无人可用，没有 OVERRIDE 兜底。

语义与 ``core/config.py`` 的注释一致：

- 名单非空：只有名单内的用户放行；
- 名单为空且未开启 ``ALLOWED_USERS_OVERRIDE``：无人可用（需显式配置）；
- 名单为空且 ``ALLOWED_USERS_OVERRIDE=true``：不限制，全部放行。

收拢前两处行为与上述文档语义并不一致，统一入口按文档语义实现：

- guest.py 用 ``if ALLOWED_PARSE_USERS and ...``，空名单时直接跳过检查，
  等于默认空名单 = 不限制，与“默认空名单 = 无人可用”相反，是个口子；
- 其余 8 处 ``filters.user([])`` 在空名单时一律拒绝（Pyrogram 的
  ``filters.user`` 对空集合恒返回 False），即使开了 OVERRIDE 也不放行，
  即 ``ALLOWED_USERS_OVERRIDE`` 开关此前在这些入口实际没生效。

``core/config.py`` 的字段与环境变量名不改；名单内容仍只来自 .env 的
``ALLOWED_USERS``，``ALLOWED_PARSE_USERS`` 仍保留导出以兼容旧导入。
"""

import os

from pyrogram import filters

from core.config import ALLOWED_PARSE_USERS, bs

_OVERRIDE_TRUE_VALUES = ("1", "true", "yes", "on")

# 管理员名单快照（.env 的 ADMIN_IDS），与 ALLOWED_PARSE_USERS 同一模式：
# 启动时从配置快照而来，测试可用 monkeypatch.setattr(core.auth, "ADMIN_IDS", [...]) 替换。
ADMIN_IDS: list[int] = list(bs.admin_ids)


def is_override_enabled() -> bool:
    """``ALLOWED_USERS_OVERRIDE`` 是否开启：开启时空名单 = 不限制。"""
    return os.environ.get("ALLOWED_USERS_OVERRIDE", "").strip().lower() in _OVERRIDE_TRUE_VALUES


def is_allowed_user(user_id: int | None) -> bool:
    """统一的白名单判断，所有入口共用。

    ``user_id`` 为 ``None``（无 ``from_user`` 的更新）一律拒绝。
    名单取模块级 ``ALLOWED_PARSE_USERS``（启动时从配置快照而来），
    测试可用 ``monkeypatch.setattr(core.auth, "ALLOWED_PARSE_USERS", [...])`` 替换。
    """
    if user_id is None:
        return False
    if ALLOWED_PARSE_USERS:
        return user_id in ALLOWED_PARSE_USERS
    return is_override_enabled()


async def _allowed_users_filter(_filter: filters.Filter, _client: object, update: object) -> bool:
    """供 Pyrogram 装饰器使用的共用 filter：按更新的 ``from_user`` 判断。"""
    from_user = getattr(update, "from_user", None)
    user_id = from_user.id if from_user is not None else None
    return is_allowed_user(user_id)


allowed_users_filter = filters.create(_allowed_users_filter, name="AllowedParseUsers")


def is_admin(user_id: int | None) -> bool:
    """统一的管理员判断，队列控制等管理操作共用。

    ``user_id`` 为 ``None``（无 ``from_user`` 的更新）一律拒绝。
    ``admin_ids`` 为空时无人可用——管理入口没有 OVERRIDE 兜底，
    必须显式在 .env 配好 ADMIN_IDS。
    """
    if user_id is None:
        return False
    return user_id in ADMIN_IDS


async def _admin_filter(_filter: filters.Filter, _client: object, update: object) -> bool:
    """供 Pyrogram 装饰器使用的共用 filter：按更新的 ``from_user`` 判断是否为管理员。"""
    from_user = getattr(update, "from_user", None)
    user_id = from_user.id if from_user is not None else None
    return is_admin(user_id)


admin_filter = filters.create(_admin_filter, name="AdminUsers")
