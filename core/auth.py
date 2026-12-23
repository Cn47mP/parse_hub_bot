"""白名单统一鉴权入口 + 管理员统一入口。

所有解析相关入口共用 ``is_allowed_user()`` / ``allowed_users_filter``，
判断只写在这里。队列控制命令分两套：会话级 /p /r /s 走白名单（各自会话
各自的权限）；全局 /gp /gr /gs /qs 是管理操作，走 ``is_admin()`` /
``admin_filter``：只有 ``core/config.py`` 的 ``admin_ids``
（.env 的 ``ADMIN_IDS``）内的用户可用。

白名单语义：

- 没有生效的 ``ALLOWED_USERS`` 配置行（注释掉或不存在），即没有
  配置白名单，不作限制，全部放行；
- 配置行生效且填有 ID，白名单成立，仅名单内用户放行，
  ``ADMIN_IDS`` 内的管理员默认放行；
- 关闭白名单就是注释或删除该行，不设启用开关。

名单内容仍只来自 .env 的 ``ALLOWED_USERS``，
``ALLOWED_PARSE_USERS`` 仍保留导出以兼容旧导入。
"""


from pyrogram import filters

from core.config import ALLOWED_PARSE_USERS, bs

# 管理员名单快照（.env 的 ADMIN_IDS），与 ALLOWED_PARSE_USERS 同一模式：
# 启动时从配置快照而来，测试可用 monkeypatch.setattr(core.auth, "ADMIN_IDS", [...]) 替换。
ADMIN_IDS: list[int] = list(bs.admin_ids)


def is_allowed_user(user_id: int | None) -> bool:
    """统一的白名单判断，所有入口共用。

    名单为空表示没有配置白名单，不作限制（包括无 ``from_user``
    的更新，如频道自动转发）。名单非空时仅名单内用户与管理员
    放行；无 ``from_user`` 的更新拒绝。名单取模块级
    ``ALLOWED_PARSE_USERS``（启动时从配置快照而来），测试可用
    ``monkeypatch.setattr(core.auth, "ALLOWED_PARSE_USERS", [...])`` 替换。
    """
    if not ALLOWED_PARSE_USERS:
        return True
    if user_id is None:
        return False
    return user_id in ALLOWED_PARSE_USERS or user_id in ADMIN_IDS


async def _allowed_users_filter(_filter: filters.Filter, _client: object, update: object) -> bool:
    """供 Pyrogram 装饰器使用的共用 filter：按更新的 ``from_user`` 判断。"""
    from_user = getattr(update, "from_user", None)
    user_id = from_user.id if from_user is not None else None
    return is_allowed_user(user_id)


allowed_users_filter = filters.create(_allowed_users_filter, name="AllowedParseUsers")


def is_admin(user_id: int | None) -> bool:
    """统一的管理员判断，队列控制等管理操作共用。

    ``user_id`` 为 ``None``（无 ``from_user`` 的更新）一律拒绝。
    ``admin_ids`` 为空时无人可用，管理入口必须显式在 .env
    配好 ADMIN_IDS。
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
