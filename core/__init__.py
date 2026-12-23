"""core 包入口：PEP 562 按名懒转发（批次 F）。

原先 import core 即连带加载 auth/config/platform_config/watchdog
全部子模块（含 BotSettings 实例化与平台配置读盘）。改按名转发后，
只用某个名字的模块不再连带加载其余子模块。注意 auth 本身仍依赖
config，bs 的模块级实例化并未消失——真延迟需改各顶层求值点，
属独立一批，不在此冒充解决。
"""

from importlib import import_module
from typing import Any

_EXPORTS = {
    "bs": "core.config",
    "ws": "core.config",
    "ALLOWED_PARSE_USERS": "core.config",
    "PROJECT_ROOT": "core.config",
    "is_allowed_user": "core.auth",
    "allowed_users_filter": "core.auth",
    "is_admin": "core.auth",
    "admin_filter": "core.auth",
    "pl_cfg": "core.platform_config",
    "PlatformsConfig": "core.platform_config",
    "PlatformConfigError": "core.platform_config",
    "PLATFORM_CONFIG_FILE": "core.platform_config",
    "on_connect": "core.watchdog",
    "on_disconnect": "core.watchdog",
}

__all__ = sorted(_EXPORTS)


def __getattr__(name: str) -> Any:
    module_name = _EXPORTS.get(name)
    if module_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(import_module(module_name), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(_EXPORTS))
