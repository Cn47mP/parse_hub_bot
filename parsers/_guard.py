"""parsehub 版本守卫。

parsers/ 里的三个平台解析器是项目永久自有的正式实现，不是等上游
修好就删的临时补丁——用户已明确上游不可能修这些问题，就在项目里修。
但它们仍然建立在 parsehub 2.4.11 的内部结构之上（provider API 的
形态、BaseParser 的行为），上游一旦改版就可能悄悄失效，所以这里在
fork 模块导入时钉死版本：版本不是 2.4.11 就直接报错，强制人工复核
上游改动对 fork 解析器的影响，而不是悄悄跑下去。

注意：这里不再检查“上游是不是修好了对应缺陷”。上游不会修了，
“修好就删 fork 逻辑”这个前提已经不存在；版本变化时的报错只是
提醒检查 fork 解析器要不要跟着改，绝不是提醒删 fork 逻辑。
"""

from __future__ import annotations

import importlib.metadata

from log import logger

logger = logger.bind(name="ParsehubGuard")

PINNED_PARSEHUB_VERSION = "2.4.11"


def check_parsehub_version() -> str:
    """确认 parsehub 仍是 fork 解析器所针对的版本，否则 loud fail。

    报错只代表“要人工复核上游改版对 fork 解析器的影响”，不代表
    fork 逻辑可以删——fork 修的是上游的 bug，冲突时永远以 fork 为准。
    """
    version = importlib.metadata.version("parsehub")
    if version != PINNED_PARSEHUB_VERSION:
        raise RuntimeError(
            f"parsehub 版本已变为 {version}，项目自有的平台解析器（parsers/fork_*.py）是针对 "
            f"{PINNED_PARSEHUB_VERSION} 写的：请复核上游改动对 fork 解析器的影响，"
            "确认无误后更新 PINNED_PARSEHUB_VERSION 再启动。"
            "注意：不要因为上游改了就删 fork 逻辑，fork 的行为是修好的标准行为。"
        )
    return version
