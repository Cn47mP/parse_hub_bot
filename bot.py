import asyncio
import shutil
import sys
from functools import partial
from typing import Any

import pillow_heif
from pyrogram import Client
from pyrogram.errors import RPCError
from pyrogram.handlers import ConnectHandler, DisconnectHandler
from pyrogram.types import BotCommand, BotCommandScopeChat

from core import bs, on_connect, on_disconnect, ws
from core.config import PROJECT_ROOT
from db.engine import close_db
from db.init import init_db
from i18n import ISO639_MAP
from log import logger, setup_logging
from plugins.admin.alert import send_cookie_alert
from plugins.helpers import ADMIN_COMMANDS, COMMANDS
from plugins.parse.queue import parse_queue
from services import cookie_health, parse_cache, persistent_cache
from utils.event_loop import setup_optimized_event_loop
from utils.telegram_network import dc_address, with_ipv6_fallback

pillow_heif.register_heif_opener()

setup_logging(debug=bs.debug)
if bs.debug:
    logger.enable("parsehub")

# B 站/抖音/微博的 parsehub 缺陷修正(buvid 指纹、实况照片清晰度、非媒体卡片容忍):
# 能在项目流程里修的已搬进 services.ParseService(入口清洗分享文案、
# 返回后修正实况照片 ext); 必须在上游 parse 内部生效的留在 fork 解析器子类,
# 由 ParseService 经 parsers.hub.ForkParseHub 优先选用。fork 优先:
# 这些都是对上游 bug 的修复, 冲突时以修好的行为为准, 不再以运行时
# monkey-patch 形式存在。
setup_optimized_event_loop()


def _plugin_include() -> list[str]:
    """plugins 模块清单（相对 plugins 包的点分名）。

    kurigram 的 root 扫描是相对 cwd 的 Path.rglob，任意 cwd 启动会
    静默找不到插件；改 include 列表 + 项目根入 sys.path 后与 cwd
    无关（批次 F）。__init__.py 均为空，不列。
    """
    if str(PROJECT_ROOT) not in sys.path:
        sys.path.insert(0, str(PROJECT_ROOT))
    root = PROJECT_ROOT / "plugins"
    return sorted(
        ".".join(path.relative_to(root).with_suffix("").parts)
        for path in root.rglob("*.py")
        if path.name != "__init__.py"
    )


class Bot(Client):
    def __init__(self) -> None:
        self.cfg = bs

        super().__init__(
            self.cfg.bot_session_name,
            api_id=self.cfg.api_id,
            api_hash=self.cfg.api_hash.get_secret_value(),
            bot_token=self.cfg.bot_token.get_secret_value(),
            plugins={"root": "plugins", "include": _plugin_include()},
            # kurigram 默认 1 = 上传全局串行，相册/实况并行上传会被压回串行；
            # 4 路并发传输（单文件内部分片本就并行，收益在多文件/多作品）。
            max_concurrent_transmissions=4,
            proxy=self.cfg.bot_proxy,
            # 未配置时先按 IPv4 构造，连不上再切 IPv6（见 _start_client）
            ipv6=bool(self.cfg.bot_ipv6),
            workdir=self.cfg.sessions_path,
        )

    async def _start_client(self, *args: Any, **kwargs: Any) -> None:
        """连接 Telegram：配置填了地址族按配置，没填 IPv4 优先真连。

        IPv4 连接失败才切 IPv6 重连一次，不做额外探测请求。配了代理
        时不回退，地址族由代理出口决定，保持 IPv4 形态。
        """
        if self.cfg.bot_ipv6 is not None or self.cfg.bot_proxy:
            self.ipv6 = bool(self.cfg.bot_ipv6)
            await super().start(*args, **kwargs)
            return

        async def attempt(ipv6: bool) -> None:
            self.ipv6 = ipv6
            await self._align_session_address()
            try:
                await super(Bot, self).start(*args, **kwargs)
            except (OSError, TimeoutError):
                if ipv6:
                    raise
                logger.warning("Telegram IPv4 连接失败，切换 IPv6 重连")
                await self._reset_failed_connection()
                raise

        await with_ipv6_fallback(attempt)

    async def _reset_failed_connection(self) -> None:
        """清掉失败连接的残留状态，让切地址族后的重连从干净状态开始。"""
        if getattr(self, "is_connected", False) and not getattr(
            self, "is_initialized", False
        ):
            try:
                await self.disconnect()
            except Exception:
                logger.exception("失败连接清理时断开也失败")
        self.session = None
        self.is_connected = False

    async def _align_session_address(self) -> None:
        """session 里存的 DC 地址与目标地址族不一致时先换好。

        kurigram 启动先按 session 存的地址连接，地址族对齐（set_dc）
        在连上之后才做；存的是不通的那个地址族时第一步就失败，
        所以要在连接前把存的地址换成同 DC 的目标地址族地址。
        """
        if getattr(self.storage, "in_memory", False):
            return
        await self.storage.open()
        try:
            address = await self.storage.server_address()
            dc_id = await self.storage.dc_id()
            if not address or dc_id is None:
                return
            if (":" in address) == self.ipv6:
                return
            target = dc_address(dc_id, self.ipv6)
            if target is None:
                return
            await self.storage.server_address(target)
            await self.storage.port(443)
            logger.info(f"session DC{dc_id} 地址已对齐为 {target}")
        finally:
            await self.storage.close()

    async def _close_client(self) -> None:
        """按连接状态关 client：未 initialized 时 super().stop() 必抛
        ConnectionError 并掩盖原错（kurigram 语义，批次 F 核实）。"""
        if getattr(self, "is_initialized", False):
            await super().stop()
        elif getattr(self, "is_connected", False):
            await super().disconnect()

    async def start(self, *args: Any, **kwargs: Any) -> "Bot":
        ws.exit_flag = False
        from core.watchdog import reset_watchdog_state

        reset_watchdog_state()
        self.init_watchdog()
        queue_started = False
        connected = False
        try:
            if self.cfg.allowed_users:
                logger.info(f"白名单已启用: {len(self.cfg.allowed_users)} 人（管理员默认放行）")
            else:
                from core.config import allowed_users_empty_line_configured

                if allowed_users_empty_line_configured():
                    logger.warning(
                        "⚠️ ALLOWED_USERS 行生效但为空：白名单未启用、所有人可用。"
                        "要启用请填 ID，要关闭请注释该行。"
                    )
                else:
                    logger.info("未配置白名单: 不限制用户")
            logger.info("初始化数据库...")
            await init_db()
            logger.success("数据库初始化完成")
            await parse_queue.start()
            queue_started = True

            # 启动时清空缓存：旧 file_id 缓存会导致同链接直接发旧产物，
            # 绕过新代码的转码/过滤逻辑。清空后首次请求必重新解析。
            cleared_db = await persistent_cache.clear_all()
            await parse_cache.clear()
            logger.info(f"启动时清空缓存: persistent={cleared_db} 条, parse_cache 已清空")

            # 启动时清残留下载目录: 上一次进程被硬杀会留下未清理的 downloads
            if self.cfg.download_dir.exists() and not self.cfg.debug_skip_cleanup:
                shutil.rmtree(self.cfg.download_dir, ignore_errors=True)
                logger.info("启动时已清理残留 downloads 目录")

            parse_cache.start_cleanup()
            cookie_health.set_notifier(partial(send_cookie_alert, self))
            await self._start_client(*args, **kwargs)
            connected = True
        except BaseException:
            # 部分启动失败回收已启动的部件，不留队列/DB 悬挂（批次 F）
            if connected:
                try:
                    await self._close_client()
                except Exception:
                    logger.exception("启动失败后断开连接也失败")
            if queue_started:
                try:
                    await parse_queue.stop()
                except Exception:
                    logger.exception("启动失败后停队列也失败")
            try:
                await close_db()
            except Exception:
                logger.exception("启动失败后关 DB 也失败")
            raise
        # 连接建立后恢复上次进程未跑完的队列任务（需拉取原始消息）。
        await parse_queue.recover(self)
        # 菜单设置失败不拖垮已连接的 bot
        for step in (self.set_menu, self.set_admin_menu):
            try:
                await step()
            except Exception:
                logger.exception(f"{step.__name__} 失败，跳过")
        return self

    async def stop(self, *args: Any, **kwargs: Any) -> Client:
        ws.exit_flag = True
        # 每步 best-effort：一步抛错不跳过后续清理（批次 F）
        for step in (
            lambda: parse_queue.stop(),
            lambda: self._close_client(),
            close_db,
        ):
            try:
                await step()
            except Exception:
                logger.exception("stop 步骤失败，继续清理")
        if self.cfg.download_dir.exists() and not self.cfg.debug_skip_cleanup:
            shutil.rmtree(self.cfg.download_dir, ignore_errors=True)
        return self

    def init_watchdog(self) -> None:
        if getattr(self, "_watchdog_registered", False):
            return
        self._watchdog_registered = True
        self.add_handler(ConnectHandler(on_connect))
        self.add_handler(DisconnectHandler(on_disconnect))

    async def set_menu(self) -> None:
        # 逐语言精确比对命令名+描述：命令改名、某语言翻译更新都能
        # 检测到（旧判断只看默认语言条数+描述子串，改名测不出）
        for iso639, bcp47 in ISO639_MAP.items():
            tc = {k: v[bcp47] for k, v in COMMANDS.items()}
            expected = list(tc.items())
            current = await self.get_bot_commands(language_code=iso639)
            if [(c.command, c.description) for c in current] == expected:
                continue
            await self.set_bot_commands(
                [BotCommand(command=k, description=v) for k, v in tc.items()],
                language_code=iso639,
            )
            logger.debug(f"{iso639 or '默认'} 菜单已设置: {tc}")
            await asyncio.sleep(0.5)

    async def set_admin_menu(self) -> None:
        """管理员的命令菜单额外带上管理命令"""
        lang = self.cfg.language
        commands = [BotCommand(command=k, description=v[lang]) for k, v in {**COMMANDS, **ADMIN_COMMANDS}.items()]
        expected = [(c.command, c.description) for c in commands]
        for uid in self.cfg.admin_ids:
            scope = BotCommandScopeChat(chat_id=uid)
            try:
                current = await self.get_bot_commands(scope=scope)
                if [(c.command, c.description) for c in current] == expected:
                    continue
                await self.set_bot_commands(commands, scope=scope)
                logger.debug(f"管理员 {uid} 菜单已设置")
            except RPCError as e:
                logger.warning(f"设置管理员 {uid} 菜单失败: {e}")


if __name__ == "__main__":
    bot = Bot()
    bot.run()
