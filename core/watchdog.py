import asyncio
import os
import time

from pyrogram import Client
from pyrogram.session import Session

from core.config import ws
from log import logger

logger = logger.bind(name="Watchdog")
STOP_TIMEOUT = 30
# logger.complete() 也要封顶：日志 sink 卡死时不能把退出流程吊住，
# 进程不退出容器就不会重启（批次 D #19）。
LOG_COMPLETE_TIMEOUT = 5.0
_grace_task: asyncio.Task[None] | None = None
_disconnected_at: float | None = None
# 退出阶段标记：一旦决定退出（grace 超时或主动 stop），连接回调
# 不再干预——尤其 on_connect 不能把正在 cli.stop() 的 grace 任务
# 取消掉、on_disconnect 不能再排新的 grace（批次 D #19）。
_stopping = False


def _clear_grace_task(task: asyncio.Task[None]) -> None:
    """grace 任务收尾时清引用，但只清自己：旧任务的 done 回调/
    finally 迟到时不能把新一轮断线的 grace 引用抹掉。"""
    global _grace_task
    if _grace_task is task:
        _grace_task = None


async def on_connect(_: Client, session: Session) -> None:
    """Bot 连接成功回调函数"""

    if session.is_media:
        return
    if _stopping or ws.exit_flag:
        # 退出阶段的重连回调不干预：不取消正在 stop 的 grace 任务，
        # 也不改断线计时（进程马上退出/正在主动停止）。
        return

    global _disconnected_at, _grace_task
    if _grace_task is not None:
        if not _grace_task.done():
            _grace_task.cancel()
        _grace_task = None

    if _disconnected_at is None:
        logger.success("Bot 开始运行...")
    else:
        disconnected_seconds = time.monotonic() - _disconnected_at
        logger.success(f"Bot 已重新连接, 断开 {disconnected_seconds:.1f} 秒")
        _disconnected_at = None


async def on_disconnect(cli: Client, session: Session) -> None:
    """Bot 断开连接回调函数"""

    global _disconnected_at, _grace_task, _stopping
    if session.is_media:
        return
    if _stopping:
        # 已在退出阶段（grace 超时 stop 中 / 主动 stop 已处理）：
        # 不取消 stop 任务、不再排 grace。
        return

    if ws.exit_flag:
        _stopping = True
        if _grace_task is not None and _grace_task is not asyncio.current_task():
            if not _grace_task.done():
                _grace_task.cancel()
            _grace_task = None
        logger.info("Bot 已结束运行")
        return

    if _grace_task is not None and not _grace_task.done():
        return
    _grace_task = None  # 已结束的旧引用清掉，允许新一轮断线排 grace

    if _disconnected_at is None:
        _disconnected_at = time.monotonic()
    logger.warning(f"Bot 已断开连接, 等待自动重连 (最多 {ws.reconnect_grace_seconds} 秒)")
    _grace_task = asyncio.create_task(_exit_if_not_reconnected(cli))
    _grace_task.add_done_callback(_clear_grace_task)


async def _exit_if_not_reconnected(cli: Client) -> None:
    """等待主连接恢复, 超时后结束进程"""
    global _stopping
    current = asyncio.current_task()
    try:
        await asyncio.sleep(ws.reconnect_grace_seconds)
        # stop 前复查：sleep 期间已重连（_disconnected_at 被清）或
        # 已进入主动退出时放弃退出，不能把刚恢复的连接掐掉。
        if _disconnected_at is None:
            logger.info("Bot 已在宽限期内重连，放弃退出")
            return
        if ws.exit_flag:
            logger.info("Bot 正在主动退出，watchdog 不再干预")
            return
        _stopping = True
        logger.error(
            f"Bot 断开超过 {ws.reconnect_grace_seconds} 秒仍未恢复, 结束进程等待容器重启"
        )
        try:
            await asyncio.wait_for(cli.stop(), STOP_TIMEOUT)
        except Exception as e:
            logger.exception(e)
        try:
            await asyncio.wait_for(logger.complete(), timeout=LOG_COMPLETE_TIMEOUT)
        except Exception as e:
            # 日志收尾失败/超时都不能阻止退出
            try:
                logger.warning(f"logger.complete 未完成，继续退出: {e}")
            except Exception:
                pass
        # 回调任务里抛 SystemExit 不一定能结束进程, 直接非零退出交给容器重启
        os._exit(1)
    finally:
        if current is not None:
            _clear_grace_task(current)


def reset_watchdog_state() -> None:
    """进程内重启复位（C28）：bot.start 调用。"""
    global _stopping, _disconnected_at
    _stopping = False
    _disconnected_at = None
