from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from sqlalchemy import delete, select, update
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from core import bs
from db import get_session
from db.models.message_batch import ParseMessageBatchDone
from db.models.queue import ParseQueueDone, ParseQueuePending
from log import logger
from plugins.parse.context import ParseRequest

logger = logger.bind(name="ParseQueue")

# 失败自动重试：下载 stall/网络类失败别真掐死，退避重入队。
# attempt 记已重试次数，失败且 attempt < MAX_AUTO_RETRIES 时按
# RETRY_DELAYS[attempt] 秒后重跑；成功或超次才删 pending 行、结算消息。
# 例外：永久性解析失败（风控/链接失效/内容不存在，见
# services.parser.is_permanent_failure）不自动重试——重试结果一样，
# 只会白等 21 分钟还加重风控（2026-12-21 用户要求）。
MAX_AUTO_RETRIES = 3
RETRY_DELAYS: tuple[float, ...] = (60, 300, 900)  # 1min / 5min / 15min

# 去重键：同一链接在不同聊天/模式/绕缓存下是不同任务，不能互相吞。
DedupeKey = tuple[int, int, str, bool, str]  # (user_id, chat_id, mode, bypass_cache, url)


def dedupe_key(req: ParseRequest) -> DedupeKey:
    return (parse_user_key(req), req.chat_id or 0, str(req.mode), bool(req.bypass_cache), req.url)


def _row_dedupe_key(row: ParseQueuePending) -> DedupeKey:
    return (int(row.user_id), int(row.chat_id), str(row.mode), bool(row.bypass_cache), row.url)


# 每次分享都会变的追踪参数：小红书 xsec_token 每次分享都不同，
# 不去掉的话同一笔记重新分享就认不出已完成、又重复发一遍。
_VOLATILE_PARAMS = frozenset({"xsec_token", "xsec_source"})


def normalize_done_url(url: str) -> str:
    """已完成判定用的 URL 归一化：只去掉易变追踪参数，其余原样。"""
    if "xsec_" not in url:
        return url
    parts = urlsplit(url)
    query = urlencode([(k, v) for k, v in parse_qsl(parts.query) if k not in _VOLATILE_PARAMS])
    return urlunsplit(parts._replace(query=query))


def _done_key(key: DedupeKey) -> DedupeKey:
    """done 集合专用键（URL 归一化）；pending/DB 行仍用原 URL 键。"""
    return (*key[:4], normalize_done_url(key[4]))


def message_batch_key(msg: object) -> str:
    """同一条原始消息的唯一键：chat_id:msg_id（跨进程重启稳定）。"""
    chat = getattr(msg, "chat", None)
    chat_id = getattr(chat, "id", None)
    msg_id = getattr(msg, "id", None)
    return f"{chat_id}:{msg_id}"


def parse_user_key(req: ParseRequest) -> int:
    """断点续跑去重的用户隔离键。

    优先发消息的用户；频道消息等无 from_user 时回退会话 ID；都没有则 0。
    Telegram user_id/chat_id 均为正整数，0 不与真实用户冲突。
    """
    from_user = getattr(req.msg, "from_user", None)
    uid = getattr(from_user, "id", None)
    if uid is not None:
        return int(uid)
    chat_id = req.chat_id
    return int(chat_id) if chat_id is not None else 0


class ParseQueue:
    """调度器 + 每请求一任务；处理并发由图片/视频分道信号量控制（§15.12）。

    每批 submit 独立统计，成功 URL 才参与断点续跑。
    """

    def __init__(self) -> None:
        self._queue: asyncio.Queue[ParseRequest] = asyncio.Queue()
        self._dispatcher: asyncio.Task[None] | None = None
        self._running: set[asyncio.Task[None]] = set()
        # 退避等待中的自动重试：dkey -> (延迟任务, 请求)
        self._retry_waiting: dict[DedupeKey, tuple[asyncio.Task[None], ParseRequest]] = {}
        self._resume_event = asyncio.Event()
        self._resume_event.set()
        self._started = False
        self._stopping = False
        # 断点续跑/排队去重键：(user_id, chat_id, mode, bypass_cache, url)
        self._done_urls: set[DedupeKey] = set()
        self._pending_urls: set[DedupeKey] = set()
        self._submit_lock = asyncio.Lock()
        self._batch_active = False
        self._batch_total = 0
        self._batch_done = 0
        self._batch_processed = 0
        # 消息级批次完成判定（进程内，按 chat_id:msg_id 归并）
        # msg_key -> 该消息内出现过的全部链接
        self._message_urls: dict[str, set[str]] = {}
        # msg_key -> 该消息内全部去重键（结算时判断是否还有任务排队）
        self._message_keys: dict[str, set[DedupeKey]] = {}
        # msg_key -> {url: 未结束的阶段任务数}
        self._message_stages: dict[str, dict[str, int]] = {}
        # 本进程内被登记过的消息（未登记的消息保持「单链接即时删除」旧行为）
        self._message_seen: set[str] = set()
        # msg_key -> 已确认成功的链接
        self._message_done: dict[str, set[str]] = {}
        # 已就删除做出最终判定的 (msg_key, url)
        self._message_decided: set[tuple[str, str]] = set()
        # msg_key -> 「已加入解析队列」提示消息，批次结算时一并删除
        self._notice_msgs: dict[str, object] = {}
        # 已结算的消息（提示消息可能在结算后才登记，如全跳过/缓存秒完成）
        self._message_settled: set[str] = set()
        # 本批有已完成链接被跳过的消息：原消息与队列提示
        # 都保留，用户要靠它们用 /jxjx 强制重解析（2026-12-23 用户指出）
        self._message_keep: set[str] = set()

    @property
    def worker_count(self) -> int:
        # 分道总并发（图片道 + 视频道），/queuestatus 展示用。
        return bs.image_lane_concurrency + bs.video_lane_concurrency

    @property
    def paused(self) -> bool:
        return not self._resume_event.is_set()

    @property
    def pending(self) -> int:
        return self._queue.qsize() + len(self._running) + len(self._retry_waiting)

    async def start(self) -> None:
        """启动 worker 池，并从数据库载入成功完成的 URL。"""
        if self._started:
            return
        await self._load_done_urls()
        self._stopping = False
        self._resume_event.set()
        from services.lanes import lanes

        lanes.init()
        self._dispatcher = asyncio.ensure_future(self._dispatch_loop())
        self._started = True
        logger.info(
            f"解析队列已启动: 图片道={bs.image_lane_concurrency}, 视频道={bs.video_lane_concurrency}, "
            f"历史已完成 {len(self._done_urls)} 条"
        )

    async def stop(self) -> None:
        """取消所有 worker，等待退出；未执行请求已落库，下次启动时恢复。"""
        if not self._started:
            return
        self._stopping = True
        self._resume_event.set()
        if self._dispatcher is not None:
            self._dispatcher.cancel()
        for task in list(self._running):
            task.cancel()
        for task, _req in list(self._retry_waiting.values()):
            task.cancel()
        await asyncio.gather(
            *([self._dispatcher] if self._dispatcher else []),
            *self._running,
            *(task for task, _req in list(self._retry_waiting.values())),
            return_exceptions=True,
        )
        self._retry_waiting.clear()
        self._dispatcher = None
        self._running.clear()
        self._started = False
        self._batch_active = False
        self._pending_urls.clear()
        self._message_urls.clear()
        self._message_keys.clear()
        self._message_stages.clear()
        self._message_seen.clear()
        self._message_done.clear()
        self._message_decided.clear()
        self._notice_msgs.clear()
        self._message_settled.clear()
        self._message_keep.clear()
        logger.info("解析队列已停止")

    async def submit(self, requests: list[ParseRequest]) -> int:
        """只入队、不创建任务；bypass_cache 强制重解析，返回实际入队数。

        已完成 URL 一律跳过（单条也跳：缓存重发就是重复发送，
        2026-12-21 用户要求）；想再看一遍用 /jxjx 强制重解析。
        多链接消息: 本批请求覆盖该消息内的全部链接; 若其中已有链接跳过(断点续跑/队列内重复),
        说明该链接早已完成, 一并计入消息批次, 使整条消息可以统一自动删除。
        """
        if not self._started:
            raise RuntimeError("解析队列尚未启动")
        # 先落库后入队需要 await，submit 全程加锁防并发交叉批次统计。
        async with self._submit_lock:
            return await self._submit_locked(requests)

    async def _submit_locked(self, requests: list[ParseRequest]) -> int:
        if self._batch_active:
            logger.info(f"上一解析批次尚有任务，结束其统计: 总数 {self._batch_total}, 已处理 {self._batch_processed}")
        self._batch_active = False
        self._batch_total = 0
        self._batch_done = 0
        self._batch_processed = 0

        skipped = 0
        skipped_dup = 0
        enqueued = 0
        enqueued_reqs: list[ParseRequest] = []
        # msg_key -> 无需在本批执行即视为已完成的链接
        msg_presettled: dict[str, list[str]] = {}
        # msg_key -> 本批有任务入队的消息；没有的（整条消息全部被跳过）稍后直接结算
        enqueued_keys: set[str] = set()
        first_req_by_key: dict[str, ParseRequest] = {}
        for req in requests:
            key = message_batch_key(req.msg)
            dkey = dedupe_key(req)
            if key:
                self._message_urls.setdefault(key, set()).add(req.url)
                self._message_keys.setdefault(key, set()).add(dkey)
                self._message_seen.add(key)
                first_req_by_key.setdefault(key, req)
            if not req.bypass_cache and _done_key(dkey) in self._done_urls:
                skipped += 1
                msg_presettled.setdefault(key, []).append(req.url)
                if key:
                    self._message_keep.add(key)
                continue
            # 队列内去重: 同一用户的同一 URL 已在待处理队列中(无论单条还是批量)一律不再入队。
            if dkey in self._pending_urls:
                # 排队中重复不保留：原任务本来就会送达，不需要 /jxjx
                skipped_dup += 1
                msg_presettled.setdefault(key, []).append(req.url)
                continue
            self._pending_urls.add(dkey)
            # 之前被跳过(断点续跑/队列内重复)的链接视为已完成，参与消息批次判定。
            presettled = msg_presettled.get(key)
            if key and presettled:
                self._message_done.setdefault(key, set()).update(presettled)
            if key:
                enqueued_keys.add(key)
            enqueued_reqs.append(req)
            enqueued += 1
        # 循环内只在“后面还有入队请求”时才并入已跳过的链接；排在最后一个入队请求
        # 之后的跳过链接会漏掉，_settle_message 会把它们算成失败（msg 8213 的
        # “失败数=2”就是这么来的）。循环结束后再统一并入，与顺序无关。
        for key, urls in msg_presettled.items():
            if key:
                self._message_done.setdefault(key, set()).update(urls)
        # 先落库再入队：任务被调度器取走前待处理行已存在，快速失败/清队列
        # 不会再出现「删行在前、插行在后」的任务复活；崩溃也不丢已告知入队的任务。
        await self._persist_pending(enqueued_reqs)
        for req in enqueued_reqs:
            self._register_message_stage(message_batch_key(req.msg), req.url)
            self._queue.put_nowait(req)
        self._batch_total = enqueued
        self._batch_active = enqueued > 0
        if enqueued:
            logger.info(
                f"解析批次开始: 新增 {enqueued} 条"
                + (f", 跳过已完成 {skipped} 条" if skipped else "")
                + (f", 跳过排队中重复 {skipped_dup} 条" if skipped_dup else "")
                + f", 当前待处理 {self.pending} 条"
            )
        elif skipped or skipped_dup:
            logger.info(
                f"解析批次为空: 跳过已完成 {skipped} 条, 跳过排队中重复 {skipped_dup} 条"
            )
        # 整条消息全部被跳过时没有任何任务会触发 _settle_message，原消息永远
        # 不会自动删除；这里直接结算一次（全部跳过即全部已完成，会删消息）。
        for key in msg_presettled:
            if key and key not in enqueued_keys:
                req0 = first_req_by_key.get(key)
                if req0 is not None:
                    await self._settle_message(req0, succeeded=True)
        return enqueued

    def _register_message_stage(self, msg_key: str, url: str) -> None:
        """登记一次待执行的链接阶段任务。

        一个链接可能被拆成多个阶段任务(handle_parse 内替换/再次入队)，每个阶段入队时 +1、
        结束时 -1；只有该消息的所有阶段任务都归零后才做批次判定。
        """
        if not msg_key:
            return
        self._message_seen.add(msg_key)
        stages = self._message_stages.setdefault(msg_key, {})
        stages[url] = stages.get(url, 0) + 1

    async def register_notice(self, msg: object, notice: object) -> None:
        """登记「已加入解析队列」提示消息，批次结算后删除。

        提示在 submit 返回后才发出，任务可能已先结算（全跳过/缓存
        秒完成），那种情况登记即删。
        """
        key = message_batch_key(msg)
        if not key or notice is None:
            return
        if key in self._message_keep:
            # 有跳过链接：提示保留给 /jxjx，不登记删除；结算后登记的
            # 在这里消费掉 keep 标记，结算前登记的等结算时再消费
            if key in self._message_settled:
                self._message_keep.discard(key)
            return
        if key in self._message_settled:
            await self._delete_notice_msg(notice)
            return
        self._notice_msgs[key] = notice

    @staticmethod
    async def _delete_notice_msg(notice: object) -> None:
        try:
            await notice.delete()  # type: ignore[attr-defined]
        except Exception as e:
            logger.warning(f"删除队列提示消息失败(忽略): error={e}")

    async def _settle_notice(self, key: str) -> None:
        self._message_settled.add(key)
        notice = self._notice_msgs.pop(key, None)
        if notice is not None and key not in self._message_keep:
            await self._delete_notice_msg(notice)

    async def _settle_message(self, req: ParseRequest, *, succeeded: bool) -> None:
        """按「原始消息」统计完成情况，全部阶段任务结束后统一判定一次。

        默认策略「全部成功才删除」：全部成功时只删除一次原始消息；
        有任一链接失败则保留原消息，便于用户重试。单链接消息行为与原来一致。
        """
        key = message_batch_key(req.msg)
        if not key:
            return
        path = (key, req.url)
        stages = self._message_stages.get(key)
        if stages:
            left = stages.get(req.url, 0) - 1
            if left > 0:
                stages[req.url] = left
                if succeeded:
                    self._message_done.setdefault(key, set()).add(req.url)
                if req.delete_share_url_msg:
                    logger.info(
                        f"分享链接消息删除推迟到该链接全部任务结束: "
                        f"chat_id={req.chat_id}, msg_id={req.msg.id}, 剩余阶段={left}"
                    )
                return
            stages.pop(req.url, None)
            if not stages:
                self._message_stages.pop(key, None)
        if succeeded:
            self._message_done.setdefault(key, set()).add(req.url)
        if key not in self._message_seen:
            # 本队列未登记的消息：保持旧行为，单链接成功即删除。
            if succeeded:
                await self._delete_share_message(req, log_extra=", 链接数=1")
            await self._settle_notice(key)
            return
        if path in self._message_decided:
            self._message_done.pop(key, None)
            return
        done = self._message_done.get(key, set())
        if self._message_stages.get(key) or (self._message_keys.get(key, set()) & self._pending_urls):
            # 该消息仍有阶段任务排队或执行中，等最后一个结束时再判定。
            return
        urls = done | self._message_urls.pop(key, set())
        self._message_keys.pop(key, None)
        self._message_seen.discard(key)
        if not urls <= done:
            logger.info(
                f"多链接消息存在失败链接, 保留原消息: "
                f"chat_id={req.chat_id}, msg_id={req.msg.id}, 失败数={len(urls - done)}"
            )
            self._message_done.pop(key, None)
            await self._settle_notice(key)
            return
        if key in self._message_keep:
            logger.info(
                f"消息含跳过链接, 保留原消息与队列提示供 /jxjx: "
                f"chat_id={req.chat_id}, msg_id={req.msg.id}"
            )
        elif req.delete_share_url_msg and await self._delete_share_message(req, log_extra=f", 链接数={len(urls)}"):
            self._message_decided.add(path)
        self._message_done.pop(key, None)
        await self._settle_notice(key)
        await self._persist_message_batch(key, urls)

    async def _delete_share_message(self, req: ParseRequest, *, log_extra: str = "") -> bool:
        """删除原始分享链接消息；每条消息整批最多删除一次。"""
        if not req.delete_share_url_msg:
            return False
        try:
            await req.msg.delete()
        except Exception as e:
            logger.warning(f"删除分享链接消息失败(忽略): chat_id={req.chat_id}, msg_id={req.msg.id}, error={e}")
            return False
        logger.info(f"已删除分享链接消息: chat_id={req.chat_id}, msg_id={req.msg.id}{log_extra}")
        return True

    def pause(self) -> None:
        """只阻断新任务，进行中的任务不打断。"""
        self._resume_event.clear()
        logger.info("解析队列已暂停(进行中的任务不受影响)")

    def resume(self) -> None:
        self._resume_event.set()
        logger.info("解析队列已恢复")

    def clear_pending(self) -> int:
        """清空未执行任务，不影响已取出的任务；对应请求从本批总数移除。"""
        cleared = 0
        cleared_keys: list[DedupeKey] = []
        while True:
            try:
                req = self._queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            else:
                key = dedupe_key(req)
                self._pending_urls.discard(key)
                cleared_keys.append(key)
                self._queue.task_done()
                cleared += 1
        for key, (task, _req) in list(self._retry_waiting.items()):
            task.cancel()
            self._retry_waiting.pop(key, None)
            self._pending_urls.discard(key)
            cleared_keys.append(key)
            cleared += 1
        if cleared_keys:
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                pass  # 无事件循环时跳过删行，残行在恢复时按 done/原消息过滤
            else:
                asyncio.ensure_future(self._delete_pending(cleared_keys))
        if cleared:
            self._batch_total = max(self._batch_total - cleared, self._batch_processed)
            self._finish_batch_if_idle()
        logger.info(f"已清空待处理队列: {cleared} 条")
        return cleared

    def status(self) -> dict[str, int | bool | dict]:
        # 转码槽位快照（步骤 3）：/queuestatus 可见在跑的转码与排队数。
        # 函数内导入，避免队列模块与媒体处理模块的顶层 import 耦合。
        from services.lanes import lanes
        from utils.media_processing_unit import transcode_status

        return {
            "running": self._started,
            "paused": self.paused,
            "done": self._batch_done,
            "processed": self._batch_processed,
            "total": self._batch_total,
            "pending": max(self._batch_total - self._batch_processed, 0),
            "queued": self.pending,
            "concurrency": self.worker_count,
            "lanes": lanes.status(),
            "transcode": transcode_status(),
        }

    async def _persist_pending(self, requests: list[ParseRequest]) -> None:
        """入队请求落库为待处理记录，进程重启后恢复；失败只降级为不可恢复。"""
        rows = [
            {
                "user_id": parse_user_key(req),
                "chat_id": req.chat_id or 0,
                "msg_id": req.msg.id,
                "url": req.url,
                "mode": str(req.mode),
                "bypass_cache": req.bypass_cache,
                "delete_share_url_msg": req.delete_share_url_msg,
                "custom_content": req.custom_content,
                "attempts": req.attempt,
            }
            for req in requests
            if req.chat_id is not None
        ]
        if not rows:
            return
        try:
            async with get_session() as session:
                async with session.begin():
                    stmt = sqlite_insert(ParseQueuePending).values(rows).on_conflict_do_nothing()
                    await session.execute(stmt)
        except Exception as e:
            logger.warning(f"待处理任务落库失败(重启后不可恢复): {e}")

    async def _delete_pending(self, keys: list[DedupeKey]) -> None:
        """删除待处理记录（清空队列时用）；失败只留残行，恢复时会被 done 去重过滤。"""
        try:
            async with get_session() as session:
                async with session.begin():
                    for user_id, chat_id, mode, bypass_cache, url in keys:
                        await session.execute(
                            delete(ParseQueuePending).where(
                                ParseQueuePending.user_id == user_id,
                                ParseQueuePending.chat_id == chat_id,
                                ParseQueuePending.mode == mode,
                                ParseQueuePending.bypass_cache == bypass_cache,
                                ParseQueuePending.url == url,
                            )
                        )
        except Exception as e:
            logger.warning(f"删除待处理记录失败(不影响解析): {e}")

    async def recover(self, cli: object, *, timeout: float = 120) -> int:
        """启动后恢复上次进程未跑完的待处理任务，返回实际重新入队数。

        已成功的残行（崩溃发生在发送成功与删行之间）按 done 集合过滤；
        原始消息已不存在的任务丢弃并删行。瞬时错误（FloodWait/断线/读
        config 失败）不删行，留待下次启动重试；逐组隔离，一组坏数据不
        阻断整批；总超时后剩余组同样保留。
        """
        try:
            async with get_session() as session:
                result = await session.execute(
                    select(ParseQueuePending).order_by(ParseQueuePending.id)
                )
                rows = list(result.scalars())
        except Exception as e:
            logger.warning(f"载入待处理任务失败, 本次启动不恢复队列: {e}")
            return 0
        if not rows:
            return 0

        stale = [r for r in rows if _done_key(_row_dedupe_key(r)) in self._done_urls]
        rows = [r for r in rows if _done_key(_row_dedupe_key(r)) not in self._done_urls]
        if stale:
            await self._delete_pending([_row_dedupe_key(r) for r in stale])
        if not rows:
            return 0

        from i18n import t_
        from plugins.context import get_config_target
        from repo.settings import ParseMode
        from services import SettingsService, UserService

        by_msg: dict[tuple[int, int], list[ParseQueuePending]] = {}
        for row in rows:
            by_msg.setdefault((int(row.chat_id), int(row.msg_id)), []).append(row)

        requests: list[ParseRequest] = []
        dropped: list[DedupeKey] = []
        deadline = asyncio.get_running_loop().time() + timeout
        for (chat_id, msg_id), group in by_msg.items():
            if asyncio.get_running_loop().time() > deadline:
                logger.warning("恢复队列超时, 剩余任务保留待下次启动")
                break
            try:
                try:
                    msg = await cli.get_messages(chat_id, msg_id)  # type: ignore[attr-defined]
                except Exception as e:
                    # 只有明确「消息不存在」才删行；FloodWait/断线等瞬时错误保留。
                    if type(e).__name__ in ("MessageIdInvalid", "MsgIdInvalid"):
                        dropped.extend(_row_dedupe_key(r) for r in group)
                    else:
                        logger.warning(
                            f"恢复队列拉取原消息瞬时失败, 保留 {len(group)} 条待下次启动: "
                            f"chat_id={chat_id}, msg_id={msg_id}, error={e}"
                        )
                    continue
                if msg is None or getattr(msg, "empty", False):
                    dropped.extend(_row_dedupe_key(r) for r in group)
                    continue
                lang = None
                async with get_session() as session:
                    if msg.from_user:
                        lang = await UserService(session).get_lang(msg.from_user.id)
                    config = await SettingsService(session).get_config(get_config_target(msg))
                for row in group:
                    try:
                        mode = ParseMode(row.mode)
                    except ValueError:
                        mode = ParseMode.PREVIEW
                    requests.append(
                        ParseRequest(
                            cli=cli,  # type: ignore[arg-type]
                            msg=msg,
                            url=row.url,
                            mode=mode,
                            config=config,
                            t_=t_[lang],
                            bypass_cache=bool(row.bypass_cache),
                            delete_share_url_msg=bool(row.delete_share_url_msg),
                            custom_content=row.custom_content or "",
                            attempt=int(row.attempts or 0),
                        )
                    )
            except Exception as e:
                # 单组坏数据/瞬时错误不阻断整批恢复，行保留待下次启动。
                logger.warning(f"恢复队列单组失败, 保留 {len(group)} 条: chat_id={chat_id}, msg_id={msg_id}, error={e}")
                continue
        if dropped:
            await self._delete_pending(dropped)
            logger.warning(f"恢复队列丢弃原消息已不存在的任务 {len(dropped)} 条")
        if not requests:
            return 0
        enqueued = await self.submit(requests)
        logger.info(f"队列恢复完成: 待处理记录 {len(rows)} 条, 重新入队 {enqueued} 条")
        return enqueued

    async def _load_done_urls(self) -> None:
        try:
            async with get_session() as session:
                rows = await session.execute(
                    select(
                        ParseQueueDone.user_id,
                        ParseQueueDone.chat_id,
                        ParseQueueDone.mode,
                        ParseQueueDone.bypass_cache,
                        ParseQueueDone.url,
                    )
                )
                self._done_urls = {
                    (int(uid), int(cid), str(mode), bool(bypass), normalize_done_url(url))
                    for uid, cid, mode, bypass, url in rows
                }
        except Exception as e:
            self._done_urls = set()
            logger.warning(f"载入已完成 URL 失败, 本次启动不去重: {e}")
        await self._prune_message_batch_done()

    async def _prune_message_batch_done(self, keep_days: int = 7) -> None:
        """清理 7 天前的多链接消息批次记录，避免表无限增长。"""
        try:
            cutoff = datetime.now(tz=UTC) - timedelta(days=keep_days)
            async with get_session() as session:
                async with session.begin():
                    await session.execute(
                        delete(ParseMessageBatchDone).where(ParseMessageBatchDone.finished_at < cutoff)
                    )
        except Exception as e:
            logger.warning(f"清理多链接消息批次记录失败(不影响解析): {e}")

    async def _dispatch_loop(self) -> None:
        """从待处理队列取请求并各起一个任务；并发由分道信号量控制。

        这样视频任务等转码时只占视频道名额，图片/实况任务照常推进。
        """
        while True:
            if self._stopping:
                return
            req = await self._queue.get()
            # 先取后等：pause 后已醒来的调度器也不得开始新解析。
            await self._resume_event.wait()
            if self._stopping:
                self._queue.task_done()
                self._queue.put_nowait(req)
                return
            task = asyncio.ensure_future(self._run_one(req))
            self._running.add(task)
            task.add_done_callback(self._running.discard)

    async def _run_one(self, req: ParseRequest) -> None:
        from plugins.parse.handlers import _handle_parse_request  # 延迟导入避免循环依赖
        from services.parser import permanent_failure_seen, reset_permanent_failure

        reset_permanent_failure()

        # 去重键保留到任务结束（_record_result 才摘）：长转码期间重发
        # 同链接不再双发，新任务的落库行也不会被旧任务删掉
        # （审计第五批 #6；此前一开跑就摘、只覆盖排队期）。
        succeeded = False
        try:
            succeeded = await _handle_parse_request(req)
        except asyncio.CancelledError:
            self._pending_urls.discard(dedupe_key(req))
            self._queue.task_done()
            raise
        except Exception as e:
            logger.opt(exception=e).error(f"队列任务解析异常: url={req.url}")
        self._queue.task_done()
        # 先从运行集合摘掉再记结果，pending 计数才不含本条。
        current = asyncio.current_task()
        if current is not None:
            self._running.discard(current)
        if self._stopping and not succeeded:
            # 停机打断（部署重启时上传/处理中）：失败多半是被打断而非
            # 真失败。不能记结果删 pending 行，否则重启后 recover
            # 无行可恢复、任务直接丢（zip 上传被重启打断实测）。
            # 保留行，下次启动整任务重跑；已成功部分靠 done 集合防重
            # （成功才写 done），部分发送成功则整任务重跑（at-least-once）。
            self._pending_urls.discard(dedupe_key(req))
            logger.info(f"停机打断未完成任务, 保留待处理记录待重启恢复: url={req.url}, mode={req.mode}")
            return
        if not succeeded and permanent_failure_seen():
            logger.info(f"永久性解析失败, 不自动重试: url={req.url}, mode={req.mode}")
        elif not succeeded and req.attempt < MAX_AUTO_RETRIES:
            # 失败自动重试：pending 行与去重键保留（重发同链接不双发），
            # 消息结算推迟到最终成功/超次；退避后整任务重跑。
            await self._schedule_retry(req)
            return
        await self._record_result(req, succeeded=succeeded)
        await self._settle_message(req, succeeded=succeeded)

    async def _schedule_retry(self, req: ParseRequest) -> None:
        delay = RETRY_DELAYS[min(req.attempt, len(RETRY_DELAYS) - 1)]
        retry_req = replace(req, attempt=req.attempt + 1)
        key = dedupe_key(req)
        next_at = datetime.now(tz=UTC) + timedelta(seconds=delay)
        logger.info(
            f"任务失败, {delay:.0f}s 后自动重试 ({retry_req.attempt}/{MAX_AUTO_RETRIES}): "
            f"url={req.url}, mode={req.mode}"
        )
        try:
            async with get_session() as session:
                async with session.begin():
                    await session.execute(
                        update(ParseQueuePending)
                        .where(
                            ParseQueuePending.user_id == key[0],
                            ParseQueuePending.chat_id == key[1],
                            ParseQueuePending.mode == key[2],
                            ParseQueuePending.bypass_cache == key[3],
                            ParseQueuePending.url == key[4],
                        )
                        .values(attempts=retry_req.attempt, next_retry_at=next_at)
                    )
        except Exception as e:
            logger.warning(f"重试计数落库失败(进程内仍重试): url={req.url}, error={e}")
        task = asyncio.ensure_future(self._retry_after(delay, retry_req))
        self._retry_waiting[key] = (task, retry_req)

    async def _retry_after(self, delay: float, req: ParseRequest) -> None:
        try:
            await asyncio.sleep(delay)
        except asyncio.CancelledError:
            # 停机/清队列打断退避：pending 行保留，重启 recover 整任务重跑
            # （clear_pending 已另行删行）。
            raise
        finally:
            self._retry_waiting.pop(dedupe_key(req), None)
        if self._stopping:
            return
        # 阶段计数沿用首次登记（结算推迟至今），不重复登记。
        self._queue.put_nowait(req)

    def _finish_batch_if_idle(self) -> None:
        if self._batch_active and self.pending == 0 and self._batch_processed >= self._batch_total:
            self._batch_active = False
            logger.info(f"解析批次结束: 本批 {self._batch_total} 条处理完成, 成功 {self._batch_done} 条")

    async def _persist_message_batch(self, msg_key: str, urls: set[str]) -> None:
        """把该消息内已完成链接落库，供跨进程重启后的完成判定。"""
        try:
            async with get_session() as session:
                async with session.begin():
                    for url in urls:
                        stmt = (
                            sqlite_insert(ParseMessageBatchDone)
                            .values(msg_key=msg_key, url=url)
                            .on_conflict_do_nothing()
                        )
                        await session.execute(stmt)
        except Exception as e:
            logger.warning(f"多链接消息批次落库失败(不影响解析): msg_key={msg_key}, error={e}")

    async def _record_result(self, req: ParseRequest, *, succeeded: bool) -> None:
        """成功与失败都结束进度；只有成功才写 done 集合并落库。"""
        user_id, chat_id, mode, bypass_cache, url = dedupe_key(req)
        self._pending_urls.discard(dedupe_key(req))
        self._batch_processed += 1
        if succeeded:
            self._batch_done += 1
            self._done_urls.add(_done_key(dedupe_key(req)))
        logger.info(
            f"队列进度: 已完成 {self._batch_done} / 总数 {self._batch_total} "
            f"(剩余 {max(self._batch_total - self._batch_processed, 0)}, 待处理 {self.pending})"
        )
        self._finish_batch_if_idle()
        try:
            async with get_session() as session:
                async with session.begin():
                    await session.execute(
                        delete(ParseQueuePending).where(
                            ParseQueuePending.user_id == user_id,
                            ParseQueuePending.chat_id == chat_id,
                            ParseQueuePending.mode == mode,
                            ParseQueuePending.bypass_cache == bypass_cache,
                            ParseQueuePending.url == url,
                        )
                    )
                    if succeeded:
                        stmt = (
                            sqlite_insert(ParseQueueDone)
                            .values(
                                user_id=user_id,
                                chat_id=chat_id,
                                mode=mode,
                                bypass_cache=bypass_cache,
                                url=url,
                            )
                            .on_conflict_do_nothing()
                        )
                        await session.execute(stmt)
        except Exception as e:
            logger.warning(f"队列结果落库失败(不影响解析): user_id={user_id}, url={url}, error={e}")


parse_queue = ParseQueue()
