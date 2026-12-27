from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from sqlalchemy import delete, select, tuple_, update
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

# 每次分享都会变的追踪参数：小红书 xsec_token 每次分享都不同，
# 不去掉的话同一笔记重新分享就认不出已完成、又重复发一遍。
_VOLATILE_PARAMS = frozenset({"xsec_token", "xsec_source"})
# X/Twitter 分享链接的 a/s/t 同样每次分享都不同（2026-12-23 实测：
# 同一条帖子两个 a 值同批入队，队列没认出重复，靠 pipeline 的
# singleflight 才撞上，回复「已有相同任务正在解析」）。
_TWITTER_HOSTS = frozenset(
    {"x.com", "www.x.com", "twitter.com", "www.twitter.com", "fixupx.com", "www.fixupx.com"}
)
_TWITTER_VOLATILE_PARAMS = frozenset({"a", "s", "t"})


def normalize_done_url(url: str) -> str:
    """URL 归一化：只去掉易变追踪参数，其余原样。"""
    parts = urlsplit(url)
    if not parts.query:
        return url
    volatile = _VOLATILE_PARAMS
    if (parts.hostname or "").lower() in _TWITTER_HOSTS:
        volatile = volatile | _TWITTER_VOLATILE_PARAMS
    pairs = parse_qsl(parts.query, keep_blank_values=True)
    if not any(k in volatile for k, _ in pairs):
        return url
    query = urlencode([(k, v) for k, v in pairs if k not in volatile])
    return urlunsplit(parts._replace(query=query))


# 排队去重键：同一链接在不同聊天/模式/绕缓存/自定义文案下是不同
# 任务，不能互相吞（自定义文案不同并发时第二个曾被吞并结算删原
# 消息，批次 B #10）；URL 归一化使同笔记不同 xsec_token 并发只跑
# 一条。pending DB 行仍存原 URL（恢复时 Source 要保留 token），
# 删/改行用 _RowKey 按原 URL 匹配。
DedupeKey = tuple[int, int, str, bool, str, str]
# (user_id, chat_id, mode, bypass_cache, url_归一化, custom_content)
# 已完成键：不含 bypass_cache——/jxjx 成功后普通重发必须能命中跳过，
# 此前 done 键带 bypass=True、普通检查 bypass=False 永不命中而重复
# 发送（批次 B #2）。含 custom_content 但判定不对称（见 _is_done）：
# 带文案的请求只认同文案的完成记录（新文案是新产物），不带文案的
# 认任意完成记录（普通重发跳过语义不变）。
DoneKey = tuple[int, int, str, str, str, str]
# (user_id, chat_id, mode, url_归一化, custom_content)
# pending 行定位键（原 URL）：删行/改重试计数时精确匹配 DB 行。
_RowKey = tuple[int, int, str, bool, str, str]
# (user_id, chat_id, mode, bypass_cache, url_原样, custom_content)


def dedupe_key(req: ParseRequest) -> DedupeKey:
    return (
        parse_user_key(req),
        req.chat_id or 0,
        str(req.mode),
        bool(req.bypass_cache),
        normalize_done_url(req.url),
        req.custom_content or "",
    )


def form_signature(config: object) -> str:
    """形态签名（A5/A9 统一口径）：影响产物形态的开关拼串。"""
    fields = (
        "slideshow_keep_music", "hdr_passthrough", "article_rich_text",
        "rich_mode", "rich_media_mode", "twitter_live_photo", "video_cover",
    )
    base = ",".join(f"{f}={int(bool(getattr(config, f, False)))}" for f in fields)
    return f"{base},video_quality={getattr(config, 'video_quality', 'ultra')}"


def done_key(req: ParseRequest) -> DoneKey:
    return (
        parse_user_key(req),
        req.chat_id or 0,
        str(req.mode),
        normalize_done_url(req.url),
        req.custom_content or "",
        form_signature(getattr(req, "config", None)),
    )


def _row_key(req: ParseRequest) -> _RowKey:
    return (
        parse_user_key(req),
        req.chat_id or 0,
        str(req.mode),
        bool(req.bypass_cache),
        req.url,
        req.custom_content or "",
    )


def _row_dedupe_key(row: ParseQueuePending) -> DedupeKey:
    return (
        int(row.user_id),
        int(row.chat_id),
        str(row.mode),
        bool(row.bypass_cache),
        normalize_done_url(row.url),
        row.custom_content or "",
    )


def _row_done_key(row: ParseQueuePending) -> DoneKey:
    return (
        int(row.user_id),
        int(row.chat_id),
        str(row.mode),
        normalize_done_url(row.url),
        row.custom_content or "",
        "",
    )


def _row_key_of(row: ParseQueuePending) -> _RowKey:
    return (
        int(row.user_id),
        int(row.chat_id),
        str(row.mode),
        bool(row.bypass_cache),
        row.url,
        row.custom_content or "",
    )


# 内存状态有界化（批次 B #14）：done 内存集合只留最近 N 条，DB
# done 表仍在、重启重载最近 N 条；超限淘汰的是最旧记录，极旧链接
# 在本进程内重发会重新解析一次，不丢数据。消息级 settled/decided/
# keep 同理 FIFO 淘汰，淘汰后至多迟到提示不删/原消息多删一次尝试。
DONE_MEMORY_LIMIT = 50_000
MESSAGE_STATE_LIMIT = 10_000


class _BoundedSet[T]:
    """FIFO 有界集合：超限淘汰最旧元素。"""

    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._items: dict[T, None] = {}

    def add(self, item: T) -> None:
        if item in self._items:
            del self._items[item]
        self._items[item] = None
        while len(self._items) > self._limit:
            del self._items[next(iter(self._items))]

    def discard(self, item: T) -> None:
        self._items.pop(item, None)

    def clear(self) -> None:
        self._items.clear()

    def __contains__(self, item: object) -> bool:
        return item in self._items

    def __len__(self) -> int:
        return len(self._items)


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
        # 正在跑的任务 -> 请求，会话级 /stop 按 chat_id 找任务取消
        self._running_reqs: dict[asyncio.Task[None], ParseRequest] = {}
        # 退避等待中的自动重试：dkey -> (延迟任务, 请求)
        self._retry_waiting: dict[DedupeKey, tuple[asyncio.Task[None], ParseRequest]] = {}
        self._resume_event = asyncio.Event()
        self._resume_event.set()
        self._started = False
        self._stopping = False
        # 调度器已取走、正卡在 resume 等待的任务（暂停时 /stop
        # 也要能清掉它，批次 B #6）
        self._held_req: ParseRequest | None = None
        # 会话级暂停：暂停的会话集合 + 被调度器暂存的该会话任务
        # （各自会话各自的权限，2026-12-23 用户决定；全局 pause
        # 只剩停机内部用，不再有指令入口）
        self._paused_chats: set[int] = set()
        self._chat_held: list[ParseRequest] = []
        # 已完成键（有序，FIFO 有界）+ 不带文案判定的任意完成计数
        self._done_urls: dict[DoneKey, None] = {}
        self._done_any_counts: dict[tuple[int, int, str, str], int] = {}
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
        self._message_decided: _BoundedSet[tuple[str, str]] = _BoundedSet(MESSAGE_STATE_LIMIT)
        # msg_key -> 「已加入解析队列」提示消息，批次结算时一并删除
        self._notice_msgs: dict[str, object] = {}
        # 已结算的消息（提示消息可能在结算后才登记，如全跳过/缓存秒完成）
        self._message_settled: _BoundedSet[str] = _BoundedSet(MESSAGE_STATE_LIMIT)
        # 本批有已完成链接被跳过的消息：原消息与队列提示
        # 都保留，用户要靠它们用 /jxjx 强制重解析（2026-12-23 用户指出）
        self._message_keep: _BoundedSet[str] = _BoundedSet(MESSAGE_STATE_LIMIT)

    @property
    def worker_count(self) -> int:
        # 分道总并发（图片道 + 视频道），/admin 面板展示用。
        return bs.image_lane_concurrency + bs.video_lane_concurrency

    @property
    def paused(self) -> bool:
        return not self._resume_event.is_set()

    @property
    def pending(self) -> int:
        held = 1 if self._held_req is not None else 0
        return (
            self._queue.qsize() + len(self._running)
            + len(self._retry_waiting) + held + len(self._chat_held)
        )

    def _is_done(self, key: DoneKey) -> bool:
        """已完成判定（A5）：文案与形态都精确匹配才跳过；旧记录
        form 为空按同文案匹配（存量兼容）。改 /cfg 形态重发重新解析。"""
        if key in self._done_urls:
            return True
        legacy = (*key[:5], "")
        if legacy in self._done_urls:
            return True
        if not key[5]:
            # recover 行无形态信息：同文案任意形态完成即过滤残行
            return any(k[:5] == key[:5] for k in self._done_urls)
        return False

    def _add_done(self, key: DoneKey) -> None:
        if key in self._done_urls:
            del self._done_urls[key]
        else:
            prefix = key[:4]
            self._done_any_counts[prefix] = self._done_any_counts.get(prefix, 0) + 1
        self._done_urls[key] = None
        while len(self._done_urls) > DONE_MEMORY_LIMIT:
            oldest = next(iter(self._done_urls))
            del self._done_urls[oldest]
            prefix = oldest[:4]
            left = self._done_any_counts.get(prefix, 1) - 1
            if left > 0:
                self._done_any_counts[prefix] = left
            else:
                self._done_any_counts.pop(prefix, None)

    def _remove_done_prefix(self, prefix: tuple[int, int, str, str]) -> None:
        """清掉某链接全部文案变体的已完成记录（内存）。"""
        for key in [k for k in self._done_urls if k[:4] == prefix]:
            del self._done_urls[key]
        self._done_any_counts.pop(prefix, None)

    async def _clear_done_for_reset(self, req: ParseRequest) -> None:
        """/jxjx 重置：提交即清已完成记录（内存+DB），算没完成。

        用户 2026-12-25 定：/jxjx 是重置不是绕过。清全部文案变体，
        否则旧文案记录会让失败后的普通重发仍被跳过。DB 按归一化
        URL 匹配（行里存原 URL，xsec_token 等易变参数不影响）。
        """
        prefix = done_key(req)[:4]
        self._remove_done_prefix(prefix)
        user_id, chat_id, mode, norm_url = prefix
        try:
            async with get_session() as session:
                async with session.begin():
                    # ParseQueueDone 是复合主键、无 id 列，按
                    # (url, custom_content) 主键余部删行。
                    rows = await session.execute(
                        select(ParseQueueDone.url, ParseQueueDone.custom_content).where(
                            ParseQueueDone.user_id == user_id,
                            ParseQueueDone.chat_id == chat_id,
                            ParseQueueDone.mode == mode,
                        )
                    )
                    keys = [
                        (url, custom)
                        for url, custom in rows
                        if normalize_done_url(url) == norm_url
                    ]
                    if keys:
                        await session.execute(
                            delete(ParseQueueDone).where(
                                ParseQueueDone.user_id == user_id,
                                ParseQueueDone.chat_id == chat_id,
                                ParseQueueDone.mode == mode,
                                tuple_(
                                    ParseQueueDone.url, ParseQueueDone.custom_content
                                ).in_(keys),
                            )
                        )
        except Exception as e:
            logger.warning(f"/jxjx 清已完成记录落库失败(内存已清): url={req.url}, error={e}")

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
        self._held_req = None
        self._paused_chats.clear()
        self._chat_held.clear()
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
            if not req.bypass_cache and self._is_done(done_key(req)):
                skipped += 1
                msg_presettled.setdefault(key, []).append(req.url)
                if key:
                    self._message_keep.add(key)
                continue
            # 队列内去重: 同一用户的同一 URL 已在待处理队列中(无论单条还是批量)一律不再入队。
            # /jxjx 重置任务排队期间普通重发同一链接算重复（重置已在路上），
            # 反之普通任务在跑时 /jxjx 也算重复，不产生第二个任务。
            alt_dkey = (dkey[0], dkey[1], dkey[2], not dkey[3], dkey[4], dkey[5])
            if dkey in self._pending_urls or alt_dkey in self._pending_urls:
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
        # /jxjx 重置：入队前清已完成记录（内存+DB）。先清后落 pending 行，
        # 重启 recover 不会再按已完成把未执行的重置任务筛掉（A1）。
        for req in enqueued_reqs:
            if req.bypass_cache:
                await self._clear_done_for_reset(req)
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
        if key in self._message_seen and len(self._message_urls.get(key, ())) > 1:
            # 多链接消息逐链接落最终结果：进程重启后 recover 据此知道
            # 同消息其他链接已成功/已失败，不会只恢复剩余链接、成功后
            # 删原消息丢掉失败链接上下文（批次 B #13）。
            await self._persist_message_outcome(key, req.url, succeeded=succeeded)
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
        """全局暂停（内部用，无指令入口）：只阻断新任务。"""
        self._resume_event.clear()
        logger.info("解析队列已暂停(进行中的任务不受影响)")

    def resume(self) -> None:
        self._resume_event.set()
        logger.info("解析队列已恢复")

    def pause_chat(self, chat_id: int) -> None:
        """暂停某会话的新任务，进行中的不受影响，其他会话照常。"""
        self._paused_chats.add(chat_id)
        logger.info(f"会话解析已暂停: chat_id={chat_id}")

    def resume_chat(self, chat_id: int) -> int:
        """恢复某会话，被暂存的任务重新入队。返回重新入队数。"""
        self._paused_chats.discard(chat_id)
        requeued = 0
        held, self._chat_held = self._chat_held, []
        for req in held:
            if req.chat_id == chat_id:
                self._queue.put_nowait(req)
                requeued += 1
            else:
                self._chat_held.append(req)
        logger.info(f"会话解析已恢复: chat_id={chat_id}, 重新入队 {requeued} 条")
        return requeued

    def chat_paused(self, chat_id: int) -> bool:
        return chat_id in self._paused_chats

    async def clear_pending(self, chat_id: int | None = None) -> int:
        """清空未执行任务（含调度器已取走卡在暂停等待的、退避等待的），
        不影响正在执行的任务；对应请求从本批总数移除。

        chat_id 给定时只清该会话的任务（会话级 /stop：各自会话
        各自的权限），其他会话的排队任务原样保留。

        删行在 submit 锁内 await 完成：此前 fire-and-forget 删行与
        立即重发竞态，新任务的行会被异步删掉（批次 B #6）。清掉的
        任务逐条按失败结算，stages 归零、队列提示删除、原消息保留。
        """
        def _match(req: ParseRequest) -> bool:
            return chat_id is None or req.chat_id == chat_id

        cleared_reqs: list[ParseRequest] = []
        async with self._submit_lock:
            kept: list[ParseRequest] = []
            while True:
                try:
                    req = self._queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                if _match(req):
                    self._pending_urls.discard(dedupe_key(req))
                    self._queue.task_done()
                    cleared_reqs.append(req)
                else:
                    kept.append(req)
            for req in kept:
                self._queue.put_nowait(req)
            if self._held_req is not None and _match(self._held_req):
                # 调度器醒来后发现 held 已被清走便跳过（见 _dispatch_loop）
                held, self._held_req = self._held_req, None
                self._pending_urls.discard(dedupe_key(held))
                cleared_reqs.append(held)
            held_kept: list[ParseRequest] = []
            for req in self._chat_held:
                if _match(req):
                    self._pending_urls.discard(dedupe_key(req))
                    cleared_reqs.append(req)
                else:
                    held_kept.append(req)
            self._chat_held = held_kept
            for key, (task, req) in list(self._retry_waiting.items()):
                if not _match(req):
                    continue
                task.cancel()
                self._retry_waiting.pop(key, None)
                self._pending_urls.discard(key)
                cleared_reqs.append(req)
            if cleared_reqs:
                await self._delete_pending([_row_key(r) for r in cleared_reqs])
                self._batch_total = max(
                    self._batch_total - len(cleared_reqs), self._batch_processed
                )
        for req in cleared_reqs:
            await self._settle_message(req, succeeded=False)
        if cleared_reqs:
            self._finish_batch_if_idle()
        logger.info(f"已清空待处理队列: {len(cleared_reqs)} 条")
        return len(cleared_reqs)

    async def stop_chat(self, chat_id: int) -> tuple[int, int]:
        """停止某会话的全部解析：清待处理/等重试 + 取消正在跑的。

        返回 (清掉的待处理数, 取消的进行中数)。其他会话不受影响。
        """
        cleared = await self.clear_pending(chat_id)
        cancelled = 0
        for task, req in list(self._running_reqs.items()):
            if req.chat_id == chat_id and not task.done():
                task.cancel()
                cancelled += 1
        if cleared or cancelled:
            logger.info(
                f"会话级停止: chat_id={chat_id} 清待处理 {cleared} 条, "
                f"取消进行中 {cancelled} 条"
            )
        return cleared, cancelled

    async def stop_all(self) -> tuple[int, int]:
        """管理员全局停止：清全部待处理/等重试 + 取消全部进行中。"""
        cleared = await self.clear_pending()
        cancelled = 0
        for task in list(self._running):
            if not task.done():
                task.cancel()
                cancelled += 1
        logger.info(f"全局停止: 清待处理 {cleared} 条, 取消进行中 {cancelled} 条")
        return cleared, cancelled

    def status(self) -> dict[str, int | bool | dict]:
        # 转码槽位快照（步骤 3）：/admin 面板可见在跑的转码与排队数。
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
                "partial_state": json.dumps(req.partial_state) if req.partial_state else None,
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

    async def _delete_pending(self, keys: list[_RowKey]) -> None:
        """删除待处理记录（清空队列时用）；失败只留残行，恢复时会被 done 去重过滤。"""
        try:
            async with get_session() as session:
                async with session.begin():
                    for user_id, chat_id, mode, bypass_cache, url, custom_content in keys:
                        await session.execute(
                            delete(ParseQueuePending).where(
                                ParseQueuePending.user_id == user_id,
                                ParseQueuePending.chat_id == chat_id,
                                ParseQueuePending.mode == mode,
                                ParseQueuePending.bypass_cache == bypass_cache,
                                ParseQueuePending.url == url,
                                ParseQueuePending.custom_content == custom_content,
                            )
                        )
        except Exception as e:
            logger.warning(f"删除待处理记录失败(不影响解析): {e}")

    async def recover(self, cli: object, *, timeout: float = 120) -> int:
        """启动后恢复上次进程未跑完的待处理任务，返回实际重新入队数。

        已成功的普通残行（崩溃发生在发送成功与删行之间）按 done 集合
        过滤；bypass 行是 /jxjx 重置任务（提交时已清 done），永不按
        已完成筛掉，成功后崩溃的残行重启会重跑一次（at-least-once）。
        原始消息已不存在的任务丢弃并删行。
        瞬时错误（FloodWait/断线/读 config 失败）不删行，留待下次启动
        重试；逐组隔离，一组坏数据不阻断整批；总超时后剩余组同样保留。
        next_retry_at 未到期的行按剩余退避延迟入队，重启不打穿退避；
        get_messages 单组加超时，挂死不卡启动（批次 B #7）。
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

        # bypass 行是 /jxjx 重置任务：提交时已清 done，永不按已完成筛掉。
        # 旧版本遗留行 done 还在的，这里补清（内存；DB 由 submit 再清）。
        for r in rows:
            if r.bypass_cache:
                self._remove_done_prefix(_row_done_key(r)[:4])
        stale = [r for r in rows if not r.bypass_cache and self._is_done(_row_done_key(r))]
        rows = [r for r in rows if r.bypass_cache or not self._is_done(_row_done_key(r))]
        if stale:
            await self._delete_pending([_row_key_of(r) for r in stale])
        if not rows:
            return 0

        from i18n import t_
        from plugins.context import get_config_target
        from repo.settings import ParseMode
        from services import SettingsService, UserService

        by_msg: dict[tuple[int, int], list[ParseQueuePending]] = {}
        for row in rows:
            by_msg.setdefault((int(row.chat_id), int(row.msg_id)), []).append(row)

        # 跨重启批次判定：同消息其他链接的最终结果（成功/失败）先注入，
        # 剩余链接结算时据此决定删不删原消息（批次 B #13）。必须在
        # submit 前注入，任务可能入队即跑完结算。
        await self._inject_message_outcomes([f"{c}:{m}" for c, m in by_msg])

        due: list[ParseRequest] = []
        delayed: list[tuple[float, ParseRequest]] = []
        dropped: list[_RowKey] = []
        now = datetime.now(tz=UTC)
        deadline = asyncio.get_running_loop().time() + timeout
        for (chat_id, msg_id), group in by_msg.items():
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                logger.warning("恢复队列超时, 剩余任务保留待下次启动")
                break
            try:
                try:
                    msg = await asyncio.wait_for(
                        cli.get_messages(chat_id, msg_id),  # type: ignore[attr-defined]
                        timeout=min(30.0, remaining),
                    )
                except Exception as e:
                    # 只有明确「消息不存在」才删行；超时/FloodWait/断线
                    # 等瞬时错误保留行待下次启动。
                    if type(e).__name__ in ("MessageIdInvalid", "MsgIdInvalid"):
                        dropped.extend(_row_key_of(r) for r in group)
                    else:
                        logger.warning(
                            f"恢复队列拉取原消息瞬时失败, 保留 {len(group)} 条待下次启动: "
                            f"chat_id={chat_id}, msg_id={msg_id}, error={e}"
                        )
                    continue
                if msg is None or getattr(msg, "empty", False):
                    dropped.extend(_row_key_of(r) for r in group)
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
                    req = ParseRequest(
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
                        partial_state=(
                            json.loads(row.partial_state) if row.partial_state else None
                        ),
                    )
                    next_at = row.next_retry_at
                    if next_at is not None:
                        if next_at.tzinfo is None:
                            next_at = next_at.replace(tzinfo=UTC)
                        wait = (next_at - now).total_seconds()
                    else:
                        wait = 0.0
                    if wait > 0:
                        delayed.append((wait, req))
                    else:
                        due.append(req)
            except Exception as e:
                # 单组坏数据/瞬时错误不阻断整批恢复，行保留待下次启动。
                logger.warning(f"恢复队列单组失败, 保留 {len(group)} 条: chat_id={chat_id}, msg_id={msg_id}, error={e}")
                continue
        if dropped:
            await self._delete_pending(dropped)
            logger.warning(f"恢复队列丢弃原消息已不存在的任务 {len(dropped)} 条")
        # 先登记退避行再 submit 到期行：同消息的到期任务可能入队即
        # 跑完结算，stages 里必须已有退避链接，否则会提前删原消息。
        adopted = 0
        for wait, req in delayed:
            if req.bypass_cache:
                await self._clear_done_for_reset(req)
            if self._adopt_delayed_retry(wait, req):
                adopted += 1
        enqueued = await self.submit(due) if due else 0
        if adopted:
            logger.info(f"恢复队列退避未到期, 延迟入队 {adopted} 条")
        total = enqueued + adopted
        logger.info(f"队列恢复完成: 待处理记录 {len(rows)} 条, 重新入队 {total} 条")
        return total

    def _adopt_delayed_retry(self, delay: float, req: ParseRequest) -> bool:
        """recover 的退避行：登记去重/消息批次/stage 后挂退避任务，
        到期直接入队（与 _schedule_retry 同形态）。已在队列中则跳过。"""
        key = dedupe_key(req)
        if key in self._pending_urls:
            return False
        self._pending_urls.add(key)
        msg_key = message_batch_key(req.msg)
        if msg_key:
            self._message_urls.setdefault(msg_key, set()).add(req.url)
            self._message_keys.setdefault(msg_key, set()).add(key)
            self._message_seen.add(msg_key)
            self._register_message_stage(msg_key, req.url)
        task = asyncio.ensure_future(self._retry_after(delay, req))
        self._retry_waiting[key] = (task, req)
        return True

    async def _inject_message_outcomes(self, msg_keys: list[str]) -> None:
        """把落库的多链接逐链接最终结果注入内存批次状态。"""
        if not msg_keys:
            return
        try:
            async with get_session() as session:
                result = await session.execute(
                    select(
                        ParseMessageBatchDone.msg_key,
                        ParseMessageBatchDone.url,
                        ParseMessageBatchDone.succeeded,
                    ).where(ParseMessageBatchDone.msg_key.in_(msg_keys))
                )
                outcomes = list(result)
        except Exception as e:
            logger.warning(f"载入多链接批次结果失败(不影响恢复): {e}")
            return
        for msg_key, url, succeeded in outcomes:
            self._message_seen.add(msg_key)
            self._message_urls.setdefault(msg_key, set()).add(url)
            if succeeded:
                self._message_done.setdefault(msg_key, set()).add(url)

    async def _load_done_urls(self) -> None:
        try:
            async with get_session() as session:
                rows = await session.execute(
                    select(
                        ParseQueueDone.user_id,
                        ParseQueueDone.chat_id,
                        ParseQueueDone.mode,
                        ParseQueueDone.url,
                        ParseQueueDone.custom_content,
                        ParseQueueDone.form_key,
                    )
                    .order_by(ParseQueueDone.finished_at.desc())
                    .limit(DONE_MEMORY_LIMIT)
                )
                loaded = list(rows)
            self._done_urls = {}
            self._done_any_counts = {}
            # 查询是新->旧，倒序灌入使 FIFO 淘汰顺序与完成时间一致
            for uid, cid, mode, url, custom, form in reversed(loaded):
                self._add_done(
                    (int(uid), int(cid), str(mode), normalize_done_url(url), custom or "", form or "")
                )
        except Exception as e:
            self._done_urls = {}
            self._done_any_counts = {}
            logger.warning(f"载入已完成 URL 失败, 本次启动不去重: {e}")
        await self._prune_message_batch_done()
        # done 表 90 天清理（A17），url/文案不永久留存
        try:
            cutoff = datetime.now(tz=UTC) - timedelta(days=90)
            async with get_session() as session:
                async with session.begin():
                    await session.execute(
                        delete(ParseQueueDone).where(ParseQueueDone.finished_at < cutoff)
                    )
        except Exception as e:
            logger.warning(f"清理旧 done 记录失败(不影响解析): {e}")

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
            # held 登记使暂停期间 /stop 能清掉这条（批次 B #6：
            # 此前它不在队列里，clear 清不到、resume 后照跑）。
            self._held_req = req
            await self._resume_event.wait()
            if self._held_req is not req:
                # 已被 clear_pending 清走并结算，不要再跑
                self._queue.task_done()
                continue
            self._held_req = None
            if self._stopping:
                self._queue.task_done()
                self._queue.put_nowait(req)
                return
            if req.chat_id is not None and req.chat_id in self._paused_chats:
                # 会话级暂停：暂存本会话任务，继续调度其他会话；
                # /resume 时重新入队，/stop 时一并清掉。
                self._chat_held.append(req)
                self._queue.task_done()
                continue
            task = asyncio.ensure_future(self._run_one(req))
            self._running.add(task)
            self._running_reqs[task] = req

            def _done(t: asyncio.Task[None]) -> None:
                self._running.discard(t)
                self._running_reqs.pop(t, None)

            task.add_done_callback(_done)

    async def _run_one(self, req: ParseRequest) -> None:
        from plugins.parse.handlers import _handle_parse_request  # 延迟导入避免循环依赖
        from services.parser import (
            auto_retry_blocked,
            partial_failure_seen,
            permanent_failure_seen,
            reset_permanent_failure,
        )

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
            if not self._stopping:
                # 会话级 /stop 取消：按失败结算、删 pending 行，
                # 重启后不再恢复重跑。停机取消则保留行待恢复。
                await self._record_result(req, succeeded=False)
                await self._settle_message(req, succeeded=False)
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
        from services.parser import missing_media_state

        missing_state = missing_media_state() if not succeeded else None
        if missing_state and req.attempt < MAX_AUTO_RETRIES:
            # 缺图补全重试（C2/C10）：只下缺图，补齐删旧发完整
            await self._schedule_retry(req, partial_state=missing_state)
            return
        flood_wait = 0.0
        if not succeeded and not partial_failure_seen() and not permanent_failure_seen():
            from plugins.parse.sender_core import flood_cooldown_remaining

            flood_wait = flood_cooldown_remaining()
        if not succeeded and flood_wait > 30 and req.attempt < MAX_AUTO_RETRIES:
            # FloodWait 长限流转队列延迟重试（C8/C16）：按冷却剩余
            # 等待（封顶 1 小时），不占发送锁；部分发送除外（防重复）。
            await self._schedule_retry(req, delay=min(flood_wait, 3600.0))
            return
        if not succeeded and auto_retry_blocked():
            reason = "永久性解析失败" if permanent_failure_seen() else "限速拒绝"
            logger.info(f"{reason}, 不自动重试: url={req.url}, mode={req.mode}")
        elif not succeeded and req.attempt < MAX_AUTO_RETRIES:
            # 失败自动重试：pending 行与去重键保留（重发同链接不双发），
            # 消息结算推迟到最终成功/超次；退避后整任务重跑。
            await self._schedule_retry(req)
            return
        await self._record_result(req, succeeded=succeeded)
        await self._settle_message(req, succeeded=succeeded)

    async def _schedule_retry(
        self, req: ParseRequest, delay: float | None = None, partial_state: dict | None = None
    ) -> None:
        if delay is None:
            delay = RETRY_DELAYS[min(req.attempt, len(RETRY_DELAYS) - 1)]
        retry_req = replace(
            req,
            attempt=req.attempt + 1,
            partial_state=partial_state if partial_state is not None else req.partial_state,
        )
        key = dedupe_key(req)
        row_key = _row_key(req)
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
                            ParseQueuePending.user_id == row_key[0],
                            ParseQueuePending.chat_id == row_key[1],
                            ParseQueuePending.mode == row_key[2],
                            ParseQueuePending.bypass_cache == row_key[3],
                            ParseQueuePending.url == row_key[4],
                            ParseQueuePending.custom_content == row_key[5],
                        )
                        .values(
                            attempts=retry_req.attempt,
                            next_retry_at=next_at,
                            partial_state=(
                                json.dumps(retry_req.partial_state)
                                if retry_req.partial_state
                                else None
                            ),
                        )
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
            # 只摘自己的登记：clear 后同键新任务已登记退避时，旧任务
            # 的 finally 不能把新登记摘掉（clear_pending 不再可见它）。
            entry = self._retry_waiting.get(dedupe_key(req))
            if entry is not None and entry[0] is asyncio.current_task():
                self._retry_waiting.pop(dedupe_key(req), None)
        if self._stopping:
            return
        # 阶段计数沿用首次登记（结算推迟至今），不重复登记。
        self._queue.put_nowait(req)

    def _finish_batch_if_idle(self) -> None:
        if self._batch_active and self.pending == 0 and self._batch_processed >= self._batch_total:
            self._batch_active = False
            logger.info(f"解析批次结束: 本批 {self._batch_total} 条处理完成, 成功 {self._batch_done} 条")

    async def _persist_message_outcome(
        self, msg_key: str, url: str, *, succeeded: bool
    ) -> None:
        """多链接消息单链接最终结果落库，供跨重启批次判定（批次 B #13）。"""
        try:
            async with get_session() as session:
                async with session.begin():
                    stmt = (
                        sqlite_insert(ParseMessageBatchDone)
                        .values(msg_key=msg_key, url=url, succeeded=succeeded)
                        .on_conflict_do_update(
                            index_elements=["msg_key", "url"],
                            set_={"succeeded": succeeded},
                        )
                    )
                    await session.execute(stmt)
        except Exception as e:
            logger.warning(f"多链接单链接结果落库失败(不影响解析): msg_key={msg_key}, error={e}")

    async def _persist_message_batch(self, msg_key: str, urls: set[str]) -> None:
        """把该消息内已完成链接落库，供跨进程重启后的完成判定。"""
        try:
            async with get_session() as session:
                async with session.begin():
                    for url in urls:
                        stmt = (
                            sqlite_insert(ParseMessageBatchDone)
                            .values(msg_key=msg_key, url=url, succeeded=True)
                            .on_conflict_do_update(
                                index_elements=["msg_key", "url"],
                                set_={"succeeded": True},
                            )
                        )
                        await session.execute(stmt)
        except Exception as e:
            logger.warning(f"多链接消息批次落库失败(不影响解析): msg_key={msg_key}, error={e}")

    async def _record_result(self, req: ParseRequest, *, succeeded: bool) -> None:
        """成功与失败都结束进度；只有成功才写 done 集合并落库。"""
        user_id, chat_id, mode, bypass_cache, url, custom_content = _row_key(req)
        self._pending_urls.discard(dedupe_key(req))
        self._batch_processed += 1
        if succeeded:
            self._batch_done += 1
            self._add_done(done_key(req))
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
                            ParseQueuePending.custom_content == custom_content,
                        )
                    )
                    if succeeded:
                        stmt = (
                            sqlite_insert(ParseQueueDone)
                            .values(
                                user_id=user_id,
                                chat_id=chat_id,
                                mode=mode,
                                url=url,
                                custom_content=custom_content,
                                form_key=done_key(req)[5],
                            )
                            .on_conflict_do_nothing()
                        )
                        await session.execute(stmt)
        except Exception as e:
            logger.warning(f"队列结果落库失败(不影响解析): user_id={user_id}, url={url}, error={e}")


parse_queue = ParseQueue()


def queue_status_text(_t) -> str:
    """队列状态文本（/admin 面板顶部展示，原 /status 指令内容）。"""
    s = parse_queue.status()
    state = _t("运行中") if s["running"] else _t("未启动")
    if s["paused"]:
        state = _t("已暂停")
    tc = s["transcode"]
    transcode_line = f"\n{_t('转码')}: {tc['active']}/{tc['max_slots']}"
    if tc["waiting"]:
        transcode_line += f" ({_t('排队')}: {tc['waiting']})"
    if tc["jobs"]:
        names = ", ".join(f"{j['name']}({j['elapsed']:.0f}s)" for j in tc["jobs"])
        transcode_line += f"\n{names}"
    ln = s["lanes"]
    return (
        f"{_t('队列状态')}: {state}\n"
        f"{_t('已完成')}: {s['done']} / {_t('总数')}: {s['total']}\n"
        f"{_t('剩余')}: {s['pending']}\n"
        f"{_t('图片道')}: {ln['image_in_use']}/{ln['image_limit']}, "
        f"{_t('视频道')}: {ln['video_in_use']}/{ln['video_limit']}"
        f"{transcode_line}"
    )
