"""处理分道与发送保序（§15.12）。

- 图片道：纯图片 / 实况照片 / 动图（含 Pixiv ugoira），并发 IMAGE_LANE_CONCURRENCY。
- 视频道：含视频（含图文混排）/ 音乐，并发 VIDEO_LANE_CONCURRENCY；转码槽另行限制。
两道信号量独立，视频道堵塞（等转码）不占图片道名额。
- 解析/下载限流（审计第二批）：解析信号量防批量链接并发打平台触发风控；
  下载在占道之前进行（下载出道），单独限并发防磁盘堆大文件，
  占道只管处理段——一个转码一个等槽时第三个视频也能先下载。
- 发送锁：按聊天串行，一个作品完整发完下一个才开始发，作品之间不穿插；
  处理顺序不管，谁先处理完谁先抢锁（允许插队）。
- 非视频插队（2026-12-19 用户要求）：文章/图片相册/小红书笔记/
  微信图文/公众号等不含视频的内容，在解析/下载/存量闸门和发送锁
  上插到等待中的视频任务前面；正在运行的视频不打断。
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from enum import Enum

from parsehub.types import MusicRef, VideoRef

from core import bs
from log import logger
from utils.helpers import to_list

logger = logger.bind(name="Lanes")


PARSE_CONCURRENCY = 12
DOWNLOAD_CONCURRENCY = 8
# 已下载等进道的存量上限（下载中+已下载未处理）：下载出道后批量大视频
# 下载快于转码会无限堆积填磁盘（审计第五批 #3）。处理道总并发 8，
# 存量超过它纯占磁盘，封顶 8。
DOWNLOAD_BACKLOG_LIMIT = 24


class Lane(Enum):
    IMAGE = "image"
    VIDEO = "video"


def classify_lane(parse_result: object) -> Lane:
    """按解析结果的媒体类型分道：含视频/音乐走视频道，其余（图片/实况/动图/无媒体）走图片道。"""
    for media in to_list(getattr(parse_result, "media", None)):
        if isinstance(media, (VideoRef, MusicRef)):
            return Lane.VIDEO
    return Lane.IMAGE


def media_priority(parse_result: object) -> int:
    """下载/发送优先级档位（小者先）：单图 0、多图 1、含视频/音乐 2。

    单图作品插到多图前面（2026-12-26 用户要求）；非视频整体仍
    插到视频前面。正在运行/发送的任务不打断。
    """
    media = to_list(getattr(parse_result, "media", None))
    if any(isinstance(m, (VideoRef, MusicRef)) for m in media):
        return 2
    return 0 if len(media) <= 1 else 1


def url_parse_priority(url: str) -> bool:
    """解析前按链接形态判断是否非视频优先：文章/图文/笔记类插队。

    小红书笔记可能是视频，但用户要求笔记插队，解析阶段先优先；
    解析后下载/发送按实际媒体类型再分（视频则恢复普通优先级）。
    """
    text = (url or "").lower()
    if "mp.weixin.qq.com" in text:  # 公众号文章/图文
        return True
    if "xiaohongshu.com" in text or "xhslink.com" in text or "rednote.com" in text:
        return True
    if "pixiv.net" in text:  # 插画/漫画/小说/ugoira
        return True
    if "douyin.com/article/" in text or "douyin.com/note/" in text:
        return True
    if "iesdouyin.com/share/note/" in text or "iesdouyin.com/share/article/" in text:
        return True
    return False


class _PriorityGate:
    """带优先级的并发闸门：优先等待者插到普通等待者前面。

    名额释放时直接转交下一个等待者（优先组内 FIFO），in_use 不变；
    无等待者才真正归还。取消等待时从队列摘除，不吞名额。
    """

    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._in_use = 0
        self._seq = 0
        self._waiters: list[tuple[int, int, asyncio.Future[None]]] = []

    @property
    def in_use(self) -> int:
        return self._in_use

    @property
    def idle(self) -> bool:
        return self._in_use == 0 and not self._waiters

    async def acquire(self, *, priority: bool | int = False) -> None:
        if self._in_use < self._limit and not self._waiters:
            self._in_use += 1
            return
        self._seq += 1
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        rank = priority if isinstance(priority, int) and not isinstance(priority, bool) else (1 if priority else 2)
        entry = (rank, self._seq, fut)
        self._waiters.append(entry)
        try:
            await fut
        except BaseException:
            if entry in self._waiters:
                self._waiters.remove(entry)
            elif fut.done() and not fut.cancelled():
                # 名额已转交但任务被取消：把名额传给下一个
                self.release()
            raise

    def release(self) -> None:
        while self._waiters:
            entry = min(self._waiters)
            self._waiters.remove(entry)
            if not entry[2].done():
                entry[2].set_result(None)
                return
        if self._in_use > 0:
            self._in_use -= 1


class _LaneSemaphores:
    def __init__(self) -> None:
        self._sems: dict[Lane, asyncio.Semaphore] = {}
        self._in_use: dict[Lane, int] = {Lane.IMAGE: 0, Lane.VIDEO: 0}
        self._parse_gate: _PriorityGate | None = None
        self._download_gate: _PriorityGate | None = None
        self._backlog_gate: _PriorityGate | None = None

    def init(self) -> None:
        """队列启动时按配置重建信号量（事件循环绑定在首次等待时）。"""
        self._sems = {
            Lane.IMAGE: asyncio.Semaphore(bs.image_lane_concurrency),
            Lane.VIDEO: asyncio.Semaphore(bs.video_lane_concurrency),
        }
        self._in_use = {Lane.IMAGE: 0, Lane.VIDEO: 0}
        self._parse_gate = _PriorityGate(PARSE_CONCURRENCY)
        self._download_gate = _PriorityGate(DOWNLOAD_CONCURRENCY)
        self._backlog_gate = _PriorityGate(DOWNLOAD_BACKLOG_LIMIT)
        logger.info(
            f"分道并发: 图片道 {bs.image_lane_concurrency}, 视频道 {bs.video_lane_concurrency}"
        )

    def _sem(self, lane: Lane) -> asyncio.Semaphore:
        if lane not in self._sems:
            self.init()
        return self._sems[lane]

    async def acquire(self, lane: Lane) -> None:
        await self._sem(lane).acquire()
        self._in_use[lane] += 1

    def release(self, lane: Lane) -> None:
        if self._in_use[lane] > 0:
            self._in_use[lane] -= 1
            self._sem(lane).release()

    def _gate(self, name: str) -> _PriorityGate:
        # 名额等待独立于步骤超时：调用方先 acquire 再进带超时的步骤，
        # 批量排队时间不计入超时（审计第五批 #2）。
        gate = getattr(self, f"_{name}_gate")
        if gate is None:
            self.init()
            gate = getattr(self, f"_{name}_gate")
        return gate

    async def acquire_parse(self, *, priority: bool | int = False) -> None:
        await self._gate("parse").acquire(priority=priority)

    def release_parse(self) -> None:
        self._gate("parse").release()

    async def acquire_download(self, *, priority: bool | int = False) -> None:
        await self._gate("download").acquire(priority=priority)

    def release_download(self) -> None:
        self._gate("download").release()

    async def acquire_backlog(self, *, priority: bool | int = False) -> None:
        """下载存量名额：下载前占、进处理道后放，防已下载堆积填磁盘。"""
        await self._gate("backlog").acquire(priority=priority)

    def release_backlog(self) -> None:
        self._gate("backlog").release()

    @asynccontextmanager
    async def parse_slot(self) -> AsyncIterator[None]:
        """解析限流名额：批量链接不再无限并发打各平台。"""
        await self.acquire_parse()
        try:
            yield
        finally:
            self.release_parse()

    @asynccontextmanager
    async def download_slot(self) -> AsyncIterator[None]:
        """下载限流名额：下载在占道前进行，单独限并发防磁盘堆大文件。"""
        await self.acquire_download()
        try:
            yield
        finally:
            self.release_download()

    def status(self) -> dict[str, int]:
        return {
            "image_in_use": self._in_use[Lane.IMAGE],
            "image_limit": bs.image_lane_concurrency,
            "video_in_use": self._in_use[Lane.VIDEO],
            "video_limit": bs.video_lane_concurrency,
            "parse_in_use": self._gate("parse").in_use,
            "parse_limit": PARSE_CONCURRENCY,
            "download_in_use": self._gate("download").in_use,
            "download_limit": DOWNLOAD_CONCURRENCY,
            "backlog_in_use": self._gate("backlog").in_use,
            "backlog_limit": DOWNLOAD_BACKLOG_LIMIT,
        }


lanes = _LaneSemaphores()

_send_gates: dict[int, _PriorityGate] = {}


@asynccontextmanager
async def send_lock(chat_id: int | None, *, priority: bool | int = False) -> AsyncIterator[None]:
    """同一聊天的发送锁；无 chat_id 时用 0 号锁兜底串行。

    priority=True（非视频内容）插到等待发送的视频前面；
    正在发送的作品不打断，作品之间仍不穿插。
    """
    key = chat_id or 0
    gate = _send_gates.get(key)
    if gate is None:
        gate = _PriorityGate(1)
        _send_gates[key] = gate
    try:
        await gate.acquire(priority=priority)
    except BaseException:
        if gate.idle and _send_gates.get(key) is gate:
            del _send_gates[key]
        raise
    try:
        yield
    finally:
        gate.release()
        # 空闲即摘除：_send_gates 此前按 chat_id 只增不减（批次 B #14）。
        # release/检查/摘除全程无 await，单线程事件循环内原子；
        # 名额转交等待者时 in_use 仍为 1、等待者非空，不会误摘。
        if gate.idle and _send_gates.get(key) is gate:
            del _send_gates[key]
