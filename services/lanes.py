"""处理分道与发送保序（§15.12）。

- 图片道：纯图片 / 实况照片 / 动图（含 Pixiv ugoira），并发 IMAGE_LANE_CONCURRENCY。
- 视频道：含视频（含图文混排）/ 音乐，并发 VIDEO_LANE_CONCURRENCY；转码槽另行限制。
两道信号量独立，视频道堵塞（等转码）不占图片道名额。
- 解析/下载限流（审计第二批）：解析信号量防批量链接并发打平台触发风控；
  下载在占道之前进行（下载出道），单独限并发防磁盘堆大文件，
  占道只管处理段——一个转码一个等槽时第三个视频也能先下载。
- 发送锁：按聊天串行，一个作品完整发完下一个才开始发，作品之间不穿插；
  处理顺序不管，谁先处理完谁先抢锁（允许插队）。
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


class _LaneSemaphores:
    def __init__(self) -> None:
        self._sems: dict[Lane, asyncio.Semaphore] = {}
        self._in_use: dict[Lane, int] = {Lane.IMAGE: 0, Lane.VIDEO: 0}
        self._parse_sem: asyncio.Semaphore | None = None
        self._download_sem: asyncio.Semaphore | None = None
        self._backlog_sem: asyncio.Semaphore | None = None
        self._parse_in_use = 0
        self._download_in_use = 0
        self._backlog_in_use = 0

    def init(self) -> None:
        """队列启动时按配置重建信号量（事件循环绑定在首次等待时）。"""
        self._sems = {
            Lane.IMAGE: asyncio.Semaphore(bs.image_lane_concurrency),
            Lane.VIDEO: asyncio.Semaphore(bs.video_lane_concurrency),
        }
        self._in_use = {Lane.IMAGE: 0, Lane.VIDEO: 0}
        self._parse_sem = asyncio.Semaphore(PARSE_CONCURRENCY)
        self._download_sem = asyncio.Semaphore(DOWNLOAD_CONCURRENCY)
        self._backlog_sem = asyncio.Semaphore(DOWNLOAD_BACKLOG_LIMIT)
        self._parse_in_use = 0
        self._download_in_use = 0
        self._backlog_in_use = 0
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

    async def _acquire_named(self, name: str) -> None:
        # 名额等待独立于步骤超时：调用方先 acquire 再进带超时的步骤，
        # 批量排队时间不计入超时（审计第五批 #2）。
        if getattr(self, f"_{name}_sem") is None:
            self.init()
        sem = getattr(self, f"_{name}_sem")
        await sem.acquire()
        setattr(self, f"_{name}_in_use", getattr(self, f"_{name}_in_use") + 1)

    def _release_named(self, name: str) -> None:
        if getattr(self, f"_{name}_in_use") > 0:
            setattr(self, f"_{name}_in_use", getattr(self, f"_{name}_in_use") - 1)
            getattr(self, f"_{name}_sem").release()

    async def acquire_parse(self) -> None:
        await self._acquire_named("parse")

    def release_parse(self) -> None:
        self._release_named("parse")

    async def acquire_download(self) -> None:
        await self._acquire_named("download")

    def release_download(self) -> None:
        self._release_named("download")

    async def acquire_backlog(self) -> None:
        """下载存量名额：下载前占、进处理道后放，防已下载堆积填磁盘。"""
        await self._acquire_named("backlog")

    def release_backlog(self) -> None:
        self._release_named("backlog")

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
            "parse_in_use": self._parse_in_use,
            "parse_limit": PARSE_CONCURRENCY,
            "download_in_use": self._download_in_use,
            "download_limit": DOWNLOAD_CONCURRENCY,
            "backlog_in_use": self._backlog_in_use,
            "backlog_limit": DOWNLOAD_BACKLOG_LIMIT,
        }


lanes = _LaneSemaphores()

_send_locks: dict[int, asyncio.Lock] = {}


def send_lock(chat_id: int | None) -> asyncio.Lock:
    """同一聊天的发送锁；无 chat_id 时用 0 号锁兜底串行。"""
    key = chat_id or 0
    lock = _send_locks.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _send_locks[key] = lock
    return lock
