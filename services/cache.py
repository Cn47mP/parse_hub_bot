import asyncio
import hashlib
import time
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any

from pydantic import BaseModel

from core import bs
from db import get_session
from log import logger
from repo.cache import CacheRepo


class TTLCache:
    def __init__(self, ttl: float = 300, cleanup_interval: float = 60, maxsize: int = 0):
        self._ttl = ttl
        self._store: dict[str, tuple[Any, float]] = {}
        self._lock = asyncio.Lock()
        self.logger = logger.bind(name="TTLCache")
        self._cleanup_interval = cleanup_interval
        self._cleanup_task: asyncio.Task | None = None
        self._maxsize = maxsize

    async def get(self, key: str) -> Any | None:
        async with self._lock:
            entry = self._store.get(key)
            if entry is None:
                self.logger.debug(f"缓存未命中: key={key}")
                return None
            value, expire_at = entry
            if time.monotonic() > expire_at:
                self.logger.debug(f"缓存已过期: key={key}")
                del self._store[key]
                return None
            self.logger.debug(f"缓存命中: key={key}")
            return value

    async def set(self, key: str, value: Any, ttl: float | None = None) -> None:
        async with self._lock:
            effective_ttl = ttl or self._ttl
            self.logger.debug(f"缓存写入: key={key}, ttl={effective_ttl}s")
            if key in self._store:
                del self._store[key]
            self._store[key] = (value, time.monotonic() + effective_ttl)
            await self._evict_overflow_locked()

    async def _evict_overflow_locked(self) -> None:
        if self._maxsize <= 0:
            return
        overflow = len(self._store) - self._maxsize
        if overflow <= 0:
            return
        for key in list(self._store)[:overflow]:
            del self._store[key]
        self.logger.debug(f"缓存数量超限, 淘汰最旧缓存: {overflow} 条")

    async def pop(self, key: str) -> Any | None:
        async with self._lock:
            entry = self._store.pop(key, None)
            if entry is None:
                self.logger.debug(f"缓存 pop 未命中: key={key}")
                return None
            value, expire_at = entry
            if time.monotonic() > expire_at:
                self.logger.debug(f"缓存 pop 已过期: key={key}")
                return None
            self.logger.debug(f"缓存 pop 命中: key={key}")
            return value

    async def clear(self) -> None:
        """清空内存缓存（服务启动时调用，避免旧 file_id 缓存导致绕过转码）"""
        async with self._lock:
            self._store.clear()
        self.logger.debug(f"内存缓存已清空: {len(self._store)} 条")

    def start_cleanup(self) -> None:
        """启动后台清理任务（需在事件循环运行后调用）"""
        if self._cleanup_task is None:
            self._cleanup_task = asyncio.create_task(self._periodic_cleanup())
            self.logger.debug(f"后台清理任务已启动, interval={self._cleanup_interval}s")

    async def _periodic_cleanup(self) -> None:
        while True:
            await asyncio.sleep(self._cleanup_interval)
            async with self._lock:
                now = time.monotonic()
                expired_keys = [k for k, (_, exp) in self._store.items() if now > exp]
                for k in expired_keys:
                    del self._store[k]
                if expired_keys:
                    self.logger.debug(f"定时清理过期缓存: {len(expired_keys)} 条")


class CacheMediaType(StrEnum):
    PHOTO = "photo"
    VIDEO = "video"
    ANIMATION = "animation"
    DOCUMENT = "document"
    AUDIO = "audio"


class CacheParseResult(BaseModel):
    title: str = ""
    content: str = ""


class CacheMedia(BaseModel):
    type: CacheMediaType
    file_id: str
    cover_file_id: str | None = None
    # 缓存重发时直接传给 Telegram 的尺寸, 缺失(旧缓存)时为 0 -> 由发送方兜底
    width: int = 0
    height: int = 0
    # source.duration 可能是浮点秒数(如 48.644), 用 float 接收避免校验失败
    duration: float = 0


# 缓存策略版本：转码/发送产物形态变化时 bump，旧版本条目读时失效删除，
# 不再每次重启清全表（部署后重复链接仍可秒发）。
# v1（2026-12-19）：引入版本字段，此前无版本条目全部失效一次。
# v2（2026-12-23）：YouTube HDR 下载段未注入开关，HDR 缓存键下
# 存的是 H.264 SDR 产物；bump 让旧条目失效，重发拿真 HDR。
# v3（2026-12-24）：文章小图标/分隔图过滤补齐 Telegraph 与配图
# 相册路径；bump 让旧文章缓存失效，重发拿过滤后形态（用户确认
# 全部重跑）。
CACHE_POLICY_VERSION = 3


class CacheEntry(BaseModel):
    # 旧条目无此字段 -> 0，与当前版本不一致即失效
    version: int = 0
    parse_result: CacheParseResult
    media: list[CacheMedia] | None = None
    telegraph_url: str | None = None
    rich: bool = False
    # 来自 ImageParseResult/MultimediaParseResult 的条目, 允许走富文本幻灯片缓存发送
    rich_media: bool = False
    # 文章配图+文本形态（article_rich_text 关）：parse_result.content 只存
    # 标题侧信息（空），全文单独存 article_text，缓存命中时配图后补发
    # 文本块——旧形态把全文塞进 media caption，超 1024 必失败/丢全文
    # （批次 B #3）。旧条目无此字段 -> False，走旧路径自愈失效。
    article_plain: bool = False
    article_text: str = ""


class PersistentCache:
    def __init__(
        self,
        max_entries: int = 30000,
        stale_after: timedelta = timedelta(days=7),
        evict_batch_size: int = 100,
        disable: bool = False,
    ):
        self.logger = logger.bind(name="PersistentCache")
        self._max_entries = max_entries
        self._stale_after = stale_after
        self._evict_batch_size = evict_batch_size
        self._disable = disable

    @staticmethod
    def _make_key(url: str) -> str:
        return hashlib.sha256(url.encode("utf-8")).hexdigest()

    @staticmethod
    def _now() -> datetime:
        return datetime.now(UTC)

    async def get(self, url: str) -> CacheEntry | None:
        if self._disable:
            return None

        key = self._make_key(url)
        async with get_session() as session:
            repo = CacheRepo(session)
            cache = await repo.get(key)
            if cache is None:
                self.logger.debug(f"缓存未命中: key={url}")
                return None

            try:
                entry: CacheEntry = CacheEntry.model_validate(cache.entry_json)
            except Exception as e:
                self.logger.warning(f"缓存内容无效, 已删除: key={url}, error={e}")
                await repo.remove(cache)
                return None

            if entry.version != CACHE_POLICY_VERSION:
                self.logger.debug(
                    f"缓存版本过期, 已删除: key={url}, version={entry.version} != {CACHE_POLICY_VERSION}"
                )
                await repo.remove(cache)
                return None

            await repo.touch(cache, self._now())
            self.logger.debug(f"缓存命中: key={url}")
            return entry

    async def set(self, url: str, entry: CacheEntry) -> None:
        if self._disable:
            return

        entry.version = CACHE_POLICY_VERSION
        key = self._make_key(url)
        now = self._now()
        async with get_session() as session:
            repo = CacheRepo(session)
            await repo.upsert(key=key, url=url, entry_json=entry.model_dump(mode="json"), accessed_at=now)
            removed = await self._evict_overflow(repo)
            self.logger.debug(f"缓存写入: key={url}, evicted={removed}")

    async def remove(self, url: str) -> None:
        if self._disable:
            return

        key = self._make_key(url)
        async with get_session() as session:
            await CacheRepo(session).remove_by_key(key)

    async def clear_all(self) -> int:
        """清空全部持久缓存（手动维护用；启动不再调用，版本失效见 CACHE_POLICY_VERSION）"""
        if self._disable:
            return 0
        async with get_session() as session:
            return await CacheRepo(session).clear_all()

    async def _evict_overflow(self, repo: CacheRepo) -> int:
        if self._max_entries <= 0:
            return 0

        count = await repo.count()
        if count <= self._max_entries:
            return 0

        removed = await repo.remove_stale(self._now() - self._stale_after)
        count -= removed
        overflow = count - self._max_entries
        if overflow <= 0:
            return removed

        return removed + await repo.remove_oldest(max(overflow, self._evict_batch_size))


parse_cache = TTLCache(ttl=5 * 60, maxsize=1000)  # 解析结果缓存 5 分钟
persistent_cache = PersistentCache(max_entries=bs.cache_max_entries, disable=bs.cache_disabled)
