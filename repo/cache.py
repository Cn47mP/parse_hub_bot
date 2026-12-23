from datetime import datetime
from typing import Any

from sqlalchemy import delete, func, select
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from db.models.cache import Cache


class CacheRepo:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get(self, key: str) -> Cache | None:
        cache = await self._session.scalar(select(Cache).where(Cache.key == key))
        return cache

    async def upsert(self, *, key: str, url: str, entry_json: dict[str, Any], accessed_at: datetime) -> None:
        # on_conflict_do_update 原子 upsert：先查后插在并发写同一 key 时
        # 会 IntegrityError（审计第三批 #22）。
        stmt = sqlite_insert(Cache).values(
            key=key, url=url, entry_json=entry_json, accessed_at=accessed_at
        )
        stmt = stmt.on_conflict_do_update(
            index_elements=[Cache.key],
            set_={"url": url, "entry_json": entry_json, "accessed_at": accessed_at},
        )
        await self._session.execute(stmt)

    @staticmethod
    async def touch(cache: Cache, accessed_at: datetime) -> None:
        cache.accessed_at = accessed_at

    async def remove(self, cache: Cache) -> None:
        await self._session.delete(cache)

    async def remove_by_key(self, key: str) -> None:
        cache = await self.get(key)
        if cache is not None:
            await self.remove(cache)

    async def count(self) -> int:
        count = await self._session.scalar(select(func.count()).select_from(Cache))
        return count or 0

    async def remove_stale(self, stale_before: datetime) -> int:
        keys = await self._session.scalars(select(Cache.key).where(Cache.accessed_at < stale_before))
        return await self.remove_by_keys(list(keys.all()))

    async def remove_oldest(self, limit: int) -> int:
        keys = await self._session.scalars(
            select(Cache.key).order_by(Cache.accessed_at, Cache.updated_at, Cache.created_at).limit(limit)
        )
        return await self.remove_by_keys(list(keys.all()))

    async def remove_by_keys(self, keys: list[str]) -> int:
        if not keys:
            return 0
        # 分块执行：remove_stale 一次可能删上万条，单条 IN 会撞
        # SQLite 变量上限；返回实际删除行数而非传入条数。
        deleted = 0
        for i in range(0, len(keys), 500):
            result = await self._session.execute(
                delete(Cache).where(Cache.key.in_(keys[i : i + 500]))
            )
            deleted += result.rowcount or 0
        return deleted

    async def clear_all(self) -> int:
        """清空全部缓存条目，返回实际删除条数。"""
        result = await self._session.execute(delete(Cache))
        return result.rowcount or 0
