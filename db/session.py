from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from db.engine import engine

async_session = async_sessionmaker(bind=engine, expire_on_commit=False)


@asynccontextmanager
async def get_session_context() -> AsyncGenerator[AsyncSession]:
    session = async_session()
    try:
        yield session
        # 无条件 commit 保留（批次 F 核实）：全仓写路径是 flush 后靠
        # 这里 commit 落库，flush 后 session.dirty 为空，按 dirty 判断
        # 会把已 flush 的写在 close 时回滚掉。只读 commit 在 SQLite
        # WAL 下无害，expire_on_commit=False 也不会过期对象。
        await session.commit()
    except Exception:
        await session.rollback()
        raise
    finally:
        await session.close()


@asynccontextmanager
async def get_session() -> AsyncGenerator[AsyncSession]:
    async with get_session_context() as session:
        yield session
