from sqlalchemy import select
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from db.models.user import User


class UserRepo:
    def __init__(self, session: AsyncSession):
        self._session = session

    async def get_by_tg_user_id(self, telegram_user_id: int) -> User | None:
        user = await self._session.scalar(select(User).where(User.telegram_user_id == telegram_user_id))
        return user

    async def add(self, telegram_user_id: int) -> User:
        # on_conflict_do_nothing + 回查：并发 ensure 同一用户不撞唯一键
        stmt = sqlite_insert(User).values(telegram_user_id=telegram_user_id)
        stmt = stmt.on_conflict_do_nothing(index_elements=[User.telegram_user_id])
        await self._session.execute(stmt)
        await self._session.flush()
        user = await self.get_by_tg_user_id(telegram_user_id)
        assert user is not None
        return user
