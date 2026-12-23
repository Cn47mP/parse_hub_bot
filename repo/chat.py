from sqlalchemy import select
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from db.models.chat import Chat, ChatType


class ChatRepo:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_tg_chat_id(self, telegram_chat_id: int) -> Chat | None:
        chat = await self._session.scalar(select(Chat).where(Chat.telegram_chat_id == telegram_chat_id))
        return chat

    async def add(self, telegram_chat_id: int, chat_type: ChatType) -> Chat:
        stmt = sqlite_insert(Chat).values(telegram_chat_id=telegram_chat_id, type=chat_type)
        stmt = stmt.on_conflict_do_nothing(index_elements=[Chat.telegram_chat_id])
        await self._session.execute(stmt)
        await self._session.flush()
        chat = await self.get_by_tg_chat_id(telegram_chat_id)
        assert chat is not None
        return chat
