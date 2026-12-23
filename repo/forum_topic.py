from sqlalchemy import select
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from db.models.forum_topic import ForumTopic
from repo.chat import ChatRepo


class ForumTopicRepo:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._chats = ChatRepo(session)

    async def add(self, chat_id: int, telegram_thread_id: int) -> ForumTopic:
        stmt = sqlite_insert(ForumTopic).values(chat_id=chat_id, telegram_thread_id=telegram_thread_id)
        stmt = stmt.on_conflict_do_nothing(
            index_elements=[ForumTopic.chat_id, ForumTopic.telegram_thread_id]
        )
        await self._session.execute(stmt)
        await self._session.flush()
        topic = await self.get(chat_id, telegram_thread_id)
        assert topic is not None
        return topic

    async def get(self, chat_id: int, telegram_thread_id: int) -> ForumTopic | None:
        topic = await self._session.scalar(
            select(ForumTopic).where(
                ForumTopic.chat_id == chat_id,
                ForumTopic.telegram_thread_id == telegram_thread_id,
            )
        )
        return topic
