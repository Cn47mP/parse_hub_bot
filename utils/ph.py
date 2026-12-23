"""Telegraph API 封装（审查批次 E #14）。

- 账号进程内复用：此前每次 create_telegraph_page 新建 Telegraph()
  就新建一个随机账号，页面无法事后编辑、易限流。现在无显式 token
  时全进程共享一个账号（锁保护并发创建只建一次）。
- 建页成功后的 get_account_info 只是附带信息，失败不拖垮整单
  （此前它抛错会让队列重试重复建页）。
- 每次 API 调用带超时，不再等 aiohttp 默认 300s。
- token 不进 repr。
"""

from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass, field
from typing import Any

from telegraph.aio import Telegraph as TelegraphAPI
from telegraph.exceptions import RetryAfterError

_DEFAULT_TIMEOUT = 30.0


class Telegraph:
    """Telegraph API 封装"""

    _shared_token: str | None = None
    _shared_account: TelegraphAccount | None = None
    _shared_lock = asyncio.Lock()

    def __init__(
        self,
        token: str | None = None,
        domain: str = "telegra.ph",
        timeout: float = _DEFAULT_TIMEOUT,
    ):
        self.token = token
        self.domain = domain
        self.timeout = timeout
        self.telegraph = TelegraphAPI(access_token=token, domain=domain)
        self._account: TelegraphAccount | None = None

    async def _call(self, factory: Any) -> Any:
        """factory 是返回 coro 的 callable：FLOOD_WAIT 时按 retry_after
        等待重试（封顶 120s、最多 2 次），coro 本身不能重 await。"""
        for attempt in range(3):
            try:
                return await asyncio.wait_for(factory(), timeout=self.timeout)
            except RetryAfterError as e:
                wait = min(max(getattr(e, "retry_after", 0) or 0, 0), 120)
                if attempt >= 2 or wait >= 120:
                    raise
                await asyncio.sleep(wait)

    async def aclose(self) -> None:
        session = getattr(getattr(self.telegraph, "_telegraph", None), "session", None)
        close = getattr(session, "close", None)
        if close is not None:
            result = close()
            if asyncio.iscoroutine(result):
                await result

    async def __aenter__(self) -> Telegraph:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()

    @staticmethod
    def _account_from(info: dict[str, Any], token: str | None) -> TelegraphAccount:
        return TelegraphAccount(
            access_token=token or str(info.get("access_token") or ""),
            short_name=str(info.get("short_name") or ""),
            author_name=str(info.get("author_name") or ""),
            author_url=str(info.get("author_url") or ""),
            auth_url=str(info.get("auth_url") or ""),
        )

    async def create_account(
        self, short_name: str, author_name: str | None = None, author_url: str | None = None
    ) -> TelegraphAccount:
        """创建 Telegraph 账户；附带信息拉取失败不算创建失败。"""
        account = await self._call(lambda: self.telegraph.create_account(short_name, author_name, author_url))
        token = self.telegraph.get_access_token() or (account or {}).get("access_token")
        self.token = token
        acc = self._account_from(account or {}, token)
        if not acc.short_name:
            acc.short_name = short_name
        self._account = acc
        return acc

    async def get_account_info(self, account_info: dict[str, str] | None = None) -> TelegraphAccount:
        """获取 Telegraph 账户信息"""
        if account_info is None:
            account_info = await self._call(
                lambda: self.telegraph.get_account_info(
                    ["short_name", "author_name", "author_url", "auth_url"]
                )
            )
        acc = self._account_from(account_info or {}, self.telegraph.get_access_token() or self.token)
        self._account = acc
        return acc

    async def _best_effort_account(self) -> TelegraphAccount:
        if self._account is not None:
            return self._account
        try:
            return await self.get_account_info()
        except Exception:
            return TelegraphAccount(
                access_token=self.token or "",
                short_name="",
                author_name="",
                author_url="",
                auth_url="",
            )

    async def _ensure_account(self) -> None:
        if self.token:
            return
        # 进程内共享账号：并发 create_page 只建一次，其余复用 token。
        async with Telegraph._shared_lock:
            if Telegraph._shared_token:
                self.token = Telegraph._shared_token
                self._account = Telegraph._shared_account
                await self.aclose()
                self.telegraph = TelegraphAPI(access_token=self.token, domain=self.domain)
                return
            short_name = "tg_" + str(random.randint(100000, 999999))
            acc = await self.create_account(short_name)
            Telegraph._shared_token = self.token
            Telegraph._shared_account = acc

    async def create_page(
        self,
        title: str,
        content: list[dict[str, Any]] | None = None,
        html_content: str | None = None,
        author_name: str | None = None,
        author_url: str | None = None,
        return_content: bool = False,
        auto_create_account: bool = True,
    ) -> TelegraphPage:
        """创建 Telegraph 页面"""
        if auto_create_account:
            await self._ensure_account()
        title = (title.strip() or "-")[:256]
        author_name = author_name[:128] if author_name else author_name
        response = await self._call(
            lambda: self.telegraph.create_page(
                title, content, html_content, author_name, author_url, return_content
            )
        )
        return TelegraphPage(
            response["path"],
            response["url"],
            response["title"],
            response["description"],
            response["views"],
            response["can_edit"],
            await self._best_effort_account(),
        )

    async def edit_page(
        self,
        path: str,
        title: str,
        content: list[dict[str, Any]] | None = None,
        html_content: str | None = None,
        author_name: str | None = None,
        author_url: str | None = None,
        return_content: bool = False,
    ) -> TelegraphPage:
        """编辑已有 Telegraph 页面"""
        title = (title.strip() or "-")[:256]
        author_name = author_name[:128] if author_name else author_name
        response = await self._call(
            lambda: self.telegraph.edit_page(
                path, title, content, html_content, author_name, author_url, return_content
            )
        )
        return TelegraphPage(
            response["path"],
            response["url"],
            response["title"],
            response["description"],
            response["views"],
            response["can_edit"],
            await self._best_effort_account(),
        )


@dataclass
class TelegraphAccount:
    access_token: str = field(repr=False)
    short_name: str = ""
    author_name: str = ""
    author_url: str = ""
    auth_url: str = ""


@dataclass
class TelegraphPage:
    path: str
    url: str
    title: str
    description: str
    views: int
    can_edit: bool
    account: TelegraphAccount
