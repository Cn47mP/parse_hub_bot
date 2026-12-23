# 对应计划「队列」一节与 3821ea5 结算修复：多链接消息里尾部被跳过（已完成）
# 的链接要计入完成，全跳过的消息也要结算一次，真实失败仍保留消息。
# 只测 plugins/parse/queue.py 的提交与结算逻辑，用假消息隔离 Telegram 与数据库。

import asyncio
from types import SimpleNamespace
from typing import Any, cast

import pytest

from plugins.parse.context import ParseRequest
from plugins.parse.queue import ParseQueue, dedupe_key, done_key, message_batch_key, parse_user_key
from repo.settings import ParseMode, SettingsConfig


class FakeMsg:
    """最小的 Telegram 消息替身：队列只用 chat.id / id / from_user.id / delete()。"""

    def __init__(self, *, chat_id: int = 1001, msg_id: int = 8213, user_id: int | None = 777) -> None:
        self.chat = SimpleNamespace(id=chat_id)
        self.id = msg_id
        self.from_user = SimpleNamespace(id=user_id) if user_id is not None else None
        self.delete_calls = 0

    async def delete(self) -> None:
        self.delete_calls += 1


def _req(msg: FakeMsg, url: str, **kwargs: Any) -> ParseRequest:
    return ParseRequest(
        cli=cast(Any, None),
        msg=cast(Any, msg),
        url=url,
        mode=ParseMode.PREVIEW,
        config=SettingsConfig(),
        t_=cast(Any, lambda s: s),
        delete_share_url_msg=True,
        **kwargs,
    )


def _queue() -> ParseQueue:
    """绕开 start() 的数据库载入：直接置为已启动，测试只关注提交/结算。"""
    q = ParseQueue()
    q._started = True
    return q


def _no_persist(q: ParseQueue) -> list:
    calls: list = []

    async def fake_persist(msg_key: str, urls: set) -> None:
        calls.append((msg_key, set(urls)))

    q._persist_message_batch = fake_persist  # type: ignore[method-assign]
    return calls


def _enqueued_reqs(q: ParseQueue, reqs: list[ParseRequest], user_id: int = 777) -> list[ParseRequest]:
    """实际入队的请求（按用户+链接去重：队列内重复的请求不会产生 worker 任务，也就不会被结算）。"""
    seen: set = set()
    out = []
    for r in reqs:
        key = dedupe_key(r)
        if key in q._pending_urls and key not in seen:
            seen.add(key)
            out.append(r)
    return out


async def _complete_all(q: ParseQueue, reqs: list[ParseRequest], *, succeeded: bool = True) -> None:
    """模拟 worker：先从待处理集合摘掉（与 _worker_loop 一致），再逐条结算。"""
    for req in reqs:
        q._pending_urls.discard(dedupe_key(req))
        await q._settle_message(req, succeeded=succeeded)


def _urls(n: int, prefix: str = "https://example.com/") -> list[str]:
    return [f"{prefix}{i}" for i in range(n)]


def test_message_batch_key_and_user_key() -> None:
    msg = FakeMsg(chat_id=1001, msg_id=8213, user_id=777)
    assert message_batch_key(msg) == "1001:8213"
    assert parse_user_key(_req(msg, "https://example.com/0")) == 777
    # 频道消息等无 from_user 时回退 chat_id；都没有则 0。
    assert parse_user_key(_req(FakeMsg(user_id=None), "https://example.com/0")) == 1001
    assert parse_user_key(_req(FakeMsg(chat_id=None, user_id=None), "https://example.com/0")) == 0  # type: ignore[arg-type]


def test_submit_requires_started() -> None:
    q = ParseQueue()
    with pytest.raises(RuntimeError, match="解析队列尚未启动"):
        asyncio.run(q.submit([_req(FakeMsg(), "https://example.com/0")]))


def test_msg8213_tail_skipped_counted_as_done() -> None:
    """3821ea5 的原始场景：14 链接，9 新 + 5 跳过，跳过的排在尾部。

    修复前：循环内只在“后面还有入队请求”时才并入已跳过链接，尾部 5 条漏掉，
    结算时被算成 2 条失败（msg 8213 实测“失败数=2”），消息被保留。
    修复后：循环结束后再统一并入，与顺序无关，全部完成即删消息。
    """
    q = _queue()
    persist_calls = _no_persist(q)
    msg = FakeMsg(msg_id=8213)
    urls = _urls(14)
    [q._add_done(done_key(_req(msg, u))) for u in urls[9:]]  # 尾部 5 条已完成
    reqs = [_req(msg, u) for u in urls]

    enqueued = asyncio.run(q.submit(reqs))

    assert enqueued == 9
    assert q._message_done.get("1001:8213") == set(urls[9:])
    asyncio.run(_complete_all(q, _enqueued_reqs(q, reqs)))
    assert msg.delete_calls == 0  # 含跳过链接, 保留供 /jxjx
    assert persist_calls == [("1001:8213", set(urls))]


def test_head_skipped_counted_as_done() -> None:
    """同一场景、跳过排在头部：结果应与尾部一致（顺序无关）。"""
    q = _queue()
    _no_persist(q)
    msg = FakeMsg(msg_id=8214)
    urls = _urls(14)
    [q._add_done(done_key(_req(msg, u))) for u in urls[:5]]  # 头部 5 条已完成
    reqs = [_req(msg, u) for u in urls]

    enqueued = asyncio.run(q.submit(reqs))

    assert enqueued == 9
    assert q._message_done.get("1001:8214") == set(urls[:5])
    asyncio.run(_complete_all(q, _enqueued_reqs(q, reqs)))
    assert msg.delete_calls == 0  # 含跳过链接, 保留供 /jxjx


def test_all_skipped_message_settles_once() -> None:
    """整条消息全部被跳过时没有任何任务会触发结算：submit 内直接结算一次。"""
    q = _queue()
    persist_calls = _no_persist(q)
    msg = FakeMsg(msg_id=8215)
    urls = _urls(3)
    [q._add_done(done_key(_req(msg, u))) for u in urls]
    reqs = [_req(msg, u) for u in urls]

    enqueued = asyncio.run(q.submit(reqs))

    assert enqueued == 0
    assert msg.delete_calls == 0  # 全跳过, 保留供 /jxjx
    assert persist_calls == [("1001:8215", set(urls))]


def test_real_failure_keeps_message() -> None:
    """真实失败仍保留消息：一条成功、一条失败，结算后不删除。"""
    q = _queue()
    _no_persist(q)
    msg = FakeMsg(msg_id=8216)
    urls = _urls(2)
    reqs = [_req(msg, u) for u in urls]

    assert asyncio.run(q.submit(reqs)) == 2
    # 成功先结算（此时还有待处理链接，判定推迟）；失败最后结算，触发保留判定。
    asyncio.run(_complete_all(q, reqs[:1], succeeded=True))
    assert msg.delete_calls == 0
    asyncio.run(_complete_all(q, reqs[1:], succeeded=False))
    assert msg.delete_calls == 0


def test_single_link_success_deletes() -> None:
    """单链接消息保持旧行为：成功即删。"""
    q = _queue()
    _no_persist(q)
    msg = FakeMsg(msg_id=8217)
    req = _req(msg, "https://example.com/0")

    assert asyncio.run(q.submit([req])) == 1
    asyncio.run(_complete_all(q, [req], succeeded=True))
    assert msg.delete_calls == 1


def test_duplicate_in_queue_counts_as_done() -> None:
    """同一链接在同一批里出现两次：第二次是队列内重复，也视为已完成。

    注意：重复请求本身不会产生 worker 任务，因此只结算一次；若同一
    (msg, url) 被结算两次，_settle_message 会因 _message_seen 已丢弃而
    走回“未登记消息单链接即删”的旧分支导致重复删除——生产里重复提交在
    submit 层已被去重，不会走到这一步。
    """
    q = _queue()
    _no_persist(q)
    msg = FakeMsg(msg_id=8218)
    url = "https://example.com/0"
    reqs = [_req(msg, url), _req(msg, url)]

    enqueued = asyncio.run(q.submit(reqs))

    assert enqueued == 1
    assert q._message_done.get("1001:8218") == {url}
    asyncio.run(_complete_all(q, _enqueued_reqs(q, reqs)))
    assert msg.delete_calls == 1  # 排队中重复不保留, 正常删除


def test_skip_is_per_user() -> None:
    """断点续跑去重按用户隔离：A 完成过的链接不影响 B 的同一链接。"""
    q = _queue()
    _no_persist(q)
    msg_a = FakeMsg(msg_id=8219, user_id=777)
    msg_b = FakeMsg(msg_id=8220, user_id=888)
    url = "https://example.com/0"
    q._add_done(done_key(_req(msg_a, url)))
    reqs = [_req(msg_a, url), _req(msg_b, url)]

    enqueued = asyncio.run(q.submit(reqs))

    # 两条请求分属不同消息；A 的跳过，B 的入队。
    assert enqueued == 1
    assert dedupe_key(reqs[1]) in q._pending_urls


def test_pause_resume_and_clear_pending() -> None:
    q = _queue()
    msg = FakeMsg(msg_id=8221)
    reqs = [_req(msg, u) for u in _urls(2)]

    assert asyncio.run(q.submit(reqs)) == 2
    q.pause()
    assert q.paused is True
    q.resume()
    assert q.paused is False
    assert asyncio.run(q.clear_pending()) == 2
    assert q.pending == 0
    assert q._pending_urls == set()


def test_single_done_link_skipped() -> None:
    """单条重发已完成链接也跳过（缓存重发就是重复，2026-12-21）。"""
    q = _queue()
    _no_persist(q)
    msg = FakeMsg(msg_id=8222)
    url = "https://example.com/0"
    q._add_done(done_key(_req(msg, url)))

    enqueued = asyncio.run(q.submit([_req(msg, url)]))

    assert enqueued == 0
    assert msg.delete_calls == 0  # 跳过, 保留供 /jxjx


def test_single_done_link_bypass_cache_not_skipped() -> None:
    """/jxjx 强制重解析不受已完成跳过影响。"""
    q = _queue()
    _no_persist(q)
    msg = FakeMsg(msg_id=8223)
    url = "https://example.com/0"
    q._add_done(done_key(_req(msg, url, bypass_cache=True)))

    enqueued = asyncio.run(q.submit([_req(msg, url, bypass_cache=True)]))

    assert enqueued == 1


def test_done_skip_ignores_xsec_token() -> None:
    """小红书每次分享 xsec_token 都不同，同一笔记重新分享也应跳过。"""

    q = _queue()
    _no_persist(q)
    msg = FakeMsg(msg_id=8224)
    done_url = "https://www.xiaohongshu.com/explore/abc123?xsec_token=OLD&xsec_source=app_share"
    new_url = "https://www.xiaohongshu.com/explore/abc123?xsec_token=NEW&xsec_source=app_share"
    q._add_done(done_key(_req(msg, done_url)))

    enqueued = asyncio.run(q.submit([_req(msg, new_url)]))

    assert enqueued == 0
    assert msg.delete_calls == 0  # 跳过, 保留供 /jxjx


def test_queue_dedupe_ignores_twitter_share_params() -> None:
    """同一条 X 帖子带不同 a/s 分享参数同批发送，队列只入一条。

    2026-12-23 实测：两个 a 值不同，队列没认出重复，两条都入队，
    第二条在 pipeline singleflight 撞上第一条，回复「已有相同任务
    正在解析」等着，成功后还会再从缓存发一遍。
    """

    q = _queue()
    _no_persist(q)
    msg = FakeMsg(msg_id=8225)
    url1 = "https://x.com/someone/status/123?a=AAA&s=19"
    url2 = "https://x.com/someone/status/123?a=BBB&s=19"

    enqueued = asyncio.run(q.submit([_req(msg, url1), _req(msg, url2)]))

    assert enqueued == 1


def test_done_skip_ignores_twitter_share_params() -> None:
    """已完成的 X 帖子换个分享参数重发也应跳过。"""

    q = _queue()
    _no_persist(q)
    msg = FakeMsg(msg_id=8226)
    done_url = "https://x.com/someone/status/123?a=AAA&s=19"
    new_url = "https://x.com/someone/status/123?a=BBB&s=20&t=xyz"
    q._add_done(done_key(_req(msg, done_url)))

    enqueued = asyncio.run(q.submit([_req(msg, new_url)]))

    assert enqueued == 0
    assert msg.delete_calls == 0  # 跳过, 保留供 /jxjx


def test_queue_notice_deleted_after_settle() -> None:
    """「已加入解析队列」提示在批次结算后删除（2026-12-23）。"""
    q = _queue()
    _no_persist(q)
    msg = FakeMsg(msg_id=8230)
    notice = FakeMsg(msg_id=8231)
    urls = _urls(2)
    reqs = [_req(msg, u) for u in urls]

    assert asyncio.run(q.submit(reqs)) == 2
    asyncio.run(q.register_notice(msg, notice))
    asyncio.run(_complete_all(q, _enqueued_reqs(q, reqs)))
    assert notice.delete_calls == 1
    assert msg.delete_calls == 1


def test_queue_notice_all_skipped_kept_for_jxjx() -> None:
    """全跳过时原消息与提示都保留，用户靠它们用 /jxjx（2026-12-23）。"""
    q = _queue()
    _no_persist(q)
    msg = FakeMsg(msg_id=8232)
    notice = FakeMsg(msg_id=8233)
    url = "https://example.com/0"
    q._add_done(done_key(_req(msg, url)))

    assert asyncio.run(q.submit([_req(msg, url)])) == 0
    asyncio.run(q.register_notice(msg, notice))
    assert notice.delete_calls == 0
    assert msg.delete_calls == 0


def test_queue_partial_skip_keeps_message_and_notice() -> None:
    """部分跳过：其余链接正常完成，但原消息与提示保留供 /jxjx。"""
    q = _queue()
    _no_persist(q)
    msg = FakeMsg(msg_id=8234)
    notice = FakeMsg(msg_id=8235)
    urls = _urls(2)
    q._add_done(done_key(_req(msg, urls[0])))
    reqs = [_req(msg, u) for u in urls]

    assert asyncio.run(q.submit(reqs)) == 1
    asyncio.run(q.register_notice(msg, notice))
    asyncio.run(_complete_all(q, _enqueued_reqs(q, reqs)))
    assert notice.delete_calls == 0
    assert msg.delete_calls == 0


def test_stop_chat_only_clears_own_chat() -> None:
    """会话级 /stop：只清本会话待处理，其他会话原样保留。"""
    q = _queue()
    msg_a = FakeMsg(chat_id=1001, msg_id=8301)
    msg_b = FakeMsg(chat_id=2002, msg_id=8302)
    reqs = [
        _req(msg_a, "https://example.com/a1"),
        _req(msg_b, "https://example.com/b1"),
        _req(msg_a, "https://example.com/a2"),
    ]
    assert asyncio.run(q.submit(reqs)) == 3

    cleared, cancelled = asyncio.run(q.stop_chat(1001))

    assert (cleared, cancelled) == (2, 0)
    assert q._queue.qsize() == 1
    assert q._queue.get_nowait().url == "https://example.com/b1"


def test_pause_chat_holds_only_own_chat() -> None:
    """会话级 /pause：暂存本会话任务，/resume 重新入队；/stop 能清暂存。"""
    q = _queue()
    msg_a = FakeMsg(chat_id=1001, msg_id=8311)
    msg_b = FakeMsg(chat_id=2002, msg_id=8312)
    req_a = _req(msg_a, "https://example.com/pa")
    req_b = _req(msg_b, "https://example.com/pb")
    q.pause_chat(1001)
    assert q.chat_paused(1001) and not q.chat_paused(2002)
    q._chat_held.extend([req_a, req_b])
    q._pending_urls.update({dedupe_key(req_a), dedupe_key(req_b)})

    assert q.resume_chat(1001) == 1
    assert q._queue.get_nowait().url == "https://example.com/pa"
    assert [r.url for r in q._chat_held] == ["https://example.com/pb"]

    cleared, _ = asyncio.run(q.stop_chat(2002))
    assert cleared == 1
    assert q._chat_held == []
