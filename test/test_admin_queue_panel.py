"""管理员队列面板（2026-12-24）：/admin 顶部队列状态 + 暂停/恢复/停止/刷新，
替代 /gpause /gresume /gstop /status 指令。
"""

import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

from i18n import t_
from plugins.admin import handlers as admin_handlers
from plugins.admin.render import build_home
from plugins.parse.queue import queue_status_text

ROOT = Path(__file__).resolve().parent.parent


def _callbacks(blocks: list) -> list[str]:
    out = []
    for b in blocks:
        for btn in getattr(b, "buttons", None) or []:
            if btn.callback_data:
                out.append(btn.callback_data)
    return out


def test_home_panel_has_queue_status_and_buttons() -> None:
    _t = t_[None]
    page = build_home(_t, queue_text=queue_status_text(_t))
    cbs = _callbacks(page.blocks)
    for act in ("qpause", "qresume", "qstop", "qrefresh"):
        assert f"adm|{act}" in cbs
    # 平台配置入口仍在
    assert "adm|export" in cbs and "adm|done" in cbs
    text = str(page.blocks[1].text)
    assert "队列状态" in text


class FakeMessage:
    def __init__(self) -> None:
        self.id = 7
        self.chat = SimpleNamespace(id=99)
        self.edited: list = []

    async def edit_text(self, rich_message: Any = None, **kwargs: Any) -> None:
        self.edited.append(rich_message)


class FakeCQ:
    def __init__(self, data: str) -> None:
        self.data = data
        self.message = FakeMessage()
        self.from_user = SimpleNamespace(id=1)
        self.answers: list = []

    async def answer(self, *args: Any, **kwargs: Any) -> None:
        self.answers.append((args, kwargs))


def _run_callback(monkeypatch, act: str) -> tuple[FakeCQ, list[str]]:
    calls: list[str] = []
    q = admin_handlers.parse_queue
    monkeypatch.setattr(q, "pause", lambda: calls.append("pause"))
    monkeypatch.setattr(q, "resume", lambda: calls.append("resume"))

    async def fake_stop_all() -> tuple[int, int]:
        calls.append("stop_all")
        return 3, 2

    monkeypatch.setattr(q, "stop_all", fake_stop_all)

    async def fake_get_t(user_id: int):
        return t_[None]

    monkeypatch.setattr(admin_handlers, "_get_t", fake_get_t)
    cq = FakeCQ(f"adm|{act}")
    asyncio.run(admin_handlers.admin_callback(cast(Any, None), cast(Any, cq)))
    return cq, calls


def test_callback_pause_resume_stop_refresh(monkeypatch) -> None:
    cq, calls = _run_callback(monkeypatch, "qpause")
    assert calls == ["pause"] and cq.message.edited
    cq, calls = _run_callback(monkeypatch, "qresume")
    assert calls == ["resume"] and cq.message.edited
    cq, calls = _run_callback(monkeypatch, "qstop")
    assert calls == ["stop_all"] and cq.message.edited
    # 停止反馈（清待处理/取消数）在刷新后的面板里
    assert "清待处理" in str(cq.message.edited[0].blocks)
    cq, calls = _run_callback(monkeypatch, "qrefresh")
    assert calls == [] and cq.message.edited


def test_admin_callback_requires_admin_filter() -> None:
    """结构护栏：面板回调走 admin_filter（非管理员点按不进 handler）。"""
    text = (ROOT / "plugins" / "admin" / "handlers.py").read_text(encoding="utf-8")
    idx = text.index("async def admin_callback")
    decorator = text[max(0, idx - 200):idx]
    assert "admin_filter" in decorator
    assert "filters.private" in decorator


def test_global_queue_commands_removed() -> None:
    text = (ROOT / "plugins" / "parse" / "handlers.py").read_text(encoding="utf-8")
    for cmd in ('"gpause"', '"gresume"', '"gstop"', '"status"'):
        assert cmd not in text
    # 会话级保持
    assert 'filters.command("stop")' in text
    assert 'filters.command(["pause", "resume"])' in text
