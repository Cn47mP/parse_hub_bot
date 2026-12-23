"""管理员设置面板（2026-12-24）：/admin 富文本，队列与平台配置两分区
默认折叠，队列按钮在 inline keyboard；替代 /gpause /gresume /gstop /status。
"""

import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

from pyrogram.types import InputRichBlockDetails

from i18n import t_
from plugins.admin import handlers as admin_handlers
from plugins.admin.render import build_home, queue_keyboard
from plugins.parse.queue import queue_status_text

ROOT = Path(__file__).resolve().parent.parent


def _callbacks(blocks: list) -> list[str]:
    out = []
    for b in blocks:
        for btn in getattr(b, "buttons", None) or []:
            if btn.callback_data:
                out.append(btn.callback_data)
    return out


def test_home_panel_folded_sections_and_inline_keyboard() -> None:
    _t = t_[None]
    page = build_home(_t, queue_text=queue_status_text(_t))
    assert "管理员设置" in str(page.blocks[0].text)
    details = [b for b in page.blocks if isinstance(b, InputRichBlockDetails)]
    # 队列、平台配置两分区默认折叠（平台内还有全局默认代理折叠块）
    assert len(details) >= 2
    assert all(b.is_open is False for b in details[:2])
    assert "解析队列" in str(details[0].summary)
    assert "队列状态" in str(details[0].blocks)
    assert "平台配置" in str(details[1].summary)
    # 平台配置入口在折叠区内
    inner = _callbacks(details[1].blocks)
    assert "adm|export" in inner
    # 队列按钮不在富文本里，在 inline keyboard
    rich_cbs = _callbacks(page.blocks)
    assert not any(c.startswith("adm|q") for c in rich_cbs)
    kb = queue_keyboard(_t)
    kb_cbs = [b.callback_data for row in kb.inline_keyboard for b in row]
    for act in ("qpause", "qresume", "qstop", "qrefresh", "done"):
        assert f"adm|{act}" in kb_cbs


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
