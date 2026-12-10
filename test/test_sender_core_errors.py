# 回归测试：步骤 2 拆分 sender.py 时，pyrogram.errors 的 import
# 只留在了 reporters.py，sender_core.py 丢了
# FloodWait/SlowmodeWait/Forbidden/WebpageCurlFailed/WebpageMediaEmpty。
# 这些名字只在 except 分支里出现，正常发送走不到，测试全绿也发现不了；
# 2026-12-10 生产实测才暴露：发送一抛错就变成 NameError，原始错误被盖掉。
import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from pyrogram.errors import FloodWait, Forbidden, WebpageCurlFailed

from plugins.parse.sender_core import MessageSender
from repo.settings import SettingsConfig


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    async def _fast(*args, **kwargs):
        return None

    monkeypatch.setattr(asyncio, "sleep", _fast)


def test_send_retries_on_flood_wait():
    calls = {"n": 0}

    async def _flaky():
        calls["n"] += 1
        if calls["n"] == 1:
            raise FloodWait(0)
        return "ok"

    assert asyncio.run(MessageSender._send(_flaky)) == "ok"
    assert calls["n"] == 2


def test_send_raises_forbidden_without_name_error():
    async def _denied():
        raise Forbidden("bot blocked")

    with pytest.raises(Forbidden):
        asyncio.run(MessageSender._send(_denied))


class _FakeMessage:
    """answer_video 第一次抛 WebpageCurlFailed，第二次成功。"""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def answer_video(self, video: Any, **kwargs: Any) -> Any:
        self.calls.append({"video": video, **kwargs})
        if len(self.calls) == 1:
            raise WebpageCurlFailed()
        return SimpleNamespace(id=1)


def test_streaming_video_falls_back_without_cover():
    sender = MessageSender(
        cli=cast(Any, None),
        msg=cast(Any, _FakeMessage()),
        config=SettingsConfig(reply_msg=False),
    )
    asyncio.run(
        sender.streaming_video_with_cover_fallback(
            "/tmp/v.mp4", caption="c", thumb="/tmp/t.jpg", duration=3, width=1080, height=1920
        )
    )
    assert len(sender.msg.calls) == 2
    assert sender.msg.calls[0]["thumb"] == "/tmp/t.jpg"
    assert sender.msg.calls[1].get("thumb") is None


def test_no_undefined_names_in_split_modules():
    """拆分后的模块不得引用未 import/定义的顶层名字。

    白名单：无。except ... as e / PEP 695 泛型参数 T 都按 AST 结构
    正确收集（ExceptHandler.name、TypeVar.name），不再是漏报来源。
    """
    import ast
    import builtins

    builtins_names = set(dir(builtins))
    root = Path(__file__).parent.parent
    for rel in [
        *sorted((root / "plugins" / "parse").glob("*.py")),
        *sorted((root / "utils").glob("media_*.py")),
        *sorted((root / "services").glob("*.py")),
    ]:
        tree = ast.parse(rel.read_text())
        defined: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                defined.add(node.name)
            elif isinstance(node, ast.Import):
                defined.update(a.name.split(".")[0] for a in node.names)
            elif isinstance(node, ast.ImportFrom):
                defined.update(a.asname or a.name for a in node.names)
            elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
                defined.add(node.id)
            elif isinstance(node, ast.arg):
                defined.add(node.arg)
            elif isinstance(node, ast.ExceptHandler) and node.name:
                defined.add(node.name)
            elif isinstance(node, ast.TypeVar):
                defined.add(node.name)
            elif isinstance(node, ast.comprehension):
                for t in ast.walk(node):
                    if isinstance(t, ast.Name) and isinstance(t.ctx, ast.Store):
                        defined.add(t.id)
        used = {
            n.id for n in ast.walk(tree) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)
        }
        missing = sorted(used - defined - builtins_names)
        assert not missing, f"{rel.relative_to(root)} 引用了未定义的名字: {missing}"
