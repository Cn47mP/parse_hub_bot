# /raw 多文件一条消息 + /zip 真 zip（用户真机反馈后改）。
import asyncio
from types import SimpleNamespace
from typing import Any, cast

import plugins.parse.sender_modes as sender_modes
from repo.settings import SettingsConfig


class _Reporter:
    async def report(self, text: str) -> None:
        pass

    async def report_error(self, stage: str, error: Exception) -> None:
        raise AssertionError(error)

    async def dismiss(self) -> None:
        pass


def test_send_raw_multi_caption_on_first_doc(monkeypatch, tmp_path):
    monkeypatch.setattr(sender_modes, "build_caption", lambda *a, **k: "CAP")
    files = []
    for name in ("a.jpg", "b.jpg", "c.jpg"):
        f = tmp_path / name
        f.write_bytes(b"x")
        files.append(f)
    result = SimpleNamespace(
        parse_result=SimpleNamespace(media=[]),
        processed_list=[
            SimpleNamespace(output_paths=[f], source=SimpleNamespace(path=f)) for f in files
        ],
        cleanup=lambda: None,
    )
    groups: list = []
    texts: list = []

    class _Sender:
        config = SettingsConfig()

        async def upload_document(self):
            pass

        async def media_group(self, batch):
            groups.append(batch)
            return [SimpleNamespace() for _ in batch]

        async def text_no_preview(self, text):
            texts.append(text)

    ok = asyncio.run(
        sender_modes.send_raw(
            cast(Any, _Sender()), cast(Any, result), cast(Any, _Reporter()),
            _t=cast(Any, lambda s: s),
        )
    )
    assert ok is True
    assert len(groups) == 1 and len(groups[0]) == 3
    assert groups[0][0].caption == "CAP"
    assert all(not d.caption for d in groups[0][1:])
    assert texts == []  # 不再单独发文本消息
