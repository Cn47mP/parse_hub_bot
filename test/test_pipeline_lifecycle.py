# 回归测试：2026-12-10 实测，步骤 2 拆分把 run_pipeline 单独抽出后，
# 在 with ParsePipeline 内 return，__exit__ 提前删了下载目录，
# 分发时文件已不存在：cv2 打不开、pyrogram 报 Failed to decode，
# 自 e2ce50f 部署起全部媒体发送失败（缓存发送不受影响）。
# 修复：run_pipeline 不进 with，调用方在分发完成后 with pipeline: 包住。
import asyncio
from pathlib import Path
from types import SimpleNamespace

from plugins.parse.parse_flow import run_pipeline
from services.pipeline import PipelineResult


def test_run_pipeline_keeps_files_until_dispatch(tmp_path, monkeypatch):
    out = tmp_path / "dl"
    out.mkdir()
    (out / "v.mp4").write_bytes(b"x")
    calls: list[str] = []

    class FakePipeline:
        def __init__(self, *args, **kwargs):
            self._result = None
            self.waited = False

        async def run(self):
            self._result = PipelineResult(parse_result=object(), output_dir=out)
            return self._result

        def finish(self):
            calls.append("finish")

        def cleanup(self):
            calls.append("cleanup")
            if self._result is not None:
                self._result.cleanup()

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            self.finish()
            self.cleanup()

    monkeypatch.setattr("plugins.parse.parse_flow.ParsePipeline", FakePipeline)
    req = SimpleNamespace(url="https://example.com/x", t_=lambda s: s)
    options = SimpleNamespace(
        singleflight=True,
        skip_media_processing=False,
        gif_only_skip_download_count_threshold=0,
        save_metadata=False,
    )

    pipeline, result, waited = asyncio.run(
        run_pipeline(req, object(), "https://example.com/x", options, None)
    )
    assert result is not None
    assert waited is False
    # 回归断言：run_pipeline 返回时文件必须还在，清理只能发生在分发之后
    assert (out / "v.mp4").exists()
    assert calls == []

    with pipeline:
        assert (out / "v.mp4").exists()

    assert not out.exists()
    assert calls == ["finish", "cleanup"]
