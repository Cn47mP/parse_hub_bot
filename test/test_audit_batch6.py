# 第六批（性能小件）：上传并发/封面并行与复用/状态合并/ZIP level/
# 大图单次编码/buvid 缓存/分段耗时/依赖与文档。
import asyncio
import inspect
import tarfile
from pathlib import Path

from PIL import Image

from parsers.fork_bilibili import ForkBiliAPI
from plugins.parse.reporters import MessageStatusReporter
from plugins.parse.rich import build_rich_media_blocks
from plugins.parse.sender_core import MessageSender
from repo.settings import SettingsConfig
from services.media import ProcessedMedia
from services.pipeline import ParsePipeline, PipelineResult
from utils.helpers import pack_dir_to_tar_gz
from utils.media_image import ImageProcessor


def test_bot_upload_concurrency():
    import bot as bot_module

    assert "max_concurrent_transmissions=4" in inspect.getsource(bot_module.Bot.__init__)


def test_zip_compresslevel_1(tmp_path, monkeypatch):
    src = tmp_path / "d"
    src.mkdir()
    (src / "a.bin").write_bytes(b"x" * 100)
    seen = {}
    real_open = tarfile.open

    def spy(*args, **kwargs):
        seen.update(kwargs)
        return real_open(*args, **kwargs)

    monkeypatch.setattr("utils.helpers.tarfile.open", spy)
    out = pack_dir_to_tar_gz(src)
    assert seen.get("compresslevel") == 1
    assert out.exists()


def test_buvid_fetched_once(monkeypatch):
    calls = 0

    async def fake_super_get_buvid(self):
        nonlocal calls
        calls += 1
        return ("b3", "b4")

    from parsehub.provider_api.bilibili import BiliAPI

    monkeypatch.setattr(BiliAPI, "get_buvid", fake_super_get_buvid)
    api = ForkBiliAPI.__new__(ForkBiliAPI)

    async def run():
        assert await api.get_buvid() == ("b3", "b4")
        assert await api.get_buvid() == ("b3", "b4")

    asyncio.run(run())
    assert calls == 1


def test_reporter_coalesces_progress():
    sent = []
    gate = asyncio.Event()

    class FakeMsg:
        text = None

        async def edit_text(self, text, **kwargs):
            sent.append(text)
            self.text = text
            await gate.wait()  # 第一条编辑在途，后续进度应合并

        async def delete(self):
            pass

    reporter = MessageStatusReporter.__new__(MessageStatusReporter)
    reporter._cli = None
    reporter._user_msg = None
    reporter._msg = FakeMsg()
    reporter._t = lambda s: s
    reporter._config = SettingsConfig()
    reporter._on_forbidden = None
    reporter._pending = None
    reporter._worker = None
    reporter._closed = False

    async def run():
        await reporter.report("进度0")
        await asyncio.sleep(0)  # worker 开始编辑并堵在 gate
        for i in range(1, 5):
            await reporter.report(f"进度{i}")
        gate.set()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        await reporter.dismiss()  # 等在途收尾 + 停合并
        await reporter.report("迟到进度")  # closed 后忽略

    asyncio.run(run())
    # 第一条在途 + 合并后的最新一条，中间三条不发 RPC
    assert len(sent) == 2
    assert "进度0" in sent[0] and "进度4" in sent[1]


def test_chat_action_fire_and_forget_coalesced():
    calls = []
    gate = asyncio.Event()

    class FakeMsg:
        async def reply_chat_action(self, action):
            calls.append(action)
            await gate.wait()

    sender = MessageSender.__new__(MessageSender)
    object.__setattr__(sender, "msg", FakeMsg())

    async def run():

        # 不等 RPC 完成即返回（gate 未开也不堵）
        await asyncio.wait_for(sender.typing(), timeout=1)
        await asyncio.wait_for(sender.typing(), timeout=1)  # 同类合并
        await asyncio.sleep(0)
        assert len(calls) == 1
        gate.set()
        await asyncio.gather(*list(MessageSender._chat_action_tasks))

    asyncio.run(run())


def test_large_webp_single_encode(tmp_path, monkeypatch):
    src = tmp_path / "big.webp"
    Image.new("RGB", (4000, 2000), "blue").save(src, "WEBP")
    processor = ImageProcessor(tmp_path, logger=lambda *a: None)
    downscale_calls = []
    orig = ImageProcessor._downscale_image

    def spy(self, path, max_side=2560):
        downscale_calls.append(path)
        return orig(self, path, max_side)

    monkeypatch.setattr(ImageProcessor, "_downscale_image", spy)
    result = asyncio.run(processor.process_image(src))
    out = result.output_paths[0]
    assert out.suffix == ".jpg"
    with Image.open(out) as img:
        assert max(img.size) == 2560
    assert downscale_calls == []  # 转换+缩放一次编码，无二次 downscale


def test_long_webp_split_without_jpg(tmp_path):
    src = tmp_path / "long.webp"
    Image.new("RGB", (400, 6000), "green").save(src, "WEBP")
    processor = ImageProcessor(tmp_path, logger=lambda *a: None)
    result = asyncio.run(processor.process_image(src))
    assert len(result.output_paths) > 1
    assert not (tmp_path / "long.jpg").exists()  # 直接原图切割，无 JPG 中间文件


def test_rich_reuses_prepared_covers(tmp_path, monkeypatch):
    from parsehub.types import VideoFile, VideoParseResult, VideoRef

    async def boom(*a, **k):
        raise AssertionError("富媒体不应重复下载封面")

    monkeypatch.setattr("plugins.parse.rich.fetch_thumb", boom)
    video = tmp_path / "v.mp4"
    video.write_bytes(b"\x00")
    ref = VideoRef(url="https://x/v.mp4", thumb_url="https://x/c.jpg", width=720, height=1280, duration=5)
    parse_result = VideoParseResult(title="t", content="", video=ref)
    processed = ProcessedMedia(
        VideoFile(path=str(video), width=720, height=1280, duration=5), [video]
    )
    pr = PipelineResult(
        parse_result=parse_result,
        processed_list=[processed],
        output_dir=tmp_path,
        prepared_covers={"https://x/c.jpg": "/tmp/cover.jpg"},
    )
    blocks = asyncio.run(build_rich_media_blocks(pr, video_cover=True))
    video_block = blocks[0]
    assert video_block.video.thumb == "/tmp/cover.jpg"


def test_pipeline_cover_prefetch_starts_and_awaits(monkeypatch):
    from parsehub.types import VideoParseResult, VideoRef

    started = asyncio.Event()

    async def fake_prefetch(refs, processed, tmpdir):
        started.set()
        return {"https://x/c.jpg": str(Path(tmpdir) / "_cover_0.jpg")}

    monkeypatch.setattr("services.pipeline.prefetch_covers", fake_prefetch)
    pipeline = ParsePipeline.__new__(ParsePipeline)
    pipeline._prefetch_covers_enabled = True
    pipeline._cover_task = None
    pipeline._cover_dir = None
    ref = VideoRef(url="https://x/v.mp4", thumb_url="https://x/c.jpg", width=720, height=1280)
    parse_result = VideoParseResult(title="t", content="", video=ref)

    async def run():
        pipeline._start_cover_prefetch(parse_result)
        assert pipeline._cover_task is not None
        covers = await pipeline._await_covers()
        assert covers and "https://x/c.jpg" in covers
        assert started.is_set()

    asyncio.run(run())
    pipeline._cover_dir.cleanup()


def test_urlextract_declared_and_docs():
    root = Path(__file__).resolve().parent.parent
    assert '"urlextract>=' in (root / "pyproject.toml").read_text()
    assert "ALLOWED_USERS" in (root / "README.md").read_text()
    assert "ALLOWED_USERS" in (root / "README.en.md").read_text()
    env_exa = (root / ".env.exa").read_text()
    assert "空列表=无人可用" in env_exa
    assert "空列表=不限制" not in env_exa
