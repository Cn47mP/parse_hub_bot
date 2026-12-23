# 审计第四批补测：轮播链 / image_download / send_multi / pipeline / cache / retry。
import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from parsehub.types import ImageParseResult, ImageRef, VideoRef
from pyrogram.types import InputMediaPhoto

from parsers.fork_xhs import (
    ForkXhsVideoParseResult,
    extract_initial_state,
    raw_image_url,
    slideshow_urls_from_note,
)
from services.cache import CACHE_POLICY_VERSION, CacheEntry, CacheParseResult, PersistentCache, TTLCache
from services.image_download import download_images_parallel
from services.pipeline import ParsePipeline
from utils.retry import retry_async

# --- fork_xhs 自有提取 -------------------------------------------------------


def test_extract_initial_state_and_slideshow_urls():
    note = {
        "imageList": [
            {"urlDefault": "https://sns-webpic.xhscdn.com/20260101/" + "a" * 32 + "/trace1!nd_dft_wlteh_jpg_3"},
            {"url": "https://sns-webpic.xhscdn.com/" + "b" * 32 + "/trace2"},
            {"no_url": True},
            "junk",
        ]
    }
    state = {"note": {"firstNoteId": "n1", "noteDetailMap": {"n1": {"note": note}}}}
    html = f"<script>window.__INITIAL_STATE__={json.dumps(state)};</script><p>x</p>"
    data = extract_initial_state(html)
    urls = slideshow_urls_from_note(data["note"]["noteDetailMap"]["n1"]["note"])
    assert urls == [
        "https://sns-img-hw.xhscdn.com/trace1?imageView2/format/jpg",
        "https://sns-img-hw.xhscdn.com/trace2?imageView2/format/jpg",
    ]
    assert raw_image_url("https://ci.xiaohongshu.com/plain/path") == (
        "https://sns-img-hw.xhscdn.com/plain/path?imageView2/format/jpg"
    )
    with pytest.raises(ValueError):
        extract_initial_state("<html>no state</html>")


def test_fork_xhs_result_subclass_field():
    r = ForkXhsVideoParseResult(
        title="t", video=VideoRef(url="https://x/v.mp4"), slideshow_image_urls=["u1", "u2", "u3"]
    )
    assert r.slideshow_image_urls == ["u1", "u2", "u3"]
    assert r.title == "t"


# --- pipeline 轮播转换 / 跳过判定 -------------------------------------------


def _pipeline(**overrides) -> ParsePipeline:
    kwargs = {
        "singleflight": False,
        "skip_media_processing": False,
        "slideshow_keep_music": False,
        "t": lambda s: s,
    }
    kwargs.update(overrides)
    reporter = SimpleNamespace(
        report=lambda text: asyncio.sleep(0),
        report_error=lambda stage, e: asyncio.sleep(0),
        dismiss=lambda: asyncio.sleep(0),
    )
    return ParsePipeline("https://xhslink.com/o/x", "https://xhslink.com/o/x", reporter, **kwargs)


def _slideshow_result() -> ForkXhsVideoParseResult:
    r = ForkXhsVideoParseResult(
        title="轮播",
        video=VideoRef(url="https://x/v.mp4"),
        content="c",
        slideshow_image_urls=[f"https://img/{i}.jpg" for i in range(15)],
    )
    r.raw_url = "https://www.rednote.com/discovery/item/abc"
    return r


def test_pipeline_slideshow_convert_and_keep_music():
    converted = _pipeline()._maybe_convert_slideshow(_slideshow_result())
    assert isinstance(converted, ImageParseResult)
    assert len(converted.media) == 15
    assert converted.raw_url.endswith("/abc")

    kept = _pipeline(slideshow_keep_music=True)._maybe_convert_slideshow(_slideshow_result())
    assert isinstance(kept, ForkXhsVideoParseResult)

    plain = ImageParseResult(photo=[ImageRef(url="https://img/1.jpg")])
    assert _pipeline()._maybe_convert_slideshow(plain) is plain


def test_pipeline_skip_download_threshold():
    result = ImageParseResult(photo=[ImageRef(url=f"https://img/{i}.jpg") for i in range(5)])
    assert _pipeline(skip_download_threshold=3)._should_skip_download(result) is True
    assert _pipeline(skip_download_threshold=10)._should_skip_download(result) is False
    assert _pipeline()._should_skip_download(result) is False


# --- image_download 单图重试 --------------------------------------------------


def test_image_download_retries_single_image(tmp_path: Path, monkeypatch):
    attempts: dict[str, int] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        key = str(request.url)
        attempts[key] = attempts.get(key, 0) + 1
        if "flaky" in key and attempts[key] < 3:
            raise httpx.ConnectError("reset", request=request)
        import io

        from PIL import Image

        buf = io.BytesIO()
        Image.new("RGB", (10, 10)).save(buf, "JPEG")
        return httpx.Response(200, content=buf.getvalue())

    transport = httpx.MockTransport(handler)
    real_client = httpx.AsyncClient

    def fake_client(**kwargs):
        kwargs.pop("proxy", None)
        return real_client(transport=transport, **kwargs)

    monkeypatch.setattr("services.image_download.httpx.AsyncClient", fake_client)
    refs = [
        ImageRef(url="https://img/flaky.jpg", ext="jpg", width=10, height=10),
        ImageRef(url="https://img/ok.jpg", ext="jpg", width=10, height=10),
    ]
    result = asyncio.run(download_images_parallel(refs, tmp_path, "album"))
    assert len(result.media) == 2
    assert attempts["https://img/flaky.jpg"] == 3
    assert attempts["https://img/ok.jpg"] == 1
    result.delete()


def test_image_download_gives_up_after_retries(tmp_path: Path, monkeypatch):
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("reset", request=request)

    transport = httpx.MockTransport(handler)
    real_client = httpx.AsyncClient
    monkeypatch.setattr(
        "services.image_download.httpx.AsyncClient",
        lambda **kw: real_client(transport=transport, **{k: v for k, v in kw.items() if k != "proxy"}),
    )
    monkeypatch.setattr("utils.retry.asyncio.sleep", lambda *_: asyncio.sleep(0))
    with pytest.raises(RuntimeError, match="第 1 张图下载失败"):
        asyncio.run(
            download_images_parallel([ImageRef(url="https://img/x.jpg", ext="jpg")], tmp_path, "album")
        )
    assert not (tmp_path / "album").exists()


# --- send_multi 分批 / 部分失败补发 -------------------------------------------


class _FakeSender:
    def __init__(self, fail_on_call: int | None = None):
        self.calls: list[list] = []
        self.fail_on_call = fail_on_call

    async def upload_photo(self):
        pass

    async def upload_document(self):
        pass

    async def media_group(self, batch):
        self.calls.append(list(batch))
        if self.fail_on_call is not None and len(self.calls) == self.fail_on_call:
            raise RuntimeError("flood")
        return [
            SimpleNamespace(photo=SimpleNamespace(file_id=f"fid-{len(self.calls)}-{i}"), video=None,
                            animation=None, document=None, audio=None)
            for i, _ in enumerate(batch)
        ]


def test_send_multi_batches_of_ten():
    from plugins.parse.sender_media import send_multi

    sender = _FakeSender()
    photos = [InputMediaPhoto(media=f"/tmp/{i}.jpg") for i in range(15)]
    media_list = asyncio.run(send_multi(sender, photos, [], "cap", [], _t=lambda s: s))
    assert [len(c) for c in sender.calls] == [10, 5]
    assert media_list is not None and len(media_list) == 15


def test_send_multi_partial_failure_only_resends_remaining():
    from plugins.parse.sender_media import send_multi

    sender = _FakeSender(fail_on_call=2)
    photos = [InputMediaPhoto(media=f"/tmp/{i}.jpg") for i in range(15)]
    result = asyncio.run(send_multi(sender, photos, [], "cap", [], _t=lambda s: s))
    assert result is None  # 补发路径不写缓存
    # 第 1 批 10 张成功；第 2 批失败后只补发剩余 5 张（document）
    assert [len(c) for c in sender.calls] == [10, 5, 5]


# --- cache 本体 ----------------------------------------------------------------


def test_ttl_cache_expiry_and_pop():
    async def _run():
        cache = TTLCache(ttl=0.05, maxsize=2)
        await cache.set("a", 1)
        assert await cache.get("a") == 1
        await asyncio.sleep(0.06)
        assert await cache.get("a") is None
        await cache.set("b", 2)
        assert await cache.pop("b") == 2
        assert await cache.pop("b") is None

    asyncio.run(_run())


def test_persistent_cache_roundtrip_and_version(tmp_path: Path, monkeypatch):
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    import services.cache as cache_mod
    from db.base import Base

    async def _run():
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path}/c.db")
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        maker = async_sessionmaker(engine, expire_on_commit=False)

        from contextlib import asynccontextmanager

        @asynccontextmanager
        async def fake_get_session():
            async with maker() as session:
                yield session
                await session.commit()

        monkeypatch.setattr(cache_mod, "get_session", fake_get_session)
        cache = PersistentCache()
        entry = CacheEntry(parse_result=CacheParseResult(title="t"))
        await cache.set("https://example.com/x", entry)
        got = await cache.get("https://example.com/x")
        assert got is not None and got.version == CACHE_POLICY_VERSION and got.parse_result.title == "t"
        # 旧版本条目读时失效
        entry.version = CACHE_POLICY_VERSION - 1
        from repo.cache import CacheRepo

        async with maker() as session:
            await CacheRepo(session).upsert(
                key=PersistentCache._make_key("https://example.com/y"),
                url="https://example.com/y",
                entry_json=entry.model_dump(mode="json"),
                accessed_at=PersistentCache._now(),
            )
            await session.commit()
        assert await cache.get("https://example.com/y") is None
        await cache.remove("https://example.com/x")
        assert await cache.get("https://example.com/x") is None
        await engine.dispose()

    asyncio.run(_run())


# --- retry helper ---------------------------------------------------------------


def test_retry_async_backoff_and_predicate(monkeypatch):
    sleeps: list[float] = []

    async def fake_sleep(seconds: float):
        sleeps.append(seconds)

    monkeypatch.setattr("utils.retry.asyncio.sleep", fake_sleep)
    calls = 0

    async def flaky() -> str:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise ValueError("boom")
        return "ok"

    assert asyncio.run(retry_async(flaky, attempts=3, delay=(1.0, 2.0, 3.0))) == "ok"
    assert sleeps == [1.0, 2.0]

    async def always_fail() -> str:
        raise KeyError("nope")

    with pytest.raises(KeyError):
        asyncio.run(retry_async(always_fail, attempts=3, retryable=lambda e: isinstance(e, ValueError)))
    assert sleeps == [1.0, 2.0]  # 不可重试异常不等待
