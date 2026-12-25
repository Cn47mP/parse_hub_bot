# §15.12 分道与发送保序：图片/实况/动图走图片道，含视频走视频道，两道独立；
# 同一聊天发送串行不穿插；图片缩放/转换质量 100。

import asyncio
from pathlib import Path
from types import SimpleNamespace

from parsehub.types import AniRef, ImageRef, LivePhotoRef, VideoRef
from PIL import Image

from services.lanes import Lane, classify_lane, lanes, send_lock
from utils.media_image import ImageProcessor


def _result(*media: object) -> SimpleNamespace:
    return SimpleNamespace(media=list(media))


def test_classify_lane() -> None:
    assert classify_lane(_result(ImageRef(url="https://x/1.jpg"))) is Lane.IMAGE
    assert classify_lane(_result(LivePhotoRef(url="https://x/1.jpg", video_url="https://x/1.mov"))) is Lane.IMAGE
    assert classify_lane(_result(AniRef(url="https://x/1.gif"))) is Lane.IMAGE
    assert classify_lane(_result(VideoRef(url="https://x/1.mp4"))) is Lane.VIDEO
    # 图文混排含视频 -> 视频道
    assert classify_lane(_result(ImageRef(url="https://x/1.jpg"), VideoRef(url="https://x/1.mp4"))) is Lane.VIDEO
    assert classify_lane(_result()) is Lane.IMAGE


def test_lanes_independent() -> None:
    async def run() -> None:
        lanes.init()
        # 占满视频道，图片道仍可立即进入
        from core import bs

        for _ in range(bs.video_lane_concurrency):
            await lanes.acquire(Lane.VIDEO)
        await asyncio.wait_for(lanes.acquire(Lane.IMAGE), timeout=1)
        lanes.release(Lane.IMAGE)
        for _ in range(bs.video_lane_concurrency):
            lanes.release(Lane.VIDEO)
        assert lanes.status()["video_in_use"] == 0

    asyncio.run(run())


def test_send_lock_serializes_same_chat() -> None:
    async def run() -> None:
        order: list[str] = []

        async def send(name: str, delay: float) -> None:
            async with send_lock(424242):
                order.append(f"{name}-start")
                await asyncio.sleep(delay)
                order.append(f"{name}-end")

        await asyncio.gather(send("a", 0.05), send("b", 0.0))
        # 不穿插：a 完整发完 b 才开始（或反之，取决于抢锁顺序）
        assert order in (
            ["a-start", "a-end", "b-start", "b-end"],
            ["b-start", "b-end", "a-start", "a-end"],
        )

    asyncio.run(run())


def test_downscale_jpeg_quality_100(tmp_path: Path) -> None:
    src = tmp_path / "big.jpg"
    # 噪声图：质量差异在文件体积上明显
    img = Image.effect_noise((3000, 2000), 80).convert("RGB")
    img.save(src, format="JPEG", quality=100)
    proc = ImageProcessor(tmp_path)
    out = proc._downscale_image(src)
    assert out is not None
    with Image.open(out) as resized:
        assert max(resized.size) == 2560
    # 同尺寸 q75 对照，q100 产物应明显更大
    ref = tmp_path / "ref75.jpg"
    with Image.open(out) as resized:
        resized.save(ref, format="JPEG", quality=75)
    assert out.stat().st_size > ref.stat().st_size * 1.5



def test_url_parse_priority() -> None:
    from services.lanes import url_parse_priority

    assert url_parse_priority("https://mp.weixin.qq.com/s/abc")
    assert url_parse_priority("https://www.xiaohongshu.com/explore/abc")
    assert url_parse_priority("https://www.douyin.com/article/123")
    assert url_parse_priority("https://www.douyin.com/note/123")
    assert url_parse_priority("https://www.pixiv.net/artworks/123")
    assert not url_parse_priority("https://www.douyin.com/video/123")
    assert not url_parse_priority("https://www.bilibili.com/video/BV123")


def test_priority_gate_jumps_queue() -> None:
    from services.lanes import _PriorityGate

    async def run() -> None:
        gate = _PriorityGate(1)
        await gate.acquire()  # 占满
        order: list[str] = []

        async def waiter(name: str, priority: bool) -> None:
            await gate.acquire(priority=priority)
            order.append(name)
            gate.release()

        video = asyncio.ensure_future(waiter("video", False))
        await asyncio.sleep(0.01)
        article = asyncio.ensure_future(waiter("article", True))
        await asyncio.sleep(0.01)
        gate.release()
        await asyncio.gather(video, article)
        assert order == ["article", "video"]
        assert gate.in_use == 0

    asyncio.run(run())


def test_send_lock_priority() -> None:
    async def run() -> None:
        order: list[str] = []

        async def send(name: str, delay: float, priority: bool = False) -> None:
            async with send_lock(987654, priority=priority):
                order.append(name)
                await asyncio.sleep(delay)

        first = asyncio.ensure_future(send("video1", 0.05))
        await asyncio.sleep(0.01)
        video2 = asyncio.ensure_future(send("video2", 0.0))
        await asyncio.sleep(0.01)
        article = asyncio.ensure_future(send("article", 0.0, priority=True))
        await asyncio.gather(first, video2, article)
        assert order == ["video1", "article", "video2"]

    asyncio.run(run())


def test_media_priority_ranks():
    from types import SimpleNamespace

    from parsehub.types import ImageRef, VideoRef

    from services.lanes import media_priority

    img = ImageRef(url="https://example.com/a.jpg")
    vid = VideoRef(url="https://example.com/a.mp4")
    assert media_priority(SimpleNamespace(media=[img])) == 0
    assert media_priority(SimpleNamespace(media=[img, img])) == 1
    assert media_priority(SimpleNamespace(media=[vid])) == 2
    assert media_priority(SimpleNamespace(media=[])) == 0
