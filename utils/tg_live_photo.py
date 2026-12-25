"""Telegram 实况照片(live photo)发送。

pyrogram 2.x 自带的 InputMediaLivePhoto.write 在"本地文件"分支里把
InputMediaUploadedPhoto 的 video 字段传成了 InputFile（该字段类型是
InputDocument），服务器回 400 FILE_REFERENCE_COVER_EXPIRED。

这里按官方客户端的做法来：
1. messages.UploadMedia 先上传动的那段视频，拿到 MessageMediaDocument →
   转成 InputDocument（带 access_hash / file_reference）；
2. messages.SendMedia / SendMultiMedia 发送
   InputMediaUploadedPhoto(file=静态照片, video=该 InputDocument, live_photo=True)。

相册(multi)另有一条硬性要求：SendMultiMedia 里的 media 必须是**已上传的引用**，
直接塞 InputMediaUploadedPhoto(file=...) 会回 400 MEDIA_INVALID。所以多张时
照片也要先 UploadMedia 拿到 InputPhoto，再用 InputMediaPhoto(id=..., video=..., live_photo=True)。
"""

from __future__ import annotations

import asyncio
import os
import shutil
import sys
import tempfile
from collections.abc import Awaitable, Callable, Sequence
from functools import partial
from pathlib import Path
from typing import Any

from pyrogram import Client, raw, utils

from log import logger
from utils.helpers import PartialSendError, gather_cancel_others, run_subprocess

logger = logger.bind(name="LivePhoto")

# invoke 包装：调用方注入 flood_retry（全局冷却+等待上限），
# utils 层不反向 import plugins 层避免循环依赖（批次 C #2）。
InvokeFn = Callable[[Callable[[], Awaitable[Any]]], Awaitable[Any]]


async def _plain_invoke(fn: Callable[[], Awaitable[Any]]) -> Any:
    return await fn()

# ffmpeg/ffprobe 可执行文件路径（与 utils/media_processing_unit.py 同款逻辑：
# Windows 必须给完整路径，Linux 用 shutil.which 解析成绝对路径）。
if sys.platform == "win32":
    _FFMPEG = r"C:\ffmpeg\bin\ffmpeg.exe"
    _FFPROBE = r"C:\ffmpeg\bin\ffprobe.exe"
else:
    _FFMPEG = shutil.which("ffmpeg") or "ffmpeg"
    _FFPROBE = shutil.which("ffprobe") or "ffprobe"


async def _probe_live_video(path: str | Path):
    """probe 实况视频段；探测失败返回 None（调用方 fail-open 原样发送）。

    复用 media_probe 的 memo 化 probe_file，只用既有 ProbeResult 字段
    （format_name/video_codec/audio_codec/audio_channels/duration）。
    """
    from utils.media_probe import probe_file

    try:
        result = await probe_file(Path(path))
    except Exception:
        return None
    if not result.format_name:
        return None
    return result


async def _has_audio_stream(path: str | Path) -> bool:
    """探测文件是否有音频流。

    探测失败（ffprobe 无输出/文件缺失损坏）时 fail-open 返回 True，
    避免把带真实音频的视频误判成无音轨。
    """
    result = await _probe_live_video(path)
    if result is None:
        return True
    return bool(result.audio_codec)


def _needs_normalize(path: Path, probe) -> bool:
    """实况视频段是否需要规范化为 h264+aac mp4（批次 D #16）。

    触发：视频非 h264、音频非 aac（opus/ac3/mp3 等）、aac 声道 >2、
    无音轨、容器非 mp4。容器判定：ffprobe 对 mp4 与 mov 都报
    format_name="mov,mp4,m4a,3gp,3g2,mj2" 分不开，format_name 不含
    mp4（如 matroska/webm）判非 mp4，另以 .mov/.qt 后缀识别 mov；
    已是 h264+aac+mp4 直通不转。
    """
    if probe.video_codec != "h264":
        return True
    if probe.video_pix_fmt and probe.video_pix_fmt not in {"yuv420p", "yuvj420p"}:
        return True
    from utils.media_probe import audio_can_copy

    if not probe.audio_codec or not audio_can_copy(probe):
        return True
    if "mp4" not in {t.strip() for t in probe.format_name.split(",")}:
        return True
    if path.suffix.lower() in {".mov", ".qt"}:
        return True
    return False


async def _valid_normalized(dst: str | Path) -> bool:
    """规范化产物校验：存在、非空、probe 时长 >0 才算成功。

    mkstemp 预创建的空文件不算成功（ffmpeg rc=0 但没写出东西时
    旧逻辑靠 exists() 误判成功，批次 D #16）。
    """
    dst_path = Path(dst)
    try:
        if not dst_path.is_file() or dst_path.stat().st_size <= 0:
            return False
    except OSError:
        return False
    result = await _probe_live_video(dst_path)
    return bool(result and result.duration and result.duration > 0)


async def _run_ffmpeg_normalize(cmd: list[str], dst: str | Path, what: str) -> bool:
    """跑规范化 ffmpeg 并校验产物；失败返回 False（调用方原样发送）。

    取消（CancelledError）不吞：run_subprocess 先 kill 回收 ffmpeg
    再抛，临时文件由 _ensure_audio_track 清理。
    """
    try:
        rc, _, stderr = await run_subprocess(
            cmd, timeout=120, stdout=asyncio.subprocess.DEVNULL
        )
    except TimeoutError:
        return False
    except OSError:
        return False
    if rc != 0:
        logger.warning(f"{what}失败(原样发送): error={stderr.decode(errors='ignore').strip()}")
        return False
    if not await _valid_normalized(dst):
        logger.warning(f"{what}产物无效(原样发送): dst={dst}")
        return False
    return True


async def _mux_silent_audio(src: str | Path, dst: str | Path) -> bool:
    """给无音轨视频混一条静音 AAC 音轨；视频流原样 copy，不重编码。

    成功（产物存在非空且时长>0）返回 True；失败返回 False
    （调用方原样返回源文件，绝不阻断发送）。
    """
    return await _run_ffmpeg_normalize(
        [_FFMPEG,
        "-y",
        "-v",
        "error",
        "-i",
        str(src),
        "-f",
        "lavfi",
        "-i",
        "anullsrc=channel_layout=stereo:sample_rate=44100",
        "-map",
        "0:V:0",
        "-map",
        "1:a:0",
        "-shortest",
        "-c:v",
        "copy",
        "-c:a",
        "aac",
        "-ac",
        "2",
        "-movflags",
        "+faststart",
        str(dst)],
        dst,
        "补静音音轨",
    )


async def _normalize_live_video(src: Path, dst: Path, probe) -> bool:
    """把实况视频段规范化为 h264+aac(-ac 2)+faststart mp4。

    视频已是 h264 时 copy 不重编码（只换容器/转音频）；非 h264 才
    libx264 重编码（yuv420p 保证兼容）。有音轨转 aac，无音轨补静音。
    成功返回 True；失败返回 False（调用方删临时文件原样发送）。
    """
    if probe.video_codec == "h264":
        video_args = ["-c:v", "copy"]
    else:
        video_args = [
            "-vf", "scale=trunc(iw/2)*2:trunc(ih/2)*2",  # yuv420p 要求偶数宽高
            "-c:v", "libx264", "-preset", "veryfast", "-crf", "18",
            "-pix_fmt", "yuv420p", "-profile:v", "high",
        ]
    if probe.audio_codec:
        cmd = [
            _FFMPEG, "-y", "-v", "error",
            "-i", str(src),
            "-map", "0:V:0",
            "-map", "0:a:0",
            *video_args,
            "-c:a", "aac", "-ac", "2", "-b:a", "128k",
            "-movflags", "+faststart",
            str(dst),
        ]
    else:
        cmd = [
            _FFMPEG, "-y", "-v", "error",
            "-i", str(src),
            "-f", "lavfi",
            "-i", "anullsrc=channel_layout=stereo:sample_rate=44100",
            "-map", "0:V:0",
            "-map", "1:a:0",
            "-shortest",
            *video_args,
            "-c:a", "aac", "-ac", "2",
            "-movflags", "+faststart",
            str(dst),
        ]
    return await _run_ffmpeg_normalize(cmd, dst, "实况视频段规范化")


async def _ensure_audio_track(path: str | Path) -> Path:
    """保证实况视频段是 Telegram 能收的 h264+aac mp4 且带音轨。

    无音轨会报 400 VIDEO_INVALID；非 h264/非 aac/非 mp4 容器同样
    可能被拒或不播放，统一在这里规范化为 h264+aac+faststart mp4
    临时文件（批次 D #16）。已是 h264+aac+mp4 直通；探测失败
    fail-open 原样返回（不阻断发送）；规范化失败删临时文件原样返回。
    调用方用完后必须删除与原路径不同的返回文件。
    """
    src = Path(path)
    probe = await _probe_live_video(src)
    if probe is None:
        return src
    if not _needs_normalize(src, probe):
        return src
    fd, tmp_name = tempfile.mkstemp(prefix="livephoto_norm_", suffix=".mp4")
    os.close(fd)
    tmp = Path(tmp_name)
    try:
        ok = await _normalize_live_video(src, tmp, probe)
    except BaseException:
        # 取消等异常路径也要清临时文件，不能留孤儿 tmp（批次 D #16）
        tmp.unlink(missing_ok=True)
        raise
    if ok:
        logger.info(
            f"实况视频段已规范化为 h264+aac mp4: src={src}, "
            f"format={probe.format_name}, vcodec={probe.video_codec}, "
            f"acodec={probe.audio_codec or '无'}"
        )
        return tmp
    tmp.unlink(missing_ok=True)
    return src


def _batched(seq: Sequence, n: int):
    """把序列按 n 个一组切分（SendMultiMedia 单次最多 10 条）。"""
    for i in range(0, len(seq), n):
        yield seq[i : i + n]



async def _upload_photo(
    client: Client,
    peer: raw.base.InputPeer,
    path: str | Path,
    *,
    invoke: InvokeFn = _plain_invoke,
    business_connection_id: str | None = None,
) -> raw.types.InputPhoto:
    uploaded = await invoke(
        partial(
            client.invoke,
            raw.functions.messages.UploadMedia(
                peer=peer,
                media=raw.types.InputMediaUploadedPhoto(file=await client.save_file(str(path))),
                business_connection_id=business_connection_id,
            ),
            business_connection_id=business_connection_id,
        )
    )
    photo = uploaded.photo
    return raw.types.InputPhoto(
        id=photo.id,
        access_hash=photo.access_hash,
        file_reference=photo.file_reference,
    )


async def _upload_video(
    client: Client,
    peer: raw.base.InputPeer,
    path: str | Path,
    *,
    width: int = 0,
    height: int = 0,
    duration: int = 3,
    invoke: InvokeFn = _plain_invoke,
    business_connection_id: str | None = None,
) -> raw.types.InputDocument:
    # 实况视频段必须带音轨且为 h264+aac mp4（B 站 dyn_video 等无音轨源
    # 会报 400 VIDEO_INVALID）：上传前统一在这里规范化，所有平台的实况
    # 都走这一个入口，不再按平台单打。规范化后 mime video/mp4 名实相符。
    # _ensure_audio_track 取消时自清临时文件；其后 save_file/invoke
    # 取消由下面 finally 清理（批次 D #16）。
    upload_path = await _ensure_audio_track(path)
    try:
        uploaded = await invoke(
            partial(
                client.invoke,
                raw.functions.messages.UploadMedia(
                    peer=peer,
                    business_connection_id=business_connection_id,
                    media=raw.types.InputMediaUploadedDocument(
                    mime_type="video/mp4",
                    file=await client.save_file(str(upload_path)),
                    attributes=[
                        raw.types.DocumentAttributeVideo(
                            duration=max(1, min(10, int(duration or 3))),
                            w=int(width or 0),
                            h=int(height or 0),
                            supports_streaming=True,
                        )
                    ],
                    ),
                ),
                business_connection_id=business_connection_id,
            )
        )
    finally:
        if upload_path != Path(path):
            upload_path.unlink(missing_ok=True)
    doc = uploaded.document
    return raw.types.InputDocument(id=doc.id, access_hash=doc.access_hash, file_reference=doc.file_reference)


async def _build_media(
    client: Client,
    peer: raw.base.InputPeer,
    photo: str | Path,
    video: str | Path,
    *,
    width: int = 0,
    height: int = 0,
    duration: int = 3,
    invoke: InvokeFn = _plain_invoke,
    business_connection_id: str | None = None,
) -> raw.types.InputMediaUploadedPhoto:
    doc, photo_file = await gather_cancel_others(
        _upload_video(
            client, peer, video, width=width, height=height, duration=duration,
            invoke=invoke, business_connection_id=business_connection_id,
        ),
        client.save_file(str(photo)),
    )
    return raw.types.InputMediaUploadedPhoto(
        file=photo_file,
        video=doc,
        live_photo=True,
    )


async def _build_album_media(
    client: Client,
    peer: raw.base.InputPeer,
    photo: str | Path,
    video: str | Path | None,
    *,
    width: int = 0,
    height: int = 0,
    duration: int = 3,
    invoke: InvokeFn = _plain_invoke,
    business_connection_id: str | None = None,
) -> raw.types.InputMediaPhoto:
    if not video:
        photo_ref = await _upload_photo(
            client, peer, photo, invoke=invoke, business_connection_id=business_connection_id
        )
        return raw.types.InputMediaPhoto(id=photo_ref)
    # 照片与视频段并行上传
    photo_ref, doc = await gather_cancel_others(
        _upload_photo(client, peer, photo, invoke=invoke, business_connection_id=business_connection_id),
        _upload_video(
            client, peer, video, width=width, height=height, duration=duration,
            invoke=invoke, business_connection_id=business_connection_id,
        ),
    )
    return raw.types.InputMediaPhoto(id=photo_ref, video=doc, live_photo=True)


def _duration_seconds(duration_ms: int | None) -> int:
    if not duration_ms:
        return 3
    return max(1, min(10, round(int(duration_ms) / 1000)))


async def send_live_photos(
    client: Client,
    chat_id: int | str,
    items: Sequence[tuple[Path, Path | None, int, int, int]],
    *,
    caption: str = "",
    reply_to: raw.base.InputReplyTo | None = None,
    business_connection_id: str | None = None,
    invoke: InvokeFn = _plain_invoke,
) -> list[int]:
    """items: (静态图路径, 动图视频路径或 None, width, height, duration_ms)；返回消息 id 列表。

    reply_to/business_connection_id 与其他发送路径一致透传（话题/
    回复/业务连接，批次 C #2）：raw SendMedia/SendMultiMedia 的
    reply_to 字段、Client.invoke 的 business_connection_id 参数
    均已核 kurigram 源码。invoke 由调用方注入 flood_retry。
    """
    peer = await client.resolve_peer(chat_id)
    # caption 是 build_caption 产出的 markdown/HTML 混排文本, 必须过一遍解析器
    # 换成纯文本 + entities, 否则频道里会直接显示 ** 和 <a href> 这些标记
    parsed = await utils.parse_text_entities(client, caption or "", None, None)
    text = parsed["message"]
    entities = parsed["entities"]

    if len(items) == 1 and items[0][1]:
        photo, video, width, height, duration = items[0]
        media = await _build_media(
            client, peer, photo, video, width=width, height=height, duration=_duration_seconds(duration),
            invoke=invoke, business_connection_id=business_connection_id,
        )
        result = await invoke(
            partial(
                client.invoke,
                raw.functions.messages.SendMedia(
                    peer=peer,
                    media=media,
                    message=text,
                    entities=entities,
                    random_id=client.rnd_id(),
                    reply_to=reply_to,
                ),
                business_connection_id=business_connection_id,
            )
        )
        ids: list[int] = []
        for update in result.updates:
            message = getattr(update, "message", None)
            if message is not None and getattr(message, "id", None):
                ids.append(message.id)
    else:
        # 相册模式：可混合「普通照片」与「实况照片」；SendMultiMedia 单次最多 10 条，按批发送
        ids = []
        first = True
        # 相册内并行上传（限 4 路防 FloodWait），gather 保序，相册顺序不变
        upload_semaphore = asyncio.Semaphore(4)

        async def build_one(item: tuple[Path, Path | None, int, int, int]) -> raw.types.InputMediaPhoto:
            photo, video, width, height, duration = item
            async with upload_semaphore:
                return await _build_album_media(
                    client, peer, photo, video, width=width, height=height, duration=_duration_seconds(duration),
                    invoke=invoke, business_connection_id=business_connection_id,
                )

        sent_items = 0
        for batch in _batched(items, 10):
            try:
                medias = await gather_cancel_others(*(build_one(item) for item in batch))
            except Exception as e:
                if sent_items:
                    raise PartialSendError(f"实况相册部分发送后失败: {e}", sent_count=sent_items) from e
                raise
            multi: list[raw.types.InputSingleMedia] = []
            for media in medias:
                multi.append(
                    raw.types.InputSingleMedia(
                        media=media,
                        random_id=client.rnd_id(),
                        message=text if first else "",
                        entities=entities if first else None,
                    )
                )
                first = False
            try:
                result = await invoke(
                    partial(
                        client.invoke,
                        raw.functions.messages.SendMultiMedia(
                            peer=peer, multi_media=multi, reply_to=reply_to
                        ),
                        business_connection_id=business_connection_id,
                    )
                )
            except Exception as e:
                if sent_items:
                    raise PartialSendError(f"实况相册部分发送后失败: {e}", sent_count=sent_items) from e
                raise
            sent_items += len(batch)
            for update in result.updates:
                message = getattr(update, "message", None)
                if message is not None and getattr(message, "id", None):
                    ids.append(message.id)

    logger.info(f"实况照片发送完成: {len(ids)} 条")
    return ids
