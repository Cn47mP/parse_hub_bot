from pyrogram.file_id import FileId, FileType
from pyrogram.types import InputMediaDocument, InputMediaPhoto, InputMediaVideo, Message

from services import CacheMedia, CacheMediaType


def split_article_text(text: str, limit: int = 3500) -> list[str]:
    """文章全文按段落切成 TG 单条消息能装下的块。

    首次发送（parse_flow）与缓存补发（sender_cached）共用同一分块，
    两种形态的文本块一致。
    """
    chunks: list[str] = []
    current = ""
    for para in text.split("\n\n"):
        para = para.strip()
        if not para:
            continue
        while len(para) > limit:
            if current:
                chunks.append(current)
                current = ""
            chunks.append(para[:limit])
            para = para[limit:]
        if len(current) + len(para) + 2 > limit:
            chunks.append(current)
            current = para
        else:
            current = f"{current}\n\n{para}" if current else para
    if current:
        chunks.append(current)
    return chunks


def is_thumbnail_file_id(file_id: str | None) -> bool:
    """判断 file_id 是否为 Thumbnail 类型。

    缓存重发封面走 thumb=（首发 thumb 的 file_id 复用，真机验证
    封面保留且自动播放正常）。video_cover= 虽能带 Photo 型封面，
    但真机对照（2026-12-24）证明带 video_cover 的视频自动播放
    不正常，禁用；历史缓存里的 Photo 型封面因此不传，退回 TG
    抽帧保自动播放。解析失败按不可用处理。
    """
    if not file_id:
        return False
    try:
        return FileId.decode(file_id).file_type == FileType.THUMBNAIL
    except Exception:
        return False


def safe_thumb_file_id(file_id: str | None) -> str | None:
    """返回可安全用于 thumb= 重发的 file_id, 不可用则 None。"""
    return file_id if is_thumbnail_file_id(file_id) else None


def _cover_file_id(v) -> str | None:
    """取首发封面的 file_id —— 存 v.thumbs[0]（Thumbnail 型）。

    首发封面走 thumb=, 落在 v.thumbs；缓存存它的 file_id, 重发时
    thumb= 带上即可保留封面且不破坏自动播放。不存 v.video_cover
    （Photo 型）：重发只能经 video_cover= 传，而 video_cover 破坏
    自动播放（2026-12-24 真机对照）。无 thumbs 返回 None, 重发
    退回 TG 自动抽首帧。
    """
    thumbs = getattr(v, "thumbs", None) or []
    if thumbs and getattr(thumbs[0], "file_id", None):
        return thumbs[0].file_id
    return None


def cache_media_from_message(m: Message, *, include_audio: bool = True) -> CacheMedia | None:
    """从已发送的 Telegram Message 提取 CacheMedia。

    用 getattr 读媒体属性, 因此也接受富文本块等鸭子类型对象
    （cache_media_from_rich_message 复用本函数, 不再另写一份分支）。
    include_audio=False 时忽略 audio: 富文本没有音频块, 旧逻辑也不收音频,
    保持与旧 walk 一致, 避免多计一条翻转上层的数量校验。
    """
    if photo := getattr(m, "photo", None):
        return CacheMedia(type=CacheMediaType.PHOTO, file_id=photo.file_id)
    if video := getattr(m, "video", None):
        return CacheMedia(
            type=CacheMediaType.VIDEO,
            file_id=video.file_id,
            cover_file_id=_cover_file_id(video),
            width=video.width or 0,
            height=video.height or 0,
            duration=int(video.duration or 0),
        )
    if animation := getattr(m, "animation", None):
        return CacheMedia(type=CacheMediaType.ANIMATION, file_id=animation.file_id)
    if include_audio and (audio := getattr(m, "audio", None)):
        return CacheMedia(type=CacheMediaType.AUDIO, file_id=audio.file_id)
    if document := getattr(m, "document", None):
        return CacheMedia(type=CacheMediaType.DOCUMENT, file_id=document.file_id)
    return None


def cache_media_from_rich_message(m: Message) -> list[CacheMedia]:
    """从已发送的富文本 Message 的块中递归提取 CacheMedia。"""
    media: list[CacheMedia] = []

    def walk(blocks: list) -> None:
        for b in blocks or []:
            # 音频块也要提取：此前 include_audio=False 把富媒体音频
            # 丢出缓存，缓存重发少一条还报成功（批次 C #6）
            if (cm := cache_media_from_message(b, include_audio=True)) is not None:
                media.append(cm)
            if getattr(b, "blocks", None):
                walk(b.blocks)

    if m.rich_message:
        walk(m.rich_message.blocks)
    return media


def build_cached_media_group(
    media: list[CacheMedia], *, video_cover: bool
) -> list[InputMediaPhoto | InputMediaVideo | InputMediaDocument]:
    """从 CacheMedia 列表构建 Telegram media group。

    video_cover 参数是 /cfg「视频封面」开关（沿用旧参数名免大改
    调用方）：开时封面经 thumb= 带首发 Thumbnail file_id，永不
    传 video_cover（破坏自动播放）；关时不带封面。
    """
    group: list[InputMediaPhoto | InputMediaVideo | InputMediaDocument] = []
    for m in media:
        match m.type:
            case CacheMediaType.PHOTO:
                group.append(InputMediaPhoto(media=m.file_id))
            case CacheMediaType.VIDEO:
                dims = {
                    "width": m.width or None,
                    "height": m.height or None,
                    "duration": m.duration or None,
                }
                thumb = safe_thumb_file_id(m.cover_file_id) if video_cover else None
                if thumb:
                    group.append(
                        InputMediaVideo(
                            media=m.file_id,
                            supports_streaming=True,
                            thumb=thumb,
                            **dims,
                        )
                    )
                else:
                    group.append(
                        InputMediaVideo(media=m.file_id, supports_streaming=True, **dims)
                    )
            case CacheMediaType.DOCUMENT:
                group.append(InputMediaDocument(media=m.file_id))
    return group
