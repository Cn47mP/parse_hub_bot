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


def is_photo_file_id(file_id: str | None) -> bool:
    """判断 file_id 是否为 Photo 类型。

    video_cover= 只接受 Photo file_id, 传 Thumbnail 会报
    "Expected PHOTO, got THUMBNAIL file id instead"。历史缓存可能残留 Thumbnail,
    因此重发前必须校验; 解析失败按不可用处理(退回 TG 抽帧)。
    """
    if not file_id:
        return False
    try:
        return FileId.decode(file_id).file_type == FileType.PHOTO
    except Exception:
        return False


def safe_cover_file_id(file_id: str | None) -> str | None:
    """返回可安全用于 video_cover= 的 file_id, 不可用则 None。"""
    return file_id if is_photo_file_id(file_id) else None


def _cover_file_id(v) -> str | None:
    """取视频封面的 file_id —— 必须是 Photo, 否则返回 None。

    缓存重发走 video_cover=, pyrogram 内部用 FileType.PHOTO 解析该 file_id
    (send_video.py:348 / input_media_video.py:183), 传 Thumbnail 会抛
    "Expected PHOTO, got THUMBNAIL file id instead"。

    首发封面同时走 thumb= 与 video_cover=: 前者落 v.thumbs
    (Thumbnail 类型, 不能当封面重发), 后者落 v.video_cover
    (Photo 类型), 缓存提取它重发才保留封面。历史缓存只有
    Thumbnail 时取不到, 让 Telegram 自动抽首帧。
    """
    photo = getattr(v, "video_cover", None)
    if photo and getattr(photo, "file_id", None):
        return photo.file_id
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
    """从 CacheMedia 列表构建 Telegram media group。"""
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
                cover = safe_cover_file_id(m.cover_file_id) if video_cover else None
                if cover:
                    group.append(
                        InputMediaVideo(
                            media=m.file_id,
                            supports_streaming=True,
                            video_cover=cover,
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
