import html
import re
from itertools import batched

from parsehub.types import (
    AniFile,
    AnyParseResult,
    ImageFile,
    ImageParseResult,
    LivePhotoFile,
    MultimediaParseResult,
    MusicFile,
    VideoFile,
    VideoRef,
)
from pyrogram.types import (
    InputMediaAnimation,
    InputMediaAudio,
    InputMediaDocument,
    InputMediaPhoto,
    InputMediaVideo,
    InputRichBlock,
    InputRichBlockAnimation,
    InputRichBlockAudio,
    InputRichBlockCollage,
    InputRichBlockDetails,
    InputRichBlockDocument,
    InputRichBlockExpandableBlockQuotation,
    InputRichBlockParagraph,
    InputRichBlockPhoto,
    InputRichBlockSlideshow,
    InputRichBlockVideo,
    InputRichMessage,
    RichText,
    RichTextBold,
    RichTextUrl,
)

from repo.settings import SettingsConfig
from services import CacheMedia, CacheMediaType, PipelineResult
from services.covers import recrop_cover
from services.media import fetch_thumb, make_thumb, resolve_media_info_async
from utils.helpers import to_list

# 实测一条富文本消息的幻灯片/拼图可容纳 50 个媒体
RICH_MEDIA_LIMIT = 50
RICH_TEXT_LIMIT = 32_768
# 拼图布局下超过该数量的媒体折叠进详情块, 避免长帖刷屏
COLLAGE_FOLD_THRESHOLD = 10


def _strip_markup(text: str) -> str:
    return html.unescape(re.sub(r"</?[^>]+>", "", text))


def is_rich_media_result(parse_result: AnyParseResult) -> bool:
    """图文/多媒体结果且媒体不全是视频 (纯视频帖子走常规视频发送)"""
    if not isinstance(parse_result, ImageParseResult | MultimediaParseResult):
        return False
    return not all(isinstance(m, VideoRef) for m in to_list(parse_result.media))


def rich_caption_blocks(
    title: str | None,
    content: str | None,
    raw_url: str,
    config: SettingsConfig,
    *,
    custom_content: str = "",
) -> list[InputRichBlock]:
    """与常规解析同布局的 caption 块: 粗体标题+短正文 / 标题段 + 可折叠长文, ▎Source 超链接独立段"""
    blocks: list[InputRichBlock] = []
    content = (content or "").strip()
    custom_content = _strip_markup(custom_content)
    show_desc = not config.hide_desc and bool(content)
    is_long = len(content) > 500 or len(content.splitlines()) > 10

    head: list[RichText | str] = []
    if not config.hide_title and title:
        head.append(RichTextBold(title))  # type: ignore[arg-type]
    if show_desc and not is_long:
        head += ["\n\n", content]
    if head:
        blocks.append(InputRichBlockParagraph(head))  # type: ignore[arg-type]
    if show_desc and is_long:
        available = RICH_TEXT_LIMIT - len(custom_content)
        if not config.hide_title and title:
            available -= len(title)
        if not config.hide_source:
            available -= len("\n▎Source")
        if not config.rich_slideshow:
            available -= len(f"展开媒体 ({RICH_MEDIA_LIMIT})")
        if len(content) > available:
            content = content[: max(0, available - 1)] + "…"
        blocks.append(InputRichBlockExpandableBlockQuotation(content))  # type: ignore[arg-type]
    if custom_content:
        blocks.append(InputRichBlockParagraph(custom_content))  # type: ignore[arg-type]
    if not config.hide_source:
        source_runs: list[RichText | str] = [
            RichTextBold("▎"),  # type: ignore[arg-type]
            RichTextUrl("Source", raw_url),  # type: ignore[arg-type]
        ]
        blocks.append(
            InputRichBlockParagraph(["\n", RichTextBold(source_runs)])  # type: ignore[arg-type]
        )
    return blocks


async def build_rich_media_blocks(
    pr: PipelineResult, *, video_cover: bool, skip_gifs: bool = False
) -> list[InputRichBlock]:
    """下载完成 → 按帖子原始顺序的媒体块(图片/视频/动图), 上层自行决定哪些进幻灯片。

    视频封面优先复用 pipeline 并行预下载好的 pr.prepared_covers，
    不再重复下载（第六批）；未预下载才现下。
    """
    media_refs = to_list(pr.parse_result.media)
    blocks: list[InputRichBlock] = []
    thumb_index = 0
    for idx, (media_ref, processed) in enumerate(zip(media_refs, pr.processed_list, strict=False)):
        file_paths = processed.output_paths or [processed.source.path]
        for file_path in file_paths:
            file_path_str = str(file_path)
            width, height, duration = await resolve_media_info_async(processed, file_path_str)

            if processed.as_photos:
                # 轮播拆帧 output_paths 是帧图，必须出图片块，
                # 此前按 source 类型塞进视频块被 TG 拒绝（批次 C #6）
                blocks.append(InputRichBlockPhoto(InputMediaPhoto(file_path_str)))
                continue
            match processed.source:
                case ImageFile():
                    blocks.append(InputRichBlockPhoto(InputMediaPhoto(file_path_str)))
                case AniFile():
                    if not skip_gifs:
                        blocks.append(InputRichBlockAnimation(InputMediaAnimation(file_path_str)))
                case VideoFile():
                    thumb = None
                    if video_cover and pr.prepared_covers is not None:
                        thumb = pr.prepared_covers.get(idx)
                        if thumb:
                            thumb = await recrop_cover(thumb, width, height)
                    if video_cover and not thumb and pr.output_dir is not None:
                        # 预下载缺失现下回退（C15），与普通发送路径一致
                        thumb_path = pr.output_dir / f"_thumb_{thumb_index}.jpg"
                        thumb_index += 1
                        if media_ref.thumb_url:
                            _aspect = (width / height) if (width and height) else None
                            thumb = await fetch_thumb(
                                media_ref.thumb_url, thumb_path, aspect=_aspect
                            )
                    blocks.append(
                        InputRichBlockVideo(
                            InputMediaVideo(
                                media=file_path_str,
                                thumb=thumb,
                                duration=duration,
                                width=width,
                                height=height,
                                supports_streaming=True,
                            )
                        )
                    )
                case LivePhotoFile():
                    thumb = None
                    if video_cover and pr.output_dir is not None:
                        thumb_path = pr.output_dir / f"_thumb_{thumb_index}.jpg"
                        thumb_index += 1
                        thumb = make_thumb(file_path_str, thumb_path)
                    blocks.append(
                        InputRichBlockVideo(
                            InputMediaVideo(
                                media=processed.source.video_path,
                                thumb=thumb,
                                duration=duration,
                                width=width,
                                height=height,
                                supports_streaming=True,
                            )
                        )
                    )
                case MusicFile():
                    blocks.append(InputRichBlockAudio(InputMediaAudio(file_path_str)))
                case _:
                    # 未识别类型降级 document 独立块，不静默丢弃
                    blocks.append(
                        InputRichBlockDocument(InputMediaDocument(file_path_str))
                    )
    return blocks


def _standalone_blocks(media_blocks: list[InputRichBlock]) -> list[InputRichBlock]:
    """不能进幻灯片/拼图的独立块：文档与音频。"""
    return [
        b for b in media_blocks
        if isinstance(b, InputRichBlockDocument | InputRichBlockAudio)
    ]


def _gallery_chunks(
    gallery_blocks: list[InputRichBlock], standalone_count: int, limit: int
) -> list[tuple[InputRichBlock, ...]]:
    """gallery 分块，保证最后一条 gallery+standalone 不超 limit。

    此前只按 gallery 切 50，standalone 再叠加到末条可超上限被拒
    （批次 C #6）。standalone 本身 ≥limit 时单独成条（见下）。
    """
    if not gallery_blocks or standalone_count >= limit:
        return list(batched(gallery_blocks, limit))
    # 末条要给 standalone 预留名额：先切出末条（≤limit-standalone），
    # 其余按 limit 分块。此前先按 limit 切再拆末条，拆出的新末条
    # 叠加 standalone 仍可超限（审查复核 C1，100 图+49 文档末条 98）。
    capacity = limit - standalone_count
    if len(gallery_blocks) <= capacity:
        return [tuple(gallery_blocks)]
    head, last = gallery_blocks[:-capacity], gallery_blocks[-capacity:]
    return [*batched(head, limit), tuple(last)]


def rich_media_messages(
    media_blocks: list[InputRichBlock], caption_blocks: list[InputRichBlock], *, slideshow: bool, limit: int
) -> list[InputRichMessage]:
    """媒体块+caption 块 → 富文本消息序列: 独立块（文档/音频）不进
    幻灯片/拼图，计入每条 limit 上限，caption 附在最后一条。"""
    standalone = _standalone_blocks(media_blocks)
    standalone_ids = {id(b) for b in standalone}
    gallery_blocks = [b for b in media_blocks if id(b) not in standalone_ids]
    container: type = InputRichBlockSlideshow if slideshow else InputRichBlockCollage

    chunks = _gallery_chunks(gallery_blocks, len(standalone), limit)
    # standalone ≥limit：独立块自己分条，caption 附最后一条
    standalone_chunks = (
        list(batched(standalone, limit)) if len(standalone) >= limit else []
    )
    total_messages = max(len(chunks), 1) + len(standalone_chunks)

    messages: list[InputRichMessage] = []
    for i, chunk in enumerate(chunks or [()]):
        is_last_gallery = i == len(chunks) - 1
        is_last = is_last_gallery and not standalone_chunks
        fold = not slideshow and len(chunk) > COLLAGE_FOLD_THRESHOLD
        blocks: list[InputRichBlock] = []
        # 折叠时 caption 放在详情块之前, 避免被客户端自动折叠隐藏
        if is_last and fold:
            blocks.extend(standalone)
            blocks.extend(caption_blocks)
        if len(chunk) > 1:
            if fold:
                blocks.append(
                    InputRichBlockDetails(
                        f"展开媒体 ({len(chunk)})",  # type: ignore[arg-type]
                        blocks=[InputRichBlockCollage(list(chunk))],
                        is_open=False,
                    )
                )
            else:
                blocks.append(container(list(chunk)))
        else:
            blocks.extend(chunk)
        if is_last and not fold:
            blocks.extend(standalone)
            blocks.extend(caption_blocks)
        messages.append(InputRichMessage(blocks=blocks))
    for j, s_chunk in enumerate(standalone_chunks):
        blocks = list(s_chunk)
        if j == len(standalone_chunks) - 1:
            blocks.extend(caption_blocks)
        messages.append(InputRichMessage(blocks=blocks))
    assert len(messages) == total_messages or not chunks
    return messages


def rich_media_input_order(
    media_blocks: list[InputRichBlock], *, slideshow: bool, limit: int
) -> list[InputRichBlock]:
    """与 rich_media_messages 实际发出顺序一致的媒体块序列。

    发送后按顺序配对 file_id 写缓存：fold 布局 standalone 在
    最后一组 gallery 之前，此前按 gallery+standalone 配对会错位。
    """
    standalone = _standalone_blocks(media_blocks)
    standalone_ids = {id(b) for b in standalone}
    gallery_blocks = [b for b in media_blocks if id(b) not in standalone_ids]
    if len(standalone) >= limit:
        return gallery_blocks + standalone
    chunks = _gallery_chunks(gallery_blocks, len(standalone), limit)
    if not chunks:
        return standalone
    last = list(chunks[-1])
    fold = not slideshow and len(last) > COLLAGE_FOLD_THRESHOLD
    head = [b for chunk in chunks[:-1] for b in chunk]
    if fold:
        return head + standalone + last
    return head + last + standalone


def cached_rich_media_blocks(media: list[CacheMedia]) -> list[InputRichBlock]:
    blocks: list[InputRichBlock] = []
    for m in media:
        match m.type:
            case CacheMediaType.PHOTO:
                blocks.append(InputRichBlockPhoto(InputMediaPhoto(m.file_id)))
            case CacheMediaType.VIDEO:
                blocks.append(
                    InputRichBlockVideo(
                        InputMediaVideo(
                            m.file_id,
                            supports_streaming=True,
                            width=m.width or 0,
                            height=m.height or 0,
                            duration=m.duration or 0,
                        )
                    )
                )
            case CacheMediaType.ANIMATION:
                blocks.append(InputRichBlockAnimation(InputMediaAnimation(m.file_id)))
            case CacheMediaType.AUDIO:
                # 此前无 AUDIO 分支，音频被静默丢弃还报成功（批次 C #6）
                blocks.append(InputRichBlockAudio(InputMediaAudio(m.file_id)))
            case CacheMediaType.DOCUMENT:
                blocks.append(InputRichBlockDocument(InputMediaDocument(m.file_id)))
    return blocks
