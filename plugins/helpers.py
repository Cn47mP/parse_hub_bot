"""plugins 共用的工具函数和数据类"""

import asyncio
import itertools
import re
from html.parser import HTMLParser
from typing import cast
from urllib.parse import urlsplit

from easy_ai18n import LocaleContent
from markdown import markdown
from parsehub import ParseHub, Platform
from parsehub.types import AnyParseResult, RichTextParseResult
from pyrogram import Client
from pyrogram.types import (
    InputRichBlockDetails,
    InputRichBlockList,
    InputRichBlockListItem,
    InputRichBlockParagraph,
    InputRichBlockTable,
    InputRichMessage,
    Message,
    RichBlockTableCell,
    RichText,
    RichTextBold,
    RichTextCode,
    RichTextUrl,
)

from i18n import t_
from log import logger
from repo.settings import SettingsConfig
from utils.converter import clean_article_html, convert_markdown_tables_to_pre
from utils.ph import Telegraph

logger = logger.bind(name="Helpers")

COMMANDS = {
    "start": t_("开始"),
    "jx": t_("解析并预览内容"),
    "raw": t_("发送原文件, 避免画质压缩"),
    "zip": t_("打包发送, 附带解析信息"),
    "jxjx": t_("重置缓存并重新解析"),
    "lang": t_("语言"),
    "cfg": t_("配置"),
    "ocfg": t_("旧版配置菜单"),
}

ADMIN_COMMANDS = {
    "admin": t_("管理员设置"),
}


def build_start_text() -> LocaleContent:
    return t_(
        f"**发送分享链接以进行解析**\n\n"
        f"**支持的平台:**\n"
        f"<blockquote expandable>{get_supported_platforms()}</blockquote>\n\n"
        f"**命令列表:**\n"
        f"<blockquote expandable>"
        f"/jx <链接> - 解析并预览内容\n"
        f"/raw <链接> - 发送原文件, 避免画质压缩\n"
        f"/zip <链接> - 打包发送, 附带解析信息\n"
        f"/jxjx <链接> - 重置缓存并重新解析\n"
        f"/lang - 语言\n"
        f"/cfg - 配置\n"
        f"/cfg <频道用户名/链接/id> - 频道配置\n"
        f"/ocfg - 旧版配置菜单\n"
        f"</blockquote>\n\n"
        f"**开源地址: [GitHub](https://github.com/z-mio/parse_hub_bot)**"
    )


GITHUB_REPO_URL = "https://github.com/z-mio/parse_hub_bot"


def _r(value: object) -> RichText:
    """kurigram 的 RichText 参数运行时可接受 str/list，但标注只写了 RichText 类"""
    return cast("RichText", value)


def _platform_table(lang: str) -> InputRichBlockTable:
    def _cell(text: str, *, is_header: bool = False) -> RichBlockTableCell:
        return RichBlockTableCell(text=_r(text), is_header=is_header, align="left")

    platforms = sorted(ParseHub().get_platforms(), key=lambda i: i["name"], reverse=True)
    header = [_cell(t_("平台")[lang], is_header=True), _cell(t_("支持类型")[lang], is_header=True)] * 2
    rows: list[list[RichBlockTableCell]] = []
    for pair in itertools.batched(platforms, 2):
        row = [_cell(text) for i in pair for text in (i["name"], ", ".join(i["supported_types"]))]
        row += [RichBlockTableCell()] * (4 - len(row))
        rows.append(row)
    return InputRichBlockTable(cells=[header, *rows], is_bordered=True, is_striped=True)


def build_help_rich_message(lang: str) -> InputRichMessage:
    """以 RichMessage blocks 形式构建 /help 富文本文档"""
    command_lines = [
        ("jx", f" <{t_('链接')[lang]}>"),
        ("raw", f" <{t_('链接')[lang]}>"),
        ("zip", f" <{t_('链接')[lang]}>"),
        ("jxjx", f" <{t_('链接')[lang]}>"),
        ("lang", ""),
        ("cfg", ""),
    ]
    command_items = [
        InputRichBlockListItem(
            blocks=[
                InputRichBlockParagraph(
                    _r(
                        [
                            RichTextCode(_r(f"/{cmd}")),
                            f"{suffix} - {COMMANDS[cmd][lang]}",
                        ]
                    )
                )
            ]
        )
        for cmd, suffix in command_lines
    ]
    command_items.append(
        InputRichBlockListItem(
            blocks=[
                InputRichBlockParagraph(
                    _r(
                        [
                            RichTextCode(_r("/cfg")),
                            f" <{t_('频道用户名/链接/id')[lang]}> - {t_('频道配置')[lang]}",
                        ]
                    )
                )
            ]
        )
    )
    command_items.append(
        InputRichBlockListItem(
            blocks=[
                InputRichBlockParagraph(
                    _r(
                        [
                            RichTextCode(_r("/ocfg")),
                            f" - {COMMANDS['ocfg'][lang]}",
                        ]
                    )
                )
            ]
        )
    )

    return InputRichMessage(
        blocks=[
            InputRichBlockParagraph(text=_r(t_("发送分享链接以进行解析")[lang])),
            InputRichBlockDetails(
                summary=_r(t_("支持的平台")[lang]),
                blocks=[_platform_table(lang)],
            ),
            InputRichBlockDetails(
                summary=_r(t_("命令列表")[lang]),
                blocks=[InputRichBlockList(items=command_items)],
            ),
            InputRichBlockParagraph(
                _r(RichTextBold(_r([t_("开源地址")[lang], ": ", RichTextUrl(_r("GitHub"), GITHUB_REPO_URL)])))
            ),
        ]
    )


def build_caption(
    parse_result: AnyParseResult,
    telegraph_url: str | None = None,
    *,
    custom_content: str = "",
    config: SettingsConfig,
    rich: bool = False,
) -> str:
    return build_caption_by_str(
        parse_result.title,
        replace_url(parse_result.platform, parse_result.markdown_content)
        if rich and isinstance(parse_result, RichTextParseResult)
        else parse_result.content,
        parse_result.raw_url,
        telegraph_url,
        hide_source=config.hide_source,
        custom_content=custom_content,
        hide_title=config.hide_title,
        hide_desc=config.hide_desc,
        rich=rich,
    )


_TITLE_ESCAPES = {
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    "*": "&#42;",
    "_": "&#95;",
    "`": "&#96;",
    "[": "&#91;",
    "]": "&#93;",
    "~": "&#126;",
    "|": "&#124;",
}


def escape_caption_title(title: str) -> str:
    """标题是纯文本，不得被 caption 的 markdown+HTML 解析器当标记。

    kurigram 解析器不支持反斜杠转义（实测原样显示），HTML 实体
    才是有效转义：解析后还原为原字符且不产生链接/格式实体
    （批次 C #12，构造样本已验证）。
    """
    return "".join(_TITLE_ESCAPES.get(ch, ch) for ch in title)


def escape_href(url: str) -> str:
    """Source 链接放进 <a href='...'> 前做属性转义（单引号/&/</>）。"""
    return (
        url.replace("&", "&amp;")
        .replace("'", "&#39;")
        .replace('"', "&quot;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
    )


# Telegram caption 上限按解析后纯文本计（1024），文本消息 4096。
CAPTION_LIMIT = 1024
TEXT_LIMIT = 4096


def parsed_text_len(text: str) -> int:
    """估算 markdown+HTML 混排文本解析后的纯文本长度。

    去 HTML 标签、markdown 链接只留标签、粗体/斜体等标记符号
    不计、HTML 实体还原为 1 字符。略偏保守（宁可提前分离，
    不让整批被 MEDIA_CAPTION_TOO_LONG 拒绝）。
    """
    import html as _html

    s = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", text)
    s = re.sub(r"</?[a-zA-Z][^>]*>", "", s)
    s = _html.unescape(s)
    s = s.replace("**", "").replace("__", "").replace("~~", "").replace("||", "")
    return len(s)


def plan_caption(caption: str, *, limit: int = CAPTION_LIMIT) -> tuple[str, str | None]:
    """共享 caption 计划：超限时媒体不挂 caption，全文分离为文本。

    返回 (media_caption, overflow_text|None)。所有发送模式
    （预览/raw/zip/缓存/实况）共用，避免只有 /raw 多文件处理
    超长、其余整批被拒且队列重试必死（批次 C #5）。
    """
    if parsed_text_len(caption) <= limit:
        return caption, None
    return "", caption


def split_text_chunks(text: str, *, limit: int = 4000) -> list[str]:
    """把超长文本按段落/行切成 ≤limit 的块（解析后长度口径）。"""
    if parsed_text_len(text) <= TEXT_LIMIT:
        return [text] if text else []
    chunks: list[str] = []
    current = ""
    for para in re.split(r"(\n\n+)", text):
        if not para:
            continue
        while parsed_text_len(para) > limit:
            if current:
                chunks.append(current)
                current = ""
            # 硬切：按原始长度切，解析后只会更短；切点回退到未闭合
            # HTML 标签/markdown 链接/实体之前，不切断标记（C3）。
            cut = limit
            head = para[:cut]
            for opener, closer in (("<", ">"), ("[", "]("), ("&", ";")):
                idx = head.rfind(opener)
                if idx > cut - 200 and closer not in head[idx:]:
                    cut = idx
                    break
            if cut <= 0:
                cut = limit
            chunks.append(para[:cut])
            para = para[cut:]
        if current and parsed_text_len(current + para) > limit:
            chunks.append(current)
            current = para.lstrip("\n")
        else:
            current += para
    if current.strip():
        chunks.append(current)
    return chunks


def build_caption_by_str(
    title: str | None,
    content: str | None,
    raw_url: str,
    telegraph_url: str | None = None,
    *,
    hide_source: bool = False,
    custom_content: str = "",
    hide_title: bool = False,
    hide_desc: bool = False,
    rich: bool = False,
) -> str:
    """构建消息正文：标题 + 内容 + 来源链接。

    转义策略（批次 C #12）：标题是纯文本，必须转义防注入/解析失败；
    content 是平台自带 markdown/HTML，按设计保留标记；custom_content
    是用户自己的文案，保留；Source URL 做 href 属性转义。
    """
    title, content = title or "", content or ""
    if rich:
        body = f"### {title}\n\n <details><summary>📃</summary>\n\n{content}\n\n</details>"
    elif telegraph_url:
        label = escape_caption_title((title or content[:15]).replace("\n", " ")) or "-"
        safe_url = telegraph_url.replace(")", "%29").replace(" ", "%20")
        body = f"**[{label}]({safe_url})**"
    else:
        parts = []
        if not hide_title and title:
            parts.append(f"**{escape_caption_title(title)}**")
        if not hide_desc and content:
            parts.append(content)
        body = format_text(("\n\n".join(parts)).strip())

    if custom_content:
        body += f"\n\n{custom_content}"

    if hide_source:
        return body
    return f"{body}\n\n{format_label(f"<a href='{escape_href(raw_url)}'>Source</a>")}"


_RICH_IMAGE_RE = re.compile(
    r"!\[[^\]]*\]\((https?://[^\s)]+)(?:\s+width=(\d+)\s+height=(\d+))?\)"
)


def _is_decorative_image(width: int, height: int) -> bool:
    """小图标 / 分隔横幅：富文本里只占媒体名额，不带信息。

    既定规则：任一边 <200px 的小图标、≥600×≤220 的分隔图。
    此前分隔图额外要求比例 ≥2.9，600×220 这类符合规则的图
    反而不过滤（批次 C #11），去掉额外门槛与规则对齐。
    """
    if max(width, height) < 200:
        return True
    return width >= 600 and height <= 220


_PROBE_MAX_BYTES = 128 * 1024


async def _probe_image_size(client, url: str) -> tuple[int, int] | None:
    import io

    from PIL import Image

    try:
        # 流式读并设字节上限：服务器忽略 Range 时整图进内存，
        # 16 并发探大图有 OOM 风险（批次 C #11）。图头在前
        # 128KB 内足够 PIL 读尺寸；截断导致读不出就保留该图。
        content = b""
        async with client.stream("GET", url, headers={"Range": f"bytes=0-{_PROBE_MAX_BYTES - 1}"}) as resp:
            resp.raise_for_status()
            async for chunk in resp.aiter_bytes(16 * 1024):
                content += chunk
                if len(content) >= _PROBE_MAX_BYTES:
                    content = content[:_PROBE_MAX_BYTES]
                    break
        return Image.open(io.BytesIO(content)).size
    except Exception:
        return None


async def filter_rich_markdown_images(markdown_content: str) -> str:
    """去掉富文本 markdown 里的小图标和分隔图（用户 2026-12-20）。

    尺寸优先取 markdown 的 width=/height= 后缀（抖音文章），
    没有的并行 Range 探图头（微信文章）；探不到的保留。
    不设数量门槛：≤20 张时图标照样占媒体名额、污染富文本
    （批次 C #11，此前图少完全不过滤与既定语义矛盾）。
    """
    matches = list(_RICH_IMAGE_RE.finditer(markdown_content))
    if not matches:
        return markdown_content
    sizes: dict[str, tuple[int, int] | None] = {}
    need_probe = []
    for m in matches:
        url = m.group(1)
        if m.group(2) and m.group(3):
            sizes[url] = (int(m.group(2)), int(m.group(3)))
        elif url not in sizes:
            sizes[url] = None
            need_probe.append(url)
    if need_probe:
        import httpx

        semaphore = asyncio.Semaphore(16)
        try:
            async with httpx.AsyncClient(timeout=10, follow_redirects=True) as client:

                async def probe(url: str) -> None:
                    async with semaphore:
                        sizes[url] = await _probe_image_size(client, url)

                await asyncio.gather(*(probe(u) for u in need_probe))
        except Exception as e:
            logger.warning(f"富文本图片尺寸探测失败，跳过过滤: {e}")
            return markdown_content

    removed = 0

    def replace(m: re.Match) -> str:
        nonlocal removed
        size = sizes.get(m.group(1))
        if size and _is_decorative_image(*size):
            removed += 1
            return ""
        return m.group(0)

    result = _RICH_IMAGE_RE.sub(replace, markdown_content)
    if removed:
        logger.info(f"富文本过滤小图标/分隔图 {removed} 张（共 {len(matches)} 张）")
    return result


def format_text(text: str) -> str:
    """格式化输出内容, 限制长度, 添加折叠块样式"""
    text = text.strip()
    if len(text) > 500 or len(text.splitlines()) > 10:
        if len(text) > 1000:
            text = text[:900] + "......"
        return f"<blockquote expandable>{text}</blockquote>"
    else:
        return text


# Telegraph 单页内容上限约 64KB, 预留空间给分页导航
TELEGRAPH_PAGE_MAX_BYTES = 60_000

_VOID_TAGS = frozenset(
    {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr"}
)


def _split_html_blocks(html: str) -> list[str]:
    """按顶层块级元素把 HTML 切成若干块, 每块是一个完整元素"""
    line_offsets = [0]
    for m in re.finditer("\n", html):
        line_offsets.append(m.end())

    class _Splitter(HTMLParser):
        def __init__(self) -> None:
            super().__init__(convert_charrefs=False)
            self.depth = 0
            self.block_start: int | None = None
            self.blocks: list[tuple[int, int]] = []

        def _offset(self) -> int:
            line, col = self.getpos()
            return line_offsets[line - 1] + col

        def handle_starttag(self, tag: str, attrs: list) -> None:
            if self.depth == 0:
                self.block_start = self._offset()
            if tag not in _VOID_TAGS:
                self.depth += 1

        def handle_startendtag(self, tag: str, attrs: list) -> None:
            if self.depth == 0:
                start = self._offset()
                self.blocks.append((start, start + len(self.get_starttag_text() or "")))

        def handle_endtag(self, tag: str) -> None:
            if tag in _VOID_TAGS:
                return
            if self.depth > 0:
                self.depth -= 1
            if self.depth == 0 and self.block_start is not None:
                end = html.find(">", self._offset()) + 1
                self.blocks.append((self.block_start, end))
                self.block_start = None

    splitter = _Splitter()
    splitter.feed(html)
    splitter.close()
    return [html[s:e] for s, e in splitter.blocks] or [html]


def _pack_page_chunks(blocks: list[str], max_bytes: int = TELEGRAPH_PAGE_MAX_BYTES) -> list[str]:
    """把块按字节数装箱成若干页"""
    chunks: list[str] = []
    cur: list[str] = []
    cur_size = 0
    for block in blocks:
        size = len(block.encode())
        if cur and cur_size + size > max_bytes:
            chunks.append("".join(cur))
            cur, cur_size = [], 0
        cur.append(block)
        cur_size += size
    if cur:
        chunks.append("".join(cur))
    return chunks


def _page_nav(prev_url: str | None, next_url: str | None) -> str:
    links = []
    if prev_url:
        links.append(f'<a href="{prev_url}">← 上一页</a>')
    if next_url:
        links.append(f'<a href="{next_url}">下一页 →</a>')
    return f"<p>{' ｜ '.join(links)}</p>"


async def create_telegraph_page(html_content: str, cli: Client, parse_result: AnyParseResult) -> str:
    """创建 Telegraph 页面，返回页面 URL。内容超过 Telegraph 上限时分页互链，仍返回第一页 URL"""
    logger.debug(f"创建 Telegraph 页面: title={parse_result.title}")
    me = await cli.get_me()
    author_name = f"{me.full_name} | @{me.username}"
    title = parse_result.title or "-"

    async with Telegraph() as telegraph:
        chunks = _pack_page_chunks(_split_html_blocks(html_content))
        if len(chunks) == 1:
            page = await telegraph.create_page(
                title,
                html_content=chunks[0],
                author_name=author_name,
                author_url=parse_result.raw_url,
            )
            logger.debug(f"Telegraph 页面已创建: {page.url}")
            return page.url

        total = len(chunks)
        logger.debug(f"Telegraph 内容超限, 分页创建: {total} 页")
        pages = []
        for i, chunk in enumerate(chunks):
            page = await telegraph.create_page(
                f"{title[: 256 - len(f' ({i + 1}/{total})')]} ({i + 1}/{total})",
                html_content=chunk,
                author_name=author_name,
                author_url=parse_result.raw_url,
            )
            pages.append(page)
            await asyncio.sleep(0.5)

        for i, page in enumerate(pages):
            prev_url = pages[i - 1].url if i > 0 else None
            next_url = pages[i + 1].url if i < total - 1 else None
            await telegraph.edit_page(
                page.path,
                f"{title[: 256 - len(f' ({i + 1}/{total})')]} ({i + 1}/{total})",
                html_content=chunks[i] + _page_nav(prev_url, next_url),
                author_name=author_name,
                author_url=parse_result.raw_url,
            )
            await asyncio.sleep(0.5)

        logger.debug(f"Telegraph 分页已创建: {pages[0].url} 共 {total} 页")
        return pages[0].url

def replace_url(platform: Platform | None, v: str) -> str:
    match platform:
        case Platform.WEIXIN:
            v = v.replace("mmbiz.qpic.cn", "qpic.cn.in/mmbiz.qpic.cn")
        case Platform.COOLAPK:
            v = v.replace("image.coolapk.com", "qpic.cn.in/image.coolapk.com")
        case Platform.DOUBAN:
            # 豆瓣图片分片域名 img1~imgN.doubanio.com
            v = re.sub(r"img\d+\.doubanio\.com", r"qpic.cn.in/\g<0>", v)
    return v


def is_decorative_image_file(path: object) -> bool:
    """本地图片文件是否小图标/分隔图（文章配图相册过滤用）。

    读不到尺寸（非图片/文件缺失）一律保留，不误删正文配图。
    """
    from PIL import Image

    try:
        with Image.open(path) as img:  # type: ignore[arg-type]
            return _is_decorative_image(*img.size)
    except Exception:
        return False


async def create_richtext_telegraph(cli: Client, parse_result: RichTextParseResult) -> str:
    """将富文本解析结果转换为 Telegraph 页面，返回页面 URL"""
    logger.debug(f"富文本转 Telegraph: platform={parse_result.platform}, md_len={len(parse_result.markdown_content)}")
    # 与 TG 富文本路径一致：小图标/分隔图不进 Telegraph 页面
    filtered = await filter_rich_markdown_images(parse_result.markdown_content)
    md = convert_markdown_tables_to_pre(replace_url(parse_result.platform, filtered))
    html = clean_article_html(markdown(md, extensions=["fenced_code"]))
    return await create_telegraph_page(html, cli, parse_result)


def get_supported_platforms() -> str:
    text: list[str] = []
    for i in ParseHub().get_platforms():
        text.append(f"**{i['name']}** __({'__, __'.join(i['supported_types'])})__")
    text.sort(reverse=True)
    return "\n".join(text)


def format_label(text: str) -> str:
    return f"<b>▎{text}</b>"


def parse_channel_ref(value: str) -> int | str:
    """解析频道 ID、用户名或 Telegram 链接，忽略 URL 参数、片段和消息 ID。"""
    channel_id_re = re.compile(r"-100\d{1,19}\Z")
    internal_channel_id_re = re.compile(r"[1-9]\d{0,19}\Z")
    username_re = re.compile(r"[A-Za-z][A-Za-z0-9_]{4,31}\Z")
    telegram_link_hosts = frozenset({"t.me", "telegram.me"})

    value = value.strip()
    if not value:
        raise ValueError("频道引用不能为空")

    if channel_id_re.fullmatch(value):
        return int(value)

    url = urlsplit(value if "://" in value else f"https://{value}")
    if url.netloc.lower() in telegram_link_hosts:
        if url.scheme not in {"http", "https"}:
            raise ValueError("仅支持 HTTP 或 HTTPS Telegram 链接")

        path_parts = tuple(part for part in url.path.split("/") if part)
        match path_parts:
            case ("c", internal_channel_id) | ("c", internal_channel_id, _):
                if not internal_channel_id_re.fullmatch(internal_channel_id):
                    raise ValueError("无效的 /c/ 频道链接")
                return int(f"-100{internal_channel_id}")

            case (username,):
                if username_re.fullmatch(username):
                    return f"@{username}"
                raise ValueError("频道用户名格式无效")

            case _:
                raise ValueError("Telegram 链接必须包含用户名或 /c/ 频道 ID")

    if "://" in value:
        raise ValueError("仅支持 t.me 或 telegram.me 链接")

    username = value.removeprefix("@")
    if not username_re.fullmatch(username):
        raise ValueError("频道用户名格式无效")

    return f"@{username}"


def get_thread_id(msg: Message) -> int | None:
    return msg.message_thread_id or (1 if msg.chat and msg.chat.is_forum else None)
