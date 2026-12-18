"""bot 用的 ParseHub：优先走项目自有的平台解析器，其余走上游。

fork 优先：项目自有的解析器修的是上游的 bug（B 站 412、抖音/微博实况
缩略图、微博非媒体卡片 KeyError），不是偏好问题，所以冲突时
一定是 fork 行为生效。选择顺序保证了这一点：这里先试项目自有的
解析器，命中就直接用，永远不会落到上游同平台解析器；
上游变了也不改成“以上游为准”。parsehub 跟随上游更新、不钉版本
（用户 2026-12-14 决定），上游改版后留意 fork 解析器要不要跟着改。

Pixiv 是例外：上游没有这个平台，fork_pixiv 是新增实现而非修 bug，
它正常注册进 registry 以便出现在平台列表里，这里同样显式优先选用。

注意：这里不做输入清洗。用户发来的分享文案在进 ParseHub 之前，
由 services.ParseService（项目唯一的 ParseHub 入口）先清洗成
纯 ASCII 链接；不要绕过 ParseService 直接调 ForkParseHub。
"""

from __future__ import annotations

from parsehub import ParseHub
from parsehub.parsers.base import BaseParser

from .fork_bilibili import ForkBiliParse
from .fork_douyin import ForkDouyinParser
from .fork_pixiv import ForkPixivParser
from .fork_weibo import ForkWeiboParser
from .fork_weixin import ForkWeixinParser
from .fork_xhs import ForkXhsParser

_FORK_PARSERS: tuple[type[BaseParser], ...] = (
    ForkBiliParse,
    ForkDouyinParser,
    ForkWeiboParser,
    ForkPixivParser,
    ForkWeixinParser,
    ForkXhsParser,
)


class ForkParseHub(ParseHub):
    """优先选用项目自有解析器的 ParseHub，其他平台与上游行为一致。

    修 bug 的三个解析器不注册进 parsehub 的全局 registry（见各类的
    register=False），这样 ParseHub().get_platforms() 不会把同一平台列
    两遍；Pixiv 无上游同平台解析器，正常注册。这里显式优先选择项目
    自有解析器，再回落到上游；命中时上游同平台解析器不会被调用。
    """

    def _select_parser(self, url: str) -> type[BaseParser] | None:
        for parser in _FORK_PARSERS:
            if parser.match(url):
                return parser
        return super()._select_parser(url)
