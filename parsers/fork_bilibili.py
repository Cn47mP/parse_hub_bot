"""项目自有的 B 站解析器（永久实现，不是临时补丁）。

针对 parsehub 2.4.9 的问题：BiliAPI.get_video_info 请求
https://api.bilibili.com/x/web-interface/view/detail 时未带 buvid3 cookie，
B 站对无匿名指纹的请求返回 HTTP 412（安全风控）。
参考 telegram-bili-feed-helper (simonsmh) 的做法：请求前现取一枚匿名
buvid3/buvid4 指纹并随请求带上，即可正常通过。

做法：项目自有的 BiliAPI（ForkBiliAPI）重写 get_video_info；
项目自有的 B 站解析器（ForkBiliParse）只重写用到 get_video_info
的 bili_api_parse——它是项目自己的 B 站视频解析实现（用 provider
API 调接口、自己组装结果，从不调上游的 bili_api_parse），其余行为
（动态、音乐、国际版、yt-dlp 回退）全部继承上游。

fork 优先：这是上游的 bug（请求不带 buvid 指纹就 412），fork 修好的
行为是最终生效的标准行为，与上游冲突时以 fork 为准，不要改成“以上游为准”。
上游不可能修这个问题了，就在项目里修——不要等上游，也不要因为上游
改版就删 fork 逻辑；_guard.py 只钉死 parsehub 版本，版本变了报错是
提醒检查 fork 解析器要不要跟着改。

短链后粘连中文的问题不在解析器里修，而是在 bot 的调用入口清洗文案，
见 services/parser.py（ParseService 入口清洗）。
"""

from __future__ import annotations

from typing import Any
from urllib.parse import parse_qs, urlparse

from parsehub.parsers.parser.bilibili import BiliParse, BiliVideoParseResult
from parsehub.provider_api.bilibili import BiliAPI
from parsehub.types import ImageParseResult, ParseError, VideoRef

from log import logger
from ._guard import check_parsehub_version

logger = logger.bind(name="ForkBili")

check_parsehub_version()


class ForkBiliAPI(BiliAPI):
    """请求视频详情时带上 buvid3/buvid4 指纹, 绕过 B 站 412 风控。"""

    async def get_video_info(self, url: str) -> dict[str, Any]:
        bvid = self.get_bvid(url)
        if not bvid:
            raise ValueError(f"Invalid url: {url}")

        b3, b4 = await self.get_buvid()
        response = await self._get_client().get(
            "https://api.bilibili.com/x/web-interface/view/detail",
            params={"bvid": bvid},
            cookies={"buvid3": b3, "buvid4": b4},
        )
        if response.status_code == 412:
            raise Exception("由于触发哔哩哔哩安全风控策略，该次访问请求被拒绝。")
        response.raise_for_status()
        return response.json()


class ForkBiliParse(BiliParse, register=False):
    """项目自有的 B 站解析器，用项目自有的 BiliAPI 解析视频，其余行为与上游一致。

    register=False：不进 parsehub 的全局 registry，由 ForkParseHub 显式优先选用，
    这样 ParseHub().get_platforms() 不会把 B 站列两遍。
    """

    async def bili_api_parse(self, url: str) -> BiliVideoParseResult | ImageParseResult:
        # 项目自己的 B 站视频解析实现：调 ForkBiliAPI 取视频详情与播放地址，
        # 自己组装结果。写成项目代码而不是“上游方法改两行”，这样它不依赖
        # 上游 bili_api_parse 的内部结构，上游改版也不会让它悄悄失效
        # （版本变化时 _guard.py 会报错提醒复核）。
        async with ForkBiliAPI(proxy=self.proxy) as bili:
            video_info = await bili.get_video_info(url)

            if not (data := video_info.get("data")):
                raise ParseError("获取视频信息失败")

            p = int(parse_qs(urlparse(url).query).get("p", ["1"])[0])
            view = data["View"]

            pages = view.get("pages") or []
            page_info = next((i for i in pages if i["page"] == p), None)
            if page_info is None and pages:
                page_info = pages[0]  # p 越界时回退默认P

            cid = page_info["cid"] if page_info else view["cid"]
            duration = page_info["duration"] if page_info else view["duration"]
            dimension = page_info["dimension"] if page_info else view["dimension"]
            desc = view["desc"]

            b3, b4 = await bili.get_buvid()
            video_playurl = await bili.get_video_playurl(url, cid, b3, b4)

        durl = video_playurl["data"]["durl"][0]
        video_url, backup_urls = self._video_urls(durl)
        content = desc.strip()
        if content == "-":
            content = ""
        return BiliVideoParseResult(
            title=data["View"]["title"],
            content=content,
            video=VideoRef(
                url=video_url,
                thumb_url=data["View"]["pic"],
                width=dimension.get("width", 0),
                height=dimension.get("height", 0),
                backup_urls=backup_urls,
                duration=duration,
            ),
        )
