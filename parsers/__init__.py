"""项目自有的 parsehub 平台解析器（永久实现，不是临时补丁）。

上游 parsehub 有几个已知缺陷，用户已明确上游不可能修、就在项目里修。
这里是项目自己的六个平台解析器，在 services.ParseService 经由的
parsers.hub.ForkParseHub 里优先选用，不再改动上游类的任何属性。

fork 优先：下面每一处都是对上游 bug 的修复，冲突时 fork 行为生效，
上游变了也不要改成“以上游为准”。parsehub 跟随上游更新、不钉版本
（用户 2026-12-14 决定），上游改版后留意 fork 解析器要不要跟着改，
绝不是提醒删 fork 逻辑。

parsers/ 里只留“必须在上游 parse 内部、结果返回前生效”的修正：
- parsers/fork_bilibili.py：项目自有的 B 站解析器。buvid 指纹在请求时
  就要带上（ForkBiliAPI.get_video_info），视频解析是项目自己的实现
  （ForkBiliParse.bili_api_parse，用 provider API 调接口、自己组装结果）。
- parsers/fork_douyin.py：项目自有的抖音解析器。实况照片取原图 url_list，
  不取视频封面（ForkDouyinApiResult._parse_images 是项目自己的图文解析实现）。
- parsers/fork_weibo.py：项目自有的微博解析器。API 层先清洗原始字典
  （sanitize_weibo_status：非媒体卡片标成 article，上游不再抛 KeyError），
  再由项目自己的 _do_parse 组装结果，实况照片取 largest 全尺寸图。
- parsers/fork_pixiv.py：上游没有的平台，新增实现（插画/漫画/ugoira/小说）。
- parsers/fork_weixin.py：微信图文取原图，不取上游误取的带水印版。
- parsers/fork_xhs.py：小红书轮播视频笔记附带 imageList 原图列表。
- parsers/hub.py：优先走项目自有的解析器，其余走上游。

已经搬进项目自己代码的修正（不在 parsers/ 里）：
- 分享文案清洗（剥离粘连中文）：services/parser.py，ParseService 入口清洗。
- 微博实况照片 ext 修正：services/parser.py，ParseService.parse 返回后
  由 normalize_parse_result 按静态图真实后缀修正。
"""
