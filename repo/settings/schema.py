from enum import Enum, StrEnum
from typing import Annotated, TypedDict

from pydantic import BaseModel, ConfigDict, Field

from db.models.settings import SettingsScope

CURRENT_SCHEMA_VERSION = 1


class VideoQuality(StrEnum):
    ULTRA = "ultra"  # 超高画质：最高分辨率（2K/4K 档多为 HEVC，需转码）
    HIGH = "high"  # 高画质：封顶 1080p，优先 H.264 直发
    NORMAL = "normal"  # 普通画质：封顶 720p，优先 H.264 直发


class ParseMode(StrEnum):
    PREVIEW = "preview"
    RAW = "raw"
    ZIP = "zip"


ALL_SCOPES = frozenset(SettingsScope)

POLICY_SCOPES = frozenset(
    [
        SettingsScope.USER,
        SettingsScope.GROUP,
        SettingsScope.FORUM_TOPIC,
        SettingsScope.CHANNEL,
    ]
)


class MergeStrategy(Enum):
    PREFERENCE = "preference"
    POLICY = "policy"
    UNION = "union"
    STRICT = "strict"


class ConfigMetadata:
    def __init__(self, scopes: frozenset[SettingsScope], merge_strategy: MergeStrategy = MergeStrategy.PREFERENCE):
        self.scopes = frozenset([scopes]) if isinstance(scopes, SettingsScope) else scopes
        self.merge_strategy = merge_strategy


class SettingsConfig(BaseModel):
    model_config = ConfigDict(extra="allow")  # 保留旧字段

    default_mode: Annotated[
        ParseMode,
        Field(description="默认解析模式"),
        ConfigMetadata(ALL_SCOPES, MergeStrategy.PREFERENCE),
    ] = ParseMode.PREVIEW

    auto_delete_url: Annotated[
        bool,
        Field(description="解析完成后自动删除分享链接"),
        ConfigMetadata(ALL_SCOPES, MergeStrategy.PREFERENCE),
    ] = False

    disabled_platforms: Annotated[
        list[str],
        Field(description="禁用的平台"),
        ConfigMetadata(
            POLICY_SCOPES,
            MergeStrategy.POLICY,
        ),
    ] = []

    enable_inline_raw_url: Annotated[
        bool,
        Field(description="启用内联模式的发送原始 URL 功能"),
        ConfigMetadata(frozenset([SettingsScope.USER]), MergeStrategy.STRICT),
    ] = False

    keep_error_log: Annotated[
        bool,
        Field(description="保留错误日志"),
        ConfigMetadata(ALL_SCOPES, MergeStrategy.PREFERENCE),
    ] = True

    hide_source: Annotated[
        bool,
        Field(description="隐藏底部 Source 超链接"),
        ConfigMetadata(ALL_SCOPES, MergeStrategy.PREFERENCE),
    ] = False

    noprogress: Annotated[
        bool,
        Field(description="禁用解析进度, 直接发送结果"),
        ConfigMetadata(POLICY_SCOPES, MergeStrategy.POLICY),
    ] = False

    video_cover: Annotated[
        bool,
        Field(description="启用视频封面"),
        ConfigMetadata(ALL_SCOPES, MergeStrategy.PREFERENCE),
    ] = True

    reply_msg: Annotated[
        bool,
        Field(description="回复消息"),
        ConfigMetadata(ALL_SCOPES, MergeStrategy.PREFERENCE),
    ] = True

    custom_content: Annotated[
        bool,
        Field(description="插入自定义文案到解析结果"),
        ConfigMetadata(frozenset([SettingsScope.CHANNEL, SettingsScope.USER]), MergeStrategy.STRICT),
    ] = False

    hide_title: Annotated[
        bool,
        Field(description="隐藏标题"),
        ConfigMetadata(ALL_SCOPES, MergeStrategy.PREFERENCE),
    ] = False

    hide_desc: Annotated[
        bool,
        Field(description="隐藏简介"),
        ConfigMetadata(ALL_SCOPES, MergeStrategy.PREFERENCE),
    ] = False

    rich_mode: Annotated[
        bool,
        Field(description="使用 Telegram 富文本替代 Telegraph"),
        ConfigMetadata(ALL_SCOPES, MergeStrategy.PREFERENCE),
    ] = False

    article_rich_text: Annotated[
        bool,
        Field(description="文章使用富文本发送，关闭则配图+文本"),
        ConfigMetadata(ALL_SCOPES, MergeStrategy.PREFERENCE),
    ] = True

    rich_media_mode: Annotated[
        bool,
        Field(description="图文/多媒体使用 Telegram 富文本发送"),
        ConfigMetadata(ALL_SCOPES, MergeStrategy.PREFERENCE),
    ] = False

    rich_slideshow: Annotated[
        bool,
        Field(description="富文本媒体使用幻灯片布局, 关闭为拼图"),
        ConfigMetadata(ALL_SCOPES, MergeStrategy.PREFERENCE),
    ] = True

    slideshow_keep_music: Annotated[
        bool,
        Field(description="轮播视频保留音乐（补帧转码），关闭则拆图发送"),
        ConfigMetadata(ALL_SCOPES, MergeStrategy.PREFERENCE),
    ] = False

    twitter_live_photo: Annotated[
        bool,
        Field(description="推特短视频转实况照片，关闭则按普通视频发送"),
        ConfigMetadata(ALL_SCOPES, MergeStrategy.PREFERENCE),
    ] = True

    hdr_passthrough: Annotated[
        bool,
        Field(description="HDR 视频原样直通不转码，关闭则转 H.264 SDR 发送"),
        ConfigMetadata(ALL_SCOPES, MergeStrategy.PREFERENCE),
    ] = False

    video_quality: Annotated[
        VideoQuality,
        Field(description="视频画质：超高=最高分辨率，高=1080p，普通=720p"),
        ConfigMetadata(ALL_SCOPES, MergeStrategy.PREFERENCE),
    ] = VideoQuality.ULTRA

    hide_error: Annotated[
        bool,
        Field(description="解析错误时不发送错误日志消息"),
        ConfigMetadata(POLICY_SCOPES, MergeStrategy.POLICY),
    ] = False

    def __str__(self) -> str:
        return self.model_dump_json(indent=4, ensure_ascii=True)


DEFAULT_SETTINGS_CONFIG = SettingsConfig()


class ConfigPatch(TypedDict, total=False):
    """SettingsConfig 的 patch 形态: 字段集必须与 SettingsConfig 保持一致。

    定义放在 schema 旁, 与模型同处一处, 避免在 service 层另列一份字段表
    （见 test/test_step4_unification.py 的字段集一致性测试）。
    """

    default_mode: ParseMode
    auto_delete_url: bool
    disabled_platforms: list[str]
    enable_inline_raw_url: bool
    keep_error_log: bool
    hide_source: bool
    noprogress: bool
    video_cover: bool
    reply_msg: bool
    custom_content: bool
    hide_desc: bool
    hide_title: bool
    rich_mode: bool
    article_rich_text: bool
    rich_media_mode: bool
    rich_slideshow: bool
    hide_error: bool
    slideshow_keep_music: bool
    twitter_live_photo: bool
    hdr_passthrough: bool
    video_quality: VideoQuality


def get_config_metadata(field_name: str) -> ConfigMetadata:
    """取 SettingsConfig 某字段的 ConfigMetadata, 缺失则报错。"""
    field = SettingsConfig.model_fields[field_name]
    for metadata in field.metadata:
        if isinstance(metadata, ConfigMetadata):
            return metadata
    raise RuntimeError(f"配置字段 {field_name} 缺少 ConfigMetadata")


def fields_for_scope(scope: SettingsScope) -> frozenset[str]:
    """该 scope 下可写的配置字段名集合。"""
    fields = []
    for field_name, field in SettingsConfig.model_fields.items():
        for metadata in field.metadata:
            if isinstance(metadata, ConfigMetadata) and scope in metadata.scopes:
                fields.append(field_name)
                break
    return frozenset(fields)
