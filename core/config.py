import os
from pathlib import Path
from typing import Annotated, Any

from dotenv import load_dotenv
from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict
from sqlalchemy import make_url

# 项目根锚定（批次 F）：.env/data/downloads/DB 相对路径一律相对项目根，
# 不依赖 cwd——systemd WorkingDirectory 是项目根时行为不变，从任意
# 目录 `python /path/to/bot.py` 也能起。cwd 下有 .env 时优先用它
# （load_dotenv 不覆盖已设变量，先加载 cwd 的，再用项目根的补缺）。
PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(Path.cwd() / ".env")
load_dotenv(PROJECT_ROOT / ".env")

# 支持的界面语言（与 i18n.LANG_MAP 的键保持一致，有同步测试锁死；
# core 不能 import i18n——i18n 反过来 import core，会循环）。
SUPPORTED_LANGUAGES = frozenset(
    {
        "zh-hans", "zh-hant", "en-us", "ja-jp", "ko-kr", "fr-fr", "de-de",
        "es-es", "pt-br", "ru-ru", "it-it", "nl-nl", "pl-pl", "tr-tr",
        "vi-vn", "th-th", "id-id",
    }
)


class BotSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # 凭据用 SecretStr：repr / model_dump / 日志误打配置时不泄漏明文，
    # 使用处显式 get_secret_value()（bot.py、bot_session_name）。
    bot_token: SecretStr = Field(...)
    api_id: str = Field(...)
    api_hash: SecretStr = Field(...)
    bot_proxy: str | None = Field(default=None)
    bot_ipv6: bool = Field(default=False, description="使用 IPv6 连接 Telegram (IPv6-only 服务器需开启)")

    # ---- B 站登录（DASH 1080p）----
    # B 站登录凭证 SESSDATA（只来自 .env 的 BILI_SESSDATA）：配了之后 B 站视频
    # 走登录态 DASH，非大会员可到 1080p（上限），音视频合并后发送；
    # 不配则保持匿名 720p 行为不变。值绝不写进代码、日志或 commit。
    bili_sessdata: SecretStr | None = Field(default=None, description="B 站登录 SESSDATA（.env），用于 DASH 1080p")

    # ---- Pixiv 登录与代理 ----
    # Pixiv 登录凭证 PHPSESSID（只来自 .env 的 PIXIV_PHPSESSID）：配了之后
    # 能解析 R-18 作品（账号本身也要在 Pixiv 设置里开启 R-18 显示）；
    # 不配只能解析公开作品。值绝不写进代码、日志或 commit。
    pixiv_phpsessid: SecretStr | None = Field(default=None, description="Pixiv 登录 PHPSESSID（.env），用于 R-18 作品")
    # Pixiv 图片 CDN（i.pximg.net）拒绝数据中心 IP 直连（2026-12-12 生产机
    # 实测连接超时），默认走本机 Cloudflare WARP 的 proxy 模式出口；
    # PIXIV_PROXY= 空串表示直连不用代理。
    pixiv_proxy: str | None = Field(
        default="socks5://127.0.0.1:40000", description="Pixiv 专用代理，默认本机 WARP proxy，空串=直连"
    )
    data_path: Path = Field(default=Path("data"))
    language: str = Field(default="zh-hans")
    admin_ids: Annotated[list[int], NoDecode] = Field(default=[], description="Bot 管理员 ID, 逗号分隔")
    # 白名单完全由 .env 的 ALLOWED_USERS 提供；代码不内置任何用户 ID。
    # ALLOWED_USERS_OVERRIDE=true 时为空列表 = 不限制；默认空列表 = 无人可用（需显式配置）。
    allowed_users: Annotated[list[int], NoDecode] = Field(
        default=[],
        description="白名单用户 ID, 逗号分隔; 完全来自 .env",
    )
    cache_max_entries: int = Field(default=30000, ge=0, description="缓存最大条数, 0 为不限制")
    # 注：MAX_CONCURRENT_DOWNLOADS 已删除（审计第四批 #26，分道后失效）；
    # model_config extra="ignore"，.env 里残留该项不会报错。
    # 分道并发（§15.12）：图片/实况/动图与视频独立，视频堵不占图片名额。
    image_lane_concurrency: int = Field(
        default=6, ge=1,
        description="图片道并发(纯图片/实况照片/动图同时处理条数)",
    )
    video_lane_concurrency: int = Field(
        default=2, ge=1,
        description="视频道并发(含视频作品同时处理条数, 转码槽另限为1)",
    )
    cache_disabled: bool = Field(default=False, description="禁用缓存")

    # ---- 自动播放安全转码 ----
    # 发送前是否强制把视频转成 TG 可流式播放的 H.264+AAC+faststart MP4。
    # 开启后保证手机/桌面端信息流静音自动播放，代价是 HEVC/AV1 源可能需软件转码（耗时）。
    # 关闭后完全退回旧行为（仅 remux 换壳，HEVC 源仍无法自动播放）。
    autoplay_safe_transcode: bool = Field(
        default=True,
        description="发送前强制转码为可流式播放的 H.264 MP4; 关闭则退回旧行为",
    )
    # 无硬件编码器时，超过该时长/体积的 HEVC 源跳过转码直发原文件（性能与体验取舍），避免 bot 卡死
    autoplay_skip_transcode_max_duration: float = Field(
        default=600, gt=0, description="超过该时长(秒)且无硬件编码时跳过转码直发"
    )
    autoplay_skip_transcode_max_size: int = Field(
        default=500 * 1000**2, gt=0, description="超过该体积(字节)且无硬件编码时跳过转码直发"
    )

    rate_limit_enabled: bool = Field(default=False, description="启用解析速率限制")
    rate_limit_burst: int = Field(default=5, ge=0, description="突发请求阈值, 0 为不限制")
    rate_limit_burst_window: float = Field(default=60, gt=0, description="突发请求统计窗口, 单位秒")
    rate_limit_cooldown: float = Field(default=180, gt=0, description="触发限速后的冷却时间, 单位秒")
    rate_limit_throttle: int = Field(default=1, ge=0, description="冷却期内允许解析次数, 0 为禁止解析")
    rate_limit_throttle_window: float = Field(default=5, gt=0, description="冷却期内允许解析次数对应的统计窗口, 单位秒")
    # chat_id 在 RATE_LIMIT_BURST_WINDOW 秒内达到 RATE_LIMIT_BURST 次解析后，进入 RATE_LIMIT_COOLDOWN 秒冷却期;
    # 冷却期内每 RATE_LIMIT_THROTTLE_WINDOW 秒最多允许 RATE_LIMIT_THROTTLE 次解析.

    download_dir: Path = Path("downloads")

    database_url: str = Field(default="sqlite+aiosqlite:///data/db/database.db")

    debug: bool = Field(default=False)
    debug_skip_cleanup: bool = Field(default=False, description="跳过资源清理")

    demo_mode: bool = Field(default=False, description="启用演示模式")

    @field_validator("database_url")
    @classmethod
    def database_url_sqlite_only(cls, v: str) -> str:
        """仅支持 SQLite：迁移与 repo 含 SQLite 专属语法（INSERT OR
        IGNORE、partial index、sqlite insert 方言），且无 PG 驱动。
        非 SQLite URL 启动即明确报错，不留半成品支持（批次 F）。"""
        url = make_url(v)
        if url.get_backend_name() != "sqlite":
            raise ValueError("DATABASE_URL 仅支持 SQLite（sqlite+aiosqlite:///...）")
        # 相对文件路径锚定项目根（:memory: 与绝对路径不动）
        if url.database and url.database != ":memory:" and not Path(url.database).is_absolute():
            url = url.set(database=str(PROJECT_ROOT / url.database))
            return url.render_as_string(hide_password=False)
        return v

    def model_post_init(self, __context: Any) -> None:
        """模型初始化后的操作"""
        self.sessions_path.mkdir(parents=True, exist_ok=True)
        self.config_path.mkdir(parents=True, exist_ok=True)

        url = make_url(self.database_url)
        if url.get_backend_name() == "sqlite" and url.database:
            Path(url.database).parent.mkdir(parents=True, exist_ok=True)

    @property
    def sessions_path(self) -> Path:
        return self.data_path / "sessions"

    @property
    def config_path(self) -> Path:
        return self.data_path / "config"

    @property
    def bot_session_name(self) -> str:
        return f"bot_{self.bot_token.get_secret_value().split(':')[0]}"

    @field_validator("bot_proxy", "pixiv_proxy", mode="before")
    @classmethod
    def bot_proxy_init(cls, v: str | None) -> str | None:
        """BOT_PROXY= / PIXIV_PROXY= 空串视为未配置（pixiv 即直连）"""
        return v or None

    @field_validator("admin_ids", "allowed_users", mode="before")
    @classmethod
    def admin_ids_init(cls, v: str | list[int]) -> list[int] | list[str]:
        if isinstance(v, str):
            return [i.strip() for i in v.split(",") if i.strip()]
        return v

    @field_validator("allowed_users", mode="before")
    @classmethod
    def allowed_users_merge(cls, v):
        """白名单完全来自 .env 的 ALLOWED_USERS，代码默认值为空。

        ALLOWED_USERS_OVERRIDE=true 时为空列表 = 不限制。
        """
        builtin = BotSettings.model_fields["allowed_users"].default or []
        builtin = [int(i) for i in builtin]

        raw = os.environ.get("ALLOWED_USERS", "")
        if v is None:
            raw = raw if raw else ""
        elif isinstance(v, str):
            raw = v
        elif isinstance(v, (list, tuple, set)):
            raw = ",".join(str(i).strip() for i in v)
        else:
            raw = str(v)

        items = [i.strip() for i in raw.split(",") if i.strip()]
        if os.environ.get("ALLOWED_USERS_OVERRIDE", "").strip().lower() in ("1", "true", "yes", "on"):
            return items
        # 非法条目直接报错（与 admin_ids 一致）：静默丢弃会让拼写错误
        # 的白名单悄悄少一个人，排查时还以为配置生效了。
        out: list[int] = []
        for i in builtin + items:
            n = int(i)
            if n not in out:
                out.append(n)
        return out

    @field_validator("api_id", mode="before")
    @classmethod
    def api_id_init(cls, v: object) -> str:
        """API_ID 是 Telegram 分配的纯数字；空串/非数字启动即报错。

        只做数字校验不做长度/范围假设，避免误杀现有配置形态。
        """
        text = str(v).strip()
        if not text.isdigit():
            raise ValueError("API_ID 必须是纯数字")
        return text

    @field_validator("language")
    @classmethod
    def language_init(cls, v: str) -> str:
        if v not in SUPPORTED_LANGUAGES:
            raise ValueError(f"LANGUAGE 不支持: {v!r}, 支持: {sorted(SUPPORTED_LANGUAGES)}")
        return v

    @field_validator("data_path", "download_dir", mode="before")
    @classmethod
    def data_path_init(cls, v: str | Path) -> Path:
        p = Path(v) if isinstance(v, str) else v
        if not p.is_absolute():
            p = PROJECT_ROOT / p
        p.mkdir(exist_ok=True, parents=True)
        return p


class WatchdogSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=None,
        extra="ignore",
        env_prefix="WD_",
    )
    exit_flag: bool = Field(default=False)
    """退出标志（运行时状态，bot.stop 时置 True；不接受环境变量预置）"""
    reconnect_grace_seconds: int = Field(default=120, ge=1)
    """主连接断开后等待自动重连的时间(秒), 超时仍未恢复则结束进程交给容器重启。
    下限 1：0/负数会让 watchdog 立刻退出或 sleep 抛错失效。"""

    @field_validator("exit_flag", mode="before")
    @classmethod
    def exit_flag_init(cls, v: object) -> bool:
        """WD_EXIT_FLAG 预置会让断线被当成主动退出、watchdog 永不兜底。

        exit_flag 是进程内状态，只由 bot.stop() 运行时赋值，
        配置层一律忽略传入值从 False 开始。
        """
        return False


bs = BotSettings()  # type: ignore[call-arg]
ws = WatchdogSettings()

# 白名单完全来自 .env 的 ALLOWED_USERS，代码中不含任何用户 ID。
# 改白名单只需编辑 .env 的 ALLOWED_USERS 并重启服务，无需改代码。
# ALLOWED_USERS_OVERRIDE=true 时空列表 = 不限制。
ALLOWED_PARSE_USERS: list[int] = list(bs.allowed_users)
