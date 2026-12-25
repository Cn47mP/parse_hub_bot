import errno
import os
import random
import stat
from pathlib import Path
from typing import Any

from parsehub.types import Platform as PPlatform
from pydantic import (
    AnyUrl,
    BaseModel,
    ConfigDict,
    SecretStr,
    ValidationError,
    field_serializer,
    field_validator,
)
from yaml import MarkedYAMLError, YAMLError, safe_dump, safe_load

from log import logger, redact_text
from utils.helpers import mask_secret

from .config import bs

logger = logger.bind(name="PlatformConfig")

PLATFORM_CONFIG_FILE = bs.config_path / "platform_config.yaml"
PROXY_SCHEMES = ("http", "https", "socks5", "socks5h")

# pixiv 是 fork 新增平台，不在上游 Platform 枚举里，但平台配置
# （cookie/代理）同样按 id 索引，导入校验必须认它。
KNOWN_PLATFORM_IDS = frozenset({p.id for p in PPlatform} | {"pixiv"})
# 没配任何代理时默认走 WARP（复用 PIXIV_PROXY 出口）的平台：
# twitter 的 video.twimg.com/pbs.twimg.com 没有 AAAA 记录，生产机
# IPv6-only 只能走 DNS64/NAT64 合成地址，2026-12-23 实测下载
# 1-5KB/s 滴速、封面超时；同一文件走 WARP 4.6-5.8MB/s。
# 平台级/全局代理配置优先，disable_*_proxy 可强制直连。
WARP_DEFAULT_PLATFORMS = frozenset({"twitter"})


def _warp_default_proxy(platform_id: str) -> str | None:
    if platform_id in WARP_DEFAULT_PLATFORMS:
        return bs.pixiv_proxy or None
    return None
_TOP_LEVEL_KEYS = frozenset({"default_parser_proxies", "default_downloader_proxies", "platforms"})


def _validation_error_text(e: ValidationError) -> str:
    """把 pydantic 错误压成 loc+msg：默认 str(e) 含 input_value，
    cookie/代理凭据会原样进错误消息（再进日志/管理员面板）。"""
    parts = []
    for err in e.errors():
        loc = ".".join(str(x) for x in err["loc"])
        parts.append(f"{loc}: {err['msg']}" if loc else err["msg"])
    return redact_text("; ".join(parts))


def _yaml_error_text(e: YAMLError) -> str:
    """YAML 错误只报位置与问题类型：默认 str(e) 带出错行原文片段，
    配置文件里那一行可能正是 cookie。"""
    if isinstance(e, MarkedYAMLError) and e.problem_mark is not None:
        mark = e.problem_mark
        return f"第 {mark.line + 1} 行第 {mark.column + 1} 列: {e.problem or '格式错误'}"
    return "格式错误"


def _check_proxy_schemes(urls: list[AnyUrl] | None) -> list[AnyUrl] | None:
    if urls:
        for url in urls:
            if url.scheme not in PROXY_SCHEMES:
                raise ValueError(f"不支持的代理协议: {url.scheme}, 支持: {', '.join(PROXY_SCHEMES)}")
    return urls


class PlatformConfigError(ValueError):
    pass


class MaskedSecretStr(SecretStr):
    def _display(self) -> str:
        value = self._secret_value
        return mask_secret(value)


def url_str(url: AnyUrl) -> str:
    """去掉 AnyUrl 自动补上的根路径 `/`"""
    s = str(url)
    if url.path == "/" and not url.query and not url.fragment and s.endswith("/"):
        return s[:-1]
    return s


class Platform(BaseModel):
    model_config = ConfigDict(extra="forbid")

    disable_parser_proxy: bool = False
    disable_downloader_proxy: bool = False
    parser_proxies: list[AnyUrl] | None = None
    downloader_proxies: list[AnyUrl] | None = None
    cookies: list[MaskedSecretStr] | None = None

    @field_validator("parser_proxies", "downloader_proxies")
    @classmethod
    def _proxy_schemes(cls, v: list[AnyUrl] | None) -> list[AnyUrl] | None:
        return _check_proxy_schemes(v)

    @field_validator("cookies", mode="before")
    @classmethod
    def _clean_cookies(cls, v: Any) -> Any:
        """cookie 去空/去重（批次 E #5）：空串被抽中等于没配，
        重复条目让坏 cookie 被抽中的概率翻倍。"""
        if not isinstance(v, list):
            return v
        seen: set[str] = set()
        cleaned: list[Any] = []
        for item in v:
            value = item.get_secret_value() if isinstance(item, SecretStr) else item
            if not isinstance(value, str):
                cleaned.append(item)
                continue
            value = value.strip()
            if not value or value in seen:
                continue
            seen.add(value)
            cleaned.append(value)
        return cleaned or None

    @field_serializer("cookies")
    def serialize_cookies(self, cookies: list[SecretStr] | None) -> list[str] | None:
        if cookies is None:
            return None
        return [str(cookie) for cookie in cookies]

    def cookie_values(self) -> list[str]:
        return [c.get_secret_value() for c in self.cookies or []]

    def roll_cookie(self, exclude: set[str] | None = None) -> MaskedSecretStr | None:
        """抽一枚 cookie；exclude 里的不抽（attempt 间不放回，
        保证多 cookie 时轮换覆盖而不是反复抽同一枚）。"""
        candidates = [
            c for c in self.cookies or [] if not exclude or c.get_secret_value() not in exclude
        ]
        if not candidates:
            return None
        return random.choice(candidates)

    def roll_parser_proxy(self) -> str | None:
        if not self.parser_proxies:
            return None
        return str(random.choice(self.parser_proxies))

    def roll_downloader_proxy(self) -> str | None:
        if not self.downloader_proxies:
            return None
        return str(random.choice(self.downloader_proxies))

    def to_data(self) -> dict[str, Any]:
        """导出为可写回 yaml 的数据, cookie 为明文"""
        data: dict[str, Any] = {}
        if self.disable_parser_proxy:
            data["disable_parser_proxy"] = True
        if self.disable_downloader_proxy:
            data["disable_downloader_proxy"] = True
        if self.parser_proxies is not None:
            data["parser_proxies"] = [url_str(u) for u in self.parser_proxies]
        if self.downloader_proxies is not None:
            data["downloader_proxies"] = [url_str(u) for u in self.downloader_proxies]
        if self.cookies:
            data["cookies"] = [c.get_secret_value() for c in self.cookies]
        return data


class PlatformsConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    default_parser_proxies: list[AnyUrl] | None = None
    default_downloader_proxies: list[AnyUrl] | None = None
    platforms: dict[str, Platform] = {}

    @field_validator("default_parser_proxies", "default_downloader_proxies")
    @classmethod
    def _proxy_schemes(cls, v: list[AnyUrl] | None) -> list[AnyUrl] | None:
        return _check_proxy_schemes(v)

    @classmethod
    def load_config(cls, file: Path) -> "PlatformsConfig":
        # 启动降级（E2）：未知键/坏条目告警跳过继续跑，不因旧配置
        # 残留键起不来；导入路径 parse_text 仍整份严格拒绝。
        try:
            return cls.read_file(file)
        except PlatformConfigError as e:
            logger.warning(f"platform_config.yaml 有误，降级加载: {e}")
            try:
                data = safe_load(file.read_text(encoding="utf-8")) if file.exists() else None
            except Exception:
                return cls()
            if not isinstance(data, dict):
                return cls()
            cleaned = {k: v for k, v in data.items() if k in _TOP_LEVEL_KEYS}
            raw_platforms = cleaned.get("platforms")
            if isinstance(raw_platforms, dict):
                kept = {}
                for name, pdata in raw_platforms.items():
                    if name not in KNOWN_PLATFORM_IDS or not isinstance(pdata, dict):
                        logger.warning(f"跳过未知/坏平台配置: {name}")
                        continue
                    known = {k: v for k, v in pdata.items() if k in Platform.model_fields}
                    try:
                        Platform(**known)
                    except ValidationError as ve:
                        logger.warning(f"跳过坏平台配置 [{name}]: {_validation_error_text(ve)}")
                        continue
                    kept[name] = known
                cleaned["platforms"] = kept
            try:
                return cls.from_data(cleaned)
            except PlatformConfigError as e2:
                logger.warning(f"platform_config.yaml 降级仍失败，用空配置: {e2}")
                return cls()

    @classmethod
    def read_file(cls, file: Path) -> "PlatformsConfig":
        """读取配置文件, 配置有误时抛出 PlatformConfigError"""
        if not file.exists():
            logger.info("未找到 platform_config.yaml, 跳过加载")
            return cls()

        try:
            with open(file, encoding="utf-8") as f:
                data = safe_load(f)
        except YAMLError as e:
            raise PlatformConfigError(f"platform_config.yaml 格式错误: {_yaml_error_text(e)}") from e

        if not data:
            logger.info("platform_config.yaml 为空, 跳过加载")
            return cls()

        pc = cls.from_data(data)
        # 只打结构不打值：配置里有 cookie 与带凭据的代理 URL。
        logger.debug(
            f"已载入平台配置: platforms={sorted(pc.platforms)}, "
            f"default_parser_proxies={len(pc.default_parser_proxies or [])}, "
            f"default_downloader_proxies={len(pc.default_downloader_proxies or [])}"
        )
        return pc

    @classmethod
    def parse_text(cls, text: str) -> "PlatformsConfig":
        """解析 yaml 文本, 配置有误时抛出 PlatformConfigError"""
        try:
            data = safe_load(text)
        except YAMLError as e:
            raise PlatformConfigError(f"platform_config.yaml 格式错误: {_yaml_error_text(e)}") from e
        return cls.from_data(data) if data else cls()

    @classmethod
    def from_data(cls, data: Any) -> "PlatformsConfig":
        if not isinstance(data, dict):
            raise PlatformConfigError("platform_config.yaml 顶层必须是键值对")

        # 未知顶层键直接报错：拼写错误（如 platfroms）此前被静默丢弃，
        # 导入时整份替换落盘等于把原配置清空。
        unknown = [str(k) for k in data if k not in _TOP_LEVEL_KEYS]
        if unknown:
            shown = ", ".join(redact_text(k)[:40] for k in unknown)
            raise PlatformConfigError(
                f"platform_config.yaml 未知顶层键: {shown}, 支持: {sorted(_TOP_LEVEL_KEYS)}"
            )

        platforms: dict[str, Platform] = {}
        raw_platforms = data.get("platforms")
        if raw_platforms is not None:
            if not isinstance(raw_platforms, dict):
                raise PlatformConfigError("platform_config.yaml 的 platforms 必须是键值对")
            for name, pdata in raw_platforms.items():
                if name not in KNOWN_PLATFORM_IDS:
                    raise PlatformConfigError(
                        f"平台 [{redact_text(str(name))[:40]}] 不存在, "
                        f"支持的平台id: {sorted(KNOWN_PLATFORM_IDS)}"
                    )
                if pdata is None:
                    continue
                if not isinstance(pdata, dict):
                    raise PlatformConfigError(f"平台 [{name}] 配置必须是键值对")
                if not pdata:
                    continue
                try:
                    platforms[name] = Platform(**pdata)
                except ValidationError as e:
                    raise PlatformConfigError(
                        f"平台 [{name}] 配置错误: {_validation_error_text(e)}"
                    ) from e

        try:
            return cls(
                default_parser_proxies=cls._2l(data.get("default_parser_proxies", None)),
                default_downloader_proxies=cls._2l(data.get("default_downloader_proxies", None)),
                platforms=platforms,
            )
        except ValidationError as e:
            raise PlatformConfigError(f"全局默认代理配置错误: {_validation_error_text(e)}") from e

    def to_data(self) -> dict[str, Any]:
        """导出为可写回 yaml 的数据, cookie 为明文"""
        data: dict[str, Any] = {}
        if self.default_parser_proxies is not None:
            data["default_parser_proxies"] = [url_str(u) for u in self.default_parser_proxies]
        if self.default_downloader_proxies is not None:
            data["default_downloader_proxies"] = [url_str(u) for u in self.default_downloader_proxies]
        platforms = {pid: pdata for pid, p in self.platforms.items() if (pdata := p.to_data())}
        if platforms:
            data["platforms"] = platforms
        return data

    def save(self, file: Path) -> None:
        """原子写入配置文件; 文件被单独挂载 (Docker bind mount) 无法替换时退回直接覆盖写入。

        配置含 cookie/代理凭据：临时文件以 0600 创建（不跟随预置的
        符号链接），写完 fsync 再 replace；原文件已存在时保留其权限
        （此前 tmp 默认 0644 会把手工收紧的 0600 放宽）。
        """
        text = safe_dump(self.to_data(), allow_unicode=True, sort_keys=False)
        original_mode = min(stat.S_IMODE(file.stat().st_mode), 0o600) if file.exists() else 0o600  # A13 强制 ≤0600
        tmp = file.with_name(f"{file.name}.tmp")
        flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(tmp, flags, 0o600)
        try:
            os.fchmod(fd, 0o600)  # tmp 预先存在时 open 的 mode 不生效
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                fd = -1
                f.write(text)
                f.flush()
                os.fsync(f.fileno())
        finally:
            if fd >= 0:
                os.close(fd)
        os.chmod(tmp, original_mode)
        try:
            os.replace(tmp, file)
        except OSError as e:
            tmp.unlink(missing_ok=True)
            if e.errno != errno.EBUSY:
                raise
            # bind mount 无法 replace：原地截断写，inode 与权限不变。
            fd = os.open(file, os.O_WRONLY | os.O_TRUNC)
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(text)
                f.flush()
                os.fsync(f.fileno())
            return
        # 目录项落盘（best-effort，个别文件系统不支持目录 fsync）。
        try:
            dir_fd = os.open(file.parent, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError:
            pass

    def update_from(self, other: "PlatformsConfig") -> None:
        """原地替换为另一份配置, 已导入 pl_cfg 的模块会同步看到新值"""
        for name in type(self).model_fields:
            setattr(self, name, getattr(other, name))

    @staticmethod
    def _2l[T](v: T | list[T] | None) -> list[T] | None:
        if v is None:
            return None
        if isinstance(v, list):
            return v
        return [v]

    def get(self, platform_id: str) -> Platform | None:
        return self.platforms.get(platform_id)

    def roll_cookie(
        self, platform_id: str, exclude: set[str] | None = None
    ) -> MaskedSecretStr | None:
        if not (pc := self.get(platform_id)):
            return None
        return pc.roll_cookie(exclude)

    def cookie_values(self, platform_id: str) -> list[str]:
        pc = self.get(platform_id)
        return pc.cookie_values() if pc else []

    def roll_parser_proxy(self, platform_id: str) -> str | None:
        if not (pc := self.get(platform_id)):
            pc = Platform()
        if pc.disable_parser_proxy:
            return "direct" if platform_id == "pixiv" else None  # E13 面板直连生效

        if platform_proxy := pc.roll_parser_proxy():
            return platform_proxy
        if platform_id == "pixiv":
            # Pixiv 有专用 PIXIV_PROXY（默认 WARP）；没配平台级代理时
            # 返回 None 让解析器走专用代理，不被通用 default 覆盖。
            return None
        if self.default_parser_proxies:
            return str(random.choice(self.default_parser_proxies))
        return _warp_default_proxy(platform_id)

    def roll_downloader_proxy(self, platform_id: str) -> str | None:
        if not (pc := self.get(platform_id)):
            pc = Platform()
        if pc.disable_downloader_proxy:
            return "direct" if platform_id == "pixiv" else None

        if platform_proxy := pc.roll_downloader_proxy():
            return platform_proxy
        if platform_id == "pixiv":
            return None
        if self.default_downloader_proxies:
            return str(random.choice(self.default_downloader_proxies))
        return _warp_default_proxy(platform_id)


pl_cfg = PlatformsConfig.load_config(PLATFORM_CONFIG_FILE)
