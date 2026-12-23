import asyncio
import hashlib
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace

from log import logger

logger = logger.bind(name="CookieHealth")

ALERT_FAIL_STREAK = 3
"""连续失败达到该次数时通知管理员"""


@dataclass
class CookieStat:
    fail_streak: int = 0
    last_success_at: float | None = None
    last_failure_at: float | None = None
    last_error: str | None = None
    alerted: bool = False


@dataclass(frozen=True)
class CookieAlert:
    platform_id: str
    cookie: str
    stat: CookieStat
    url: str


type CookieAlertNotifier = Callable[[CookieAlert], Awaitable[None]]


class CookieHealth:
    """cookie 使用情况统计, 只存内存, 重启后清零。
    实际用了 cookie 的解析失败 (错误带 cookie 字段) 算该 cookie 失败一次"""

    def __init__(self) -> None:
        # key 带 platform：同一 cookie 配两平台 streak 不跨平台合并
        self._stats: dict[tuple[str, str], CookieStat] = {}
        self._last_failed_url: dict[str, str] = {}
        self._notifier: CookieAlertNotifier | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self._testing: dict[tuple[str, str], int] = {}

    @staticmethod
    def _key(cookie: str, platform_id: str = "") -> tuple[str, str]:
        return platform_id, hashlib.sha256(cookie.encode()).hexdigest()

    def set_notifier(self, notifier: CookieAlertNotifier) -> None:
        self._notifier = notifier

    def get(self, cookie: str, platform_id: str = "") -> CookieStat | None:
        if platform_id:
            return self._stats.get(self._key(cookie, platform_id))
        # 无 platform 的旧调用：找任意平台下该 cookie 的记录
        digest = self._key(cookie)[1]
        for (_pid, key), stat in self._stats.items():
            if key == digest:
                return stat
        return None

    def is_alerted(self, cookie: str, platform_id: str = "") -> bool:
        stat = self.get(cookie, platform_id)
        return bool(stat and stat.alerted)

    def set_testing(self, cookies: list[str], testing: bool, platform_id: str = "") -> None:
        # 引用计数：并发测试同一 cookie 时先结束的不能清掉后者的标记
        for c in cookies:
            key = self._key(c, platform_id)
            if testing:
                self._testing[key] = self._testing.get(key, 0) + 1
            elif self._testing.get(key, 0) <= 1:
                self._testing.pop(key, None)
            else:
                self._testing[key] -= 1

    def is_testing(self, cookie: str, platform_id: str = "") -> bool:
        if platform_id:
            return self._key(cookie, platform_id) in self._testing
        digest = self._key(cookie)[1]
        return any(key == digest for _pid, key in self._testing)

    def last_failed_url(self, platform_id: str) -> str | None:
        return self._last_failed_url.get(platform_id)

    def record_success(self, cookie: str, platform_id: str = "") -> None:
        stat = self._stats.setdefault(self._key(cookie, platform_id), CookieStat())
        stat.fail_streak = 0
        stat.alerted = False
        stat.last_success_at = time.time()

    def record_failure(self, platform_id: str, cookie: str, error: Exception, url: str, *, alert: bool = True) -> None:
        stat = self._stats.setdefault(self._key(cookie, platform_id), CookieStat())
        stat.fail_streak += 1
        stat.last_failure_at = time.time()
        stat.last_error = str(error) or type(error).__name__
        self._last_failed_url[platform_id] = url

        if not alert or stat.fail_streak < ALERT_FAIL_STREAK or stat.alerted or not self._notifier:
            return
        stat.alerted = True
        # 告警传副本：发送前成功清零不能把告警里的 streak 改成 0
        task = asyncio.ensure_future(
            self._notifier(CookieAlert(platform_id, cookie, replace(stat), url))
        )
        self._tasks.add(task)
        task.add_done_callback(self._on_done)

    def _on_done(self, task: asyncio.Task[None]) -> None:
        self._tasks.discard(task)
        if not task.cancelled() and (exc := task.exception()) is not None:
            logger.opt(exception=exc).error("cookie 失效通知发送失败")

    def prune(self, cookies: set[str] | dict[str, set[str]]) -> None:
        """丢弃已不在配置中的 cookie 的统计/testing/最近失败链接。

        cookies 可传 {platform_id: {cookie,...}}（精确）或旧的
        全平台 cookie 集合。last_failed_url 可能带 xsec_token，
        平台 cookie 全删时一并清掉不永久保留。
        """
        if isinstance(cookies, dict):
            keep = {
                self._key(c, pid) for pid, values in cookies.items() for c in values
            }
            live_platforms = {pid for pid, values in cookies.items() if values}
        else:
            digests = {self._key(c)[1] for c in cookies}
            keep = {k for k in self._stats if k[1] in digests}
            live_platforms = {pid for pid, _ in keep}
        for key in list(self._stats.keys() - keep):
            del self._stats[key]
        for key in list(self._testing):
            if isinstance(cookies, dict) and key not in keep:
                del self._testing[key]
        for pid in list(self._last_failed_url):
            if pid not in live_platforms:
                del self._last_failed_url[pid]


cookie_health = CookieHealth()
