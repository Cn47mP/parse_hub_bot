"""单任务下载总量上限的唯一定义（审查复核 C7）。

此前三处各写一份 8GB：pipeline 看门狗按分配字节、下载后校验按
逻辑大小含附带文件、B站 Range 层按 probe total 且超限不标永久
白重试。现统一：同一常量、同一异常类型（永久失败），看门狗按
max(逻辑, 分配) 判定与下载后逻辑口径一致——预分配文件的逻辑
大小就是最终大小，多文件逻辑总和超限即最终超限，提前熔断。
"""

# 单文件 TG 上限 2GB、视频可分割，总量给 8GB 余量。
MAX_DOWNLOAD_TOTAL_BYTES = 8 * 1024**3


class DownloadTooLargeError(ValueError):
    """下载总量超上限：确定性失败，不步内重试、队列不自动重试。"""

    non_retryable = True
    permanent_failure = True
