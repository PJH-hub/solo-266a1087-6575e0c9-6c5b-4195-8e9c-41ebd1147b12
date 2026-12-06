"""运行配置：全部可通过环境变量覆盖，便于 Docker Compose 与本地验证。"""

from __future__ import annotations

import os
from dataclasses import dataclass

# 需求硬约束：单个上传文件必须严格小于 16 MiB（16 * 1024 * 1024 字节）。
MAX_FILE_SIZE = 16 * 1024 * 1024

# TFTP 固定 512 字节数据块（RFC 1350 默认块长）。
BLOCK_SIZE = 512

# 诊断日志接收单的单本上限天花板：运维经 API 填写的 max_bytes 最多 1 MiB。
LOG_MAX_LIMIT = 1 * 1024 * 1024

# 并发 WRQ 日志接收共用的暂存字节额度（默认 8 MiB）。
# 额度只统计“尚未落为正式日志”的暂存块字节；完成/失败即释放。
DEFAULT_LOG_STAGING_QUOTA = 8 * 1024 * 1024

# WRQ 接收侧空闲超时（秒）：超过该时长没有收到任何 DATA，判定引导端掉线，
# 清除本笔未完成暂存内容并把原单置为 failed（原单可重新 WRQ）。
DEFAULT_LOG_IDLE_TIMEOUT = 20.0


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default


@dataclass(frozen=True)
class Settings:
    data_dir: str = "/data"
    http_host: str = "0.0.0.0"
    http_port: int = 8000
    tftp_host: str = "0.0.0.0"
    tftp_port: int = 69
    # 等待当前块 ACK 的超时时间（秒）；超时即重发当前块。
    tftp_timeout: float = 1.0
    # 最多重发次数（不含首次发送）；用尽仍无 ACK 则该笔传输记为 failed。
    tftp_max_retries: int = 5
    max_file_size: int = MAX_FILE_SIZE
    # 运维为每笔日志单填写的接收上限不得超过该天花板（默认 1 MiB）。
    log_max_limit: int = LOG_MAX_LIMIT
    # 并发 WRQ 接收共用的暂存字节额度（字节）。
    log_staging_quota: int = DEFAULT_LOG_STAGING_QUOTA
    # WRQ 接收侧：多久没收到 DATA 即按超时清理本笔（秒）。
    log_idle_timeout: float = DEFAULT_LOG_IDLE_TIMEOUT

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            data_dir=os.environ.get("DATA_DIR", "/data"),
            http_host=os.environ.get("HTTP_HOST", "0.0.0.0"),
            http_port=_env_int("HTTP_PORT", 8000),
            tftp_host=os.environ.get("TFTP_HOST", "0.0.0.0"),
            tftp_port=_env_int("TFTP_PORT", 69),
            tftp_timeout=_env_float("TFTP_TIMEOUT", 1.0),
            tftp_max_retries=_env_int("TFTP_MAX_RETRIES", 5),
            max_file_size=_env_int("MAX_FILE_SIZE", MAX_FILE_SIZE),
            log_max_limit=_env_int("LOG_MAX_LIMIT", LOG_MAX_LIMIT),
            log_staging_quota=_env_int("LOG_STAGING_QUOTA", DEFAULT_LOG_STAGING_QUOTA),
            log_idle_timeout=_env_float("LOG_IDLE_TIMEOUT", DEFAULT_LOG_IDLE_TIMEOUT),
        )
