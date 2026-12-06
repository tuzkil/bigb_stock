"""同花顺云端自选股单向只读同步插件包（bigb_stock.plugins.builtin.ths_watchlist）。

所属层级：内置业务集成插件（纯 Linux/NAS 个人低频轮询方案，写入第三层 PostgreSQL 业务库，
绝不污染第一层行情湖 ``data/raw/``）。
统一导出云端只读客户端（``ThsCloudClient``）、异常类、Cookie Fernet 加解密工具、
单向软停用同步服务（``ThsWatchlistSyncService``）以及 CLI 联调验证函数（``run_ths_poc``）。
"""

from bigb_stock.plugins.builtin.ths_watchlist.client import (
    DEFAULT_THS_BASE_URL,
    DEFAULT_THS_WATCHLIST_PATH,
    ThsAuthExpiredError,
    ThsClientError,
    ThsCloudClient,
    ThsRemoteStock,
)
from bigb_stock.plugins.builtin.ths_watchlist.sync import (
    DEFAULT_THS_GROUP,
    ThsWatchlistSyncService,
    decrypt_cookie,
    encrypt_cookie,
    resolve_ths_encryption_key,
    run_ths_poc,
)

__all__ = [
    "DEFAULT_THS_BASE_URL",
    "DEFAULT_THS_GROUP",
    "DEFAULT_THS_WATCHLIST_PATH",
    "ThsAuthExpiredError",
    "ThsClientError",
    "ThsCloudClient",
    "ThsRemoteStock",
    "ThsWatchlistSyncService",
    "decrypt_cookie",
    "encrypt_cookie",
    "resolve_ths_encryption_key",
    "run_ths_poc",
]
