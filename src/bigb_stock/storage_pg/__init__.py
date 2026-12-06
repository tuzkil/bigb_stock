"""PostgreSQL 业务单库持久化层（三层物理隔离中的第三层）统一导出入口。

本包负责管理 bigb_stock 的全部业务状态持久化，与第一层本地行情湖（Parquet/DuckDB）
及第二层外部只读情报保持严格物理隔离，核心能力涵盖：
1. 编号 SQL 版本化迁移与防篡改校验（``migrator``）；
2. 统一仓储协议 ``BigBRepository`` 及双后端实现：生产 ``PostgresRepository`` 与离线测试 ``InMemoryRepository``（``repo``）；
3. 行情湖到本地业务库 ``stocks_dim`` 股票维表的单向只读同步（``sync_dim``）；
4. 启用自选标的校验与 ``workspace/manual_watch.json`` 原子导出（``exporter``）。
"""

from bigb_stock.storage_pg.exporter import (
    export_manual_watch_json,
    validate_watch_item_for_export,
)
from bigb_stock.storage_pg.migrator import (
    MIGRATIONS_DIR,
    discover_migrations,
    resolve_pg_dsn,
    run_migrations,
)
from bigb_stock.storage_pg.repo import (
    DEFAULT_DUAL_BOLL_INSTANCES,
    DEFAULT_PENDING_TTL_SEC,
    MAX_ACTIVE_PENDING_PER_USER,
    AlertHistoryRecord,
    BigBRepository,
    CaseKnowledgeRecord,
    ChartPresetRecord,
    CustomIndicatorRecord,
    InMemoryRepository,
    LLMToolAuditRecord,
    PendingAmbiguityError,
    PendingConfirmationError,
    PendingConfirmationRecord,
    PendingExpiredError,
    PendingLimitError,
    PostgresRepository,
    StockDimRecord,
    ThsSyncStateRecord,
    WatchAuditRecord,
    WatchItemRecord,
    preview_watchlist_import,
    validate_watch_item_fields,
)
from bigb_stock.storage_pg.sync_dim import sync_stocks_dim_from_parquet

# 对外公开的稳定导出符号清单（按字母序排列）
__all__ = [
    "AlertHistoryRecord",
    "BigBRepository",
    "CaseKnowledgeRecord",
    "ChartPresetRecord",
    "CustomIndicatorRecord",
    "DEFAULT_DUAL_BOLL_INSTANCES",
    "DEFAULT_PENDING_TTL_SEC",
    "InMemoryRepository",
    "LLMToolAuditRecord",
    "MAX_ACTIVE_PENDING_PER_USER",
    "MIGRATIONS_DIR",
    "PendingAmbiguityError",
    "PendingConfirmationError",
    "PendingConfirmationRecord",
    "PendingExpiredError",
    "PendingLimitError",
    "PostgresRepository",
    "StockDimRecord",
    "ThsSyncStateRecord",
    "WatchAuditRecord",
    "WatchItemRecord",
    "discover_migrations",
    "export_manual_watch_json",
    "preview_watchlist_import",
    "resolve_pg_dsn",
    "run_migrations",
    "sync_stocks_dim_from_parquet",
    "validate_watch_item_fields",
    "validate_watch_item_for_export",
]
