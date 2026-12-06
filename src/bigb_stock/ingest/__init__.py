"""行情数据采集与入湖子包（Ingest Layer）。

本模块处于 bigb_stock 的第一层（Tier 1 权威行情湖写入层），统一对外导出：
- 数据源协议与能力注册表（``BatchDataProvider`` / ``ProviderRegistry``）；
- Pro/Free 双线增量同步管线、``adj_factor`` 对齐闸门与每小时滴灌补数（``IngestPipeline``）；
- 数据清洗标准化器与质量校验报告（``DataNormalizer`` / ``generate_quality_report``）；
- 沪深北交易所本地涨跌停价精确公式与交叉校验（``calc_stk_limit`` / ``cross_validate_stk_limit``）；
- 短线复盘日频采集器与历史种子 Parquet 迁移工具（``ShortlineDailyCollector`` / ``migrate_seed_parquet``）；
- Parquet 原子落盘与 DuckDB 同步元数据目录（``MetaCatalog`` / ``write_parquet_atomic``）。

架构约束：仅由离线批处理容器（``bigb-batch``）调用写入 ``$BIGB_HOME/data/raw/``，
``bigb-api`` 以 ``:ro`` 只读方式消费，严禁业务层绕过本包直接写入行情湖。
"""

from bigb_stock.ingest.base import BatchDataProvider, ProviderRegistry
from bigb_stock.ingest.local_calc import (
    ST_LIMIT_10PCT_EFFECTIVE_DATE,
    build_local_stk_limit_rows,
    calc_local_stk_limit,
    calc_stk_limit,
    compute_amplitude_pct,
    cross_validate_stk_limit,
)
from bigb_stock.ingest.migrate import DAILY_TABLES, MigrationReport, migrate_seed_parquet
from bigb_stock.ingest.normalizer import DataNormalizer, QualityReport
from bigb_stock.ingest.pipeline import (
    DEFAULT_SYNC_TABLES,
    FREE_SYNC_TABLES,
    AlignmentStatus,
    IngestPipeline,
    build_default_registry,
    compress_date_ranges,
)
from bigb_stock.ingest.quality_report import (
    SHORTLINE_DAILY_TABLES,
    DailyQualityReport,
    TableQualityItem,
    generate_quality_report,
    run_quality_report,
    write_batch_status,
)
from bigb_stock.ingest.shortline_daily import (
    ShortlineCollectResult,
    ShortlineDailyCollector,
)
from bigb_stock.ingest.storage import (
    MetaCatalog,
    audit_missing_partitions,
    list_partition_dates,
    partition_path,
    write_df_parquet_atomic,
    write_parquet_atomic,
)

__all__ = [
    "DAILY_TABLES",
    "DEFAULT_SYNC_TABLES",
    "FREE_SYNC_TABLES",
    "SHORTLINE_DAILY_TABLES",
    "ST_LIMIT_10PCT_EFFECTIVE_DATE",
    "AlignmentStatus",
    "BatchDataProvider",
    "DailyQualityReport",
    "DataNormalizer",
    "IngestPipeline",
    "MetaCatalog",
    "MigrationReport",
    "ProviderRegistry",
    "QualityReport",
    "ShortlineCollectResult",
    "ShortlineDailyCollector",
    "TableQualityItem",
    "audit_missing_partitions",
    "build_default_registry",
    "build_local_stk_limit_rows",
    "calc_local_stk_limit",
    "calc_stk_limit",
    "compress_date_ranges",
    "compute_amplitude_pct",
    "cross_validate_stk_limit",
    "generate_quality_report",
    "list_partition_dates",
    "migrate_seed_parquet",
    "partition_path",
    "run_quality_report",
    "write_batch_status",
    "write_df_parquet_atomic",
    "write_parquet_atomic",
]
