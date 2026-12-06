"""A 股 Level-2 逐笔成交全链路工具包（解析、母单微结构聚合、按股/年转置 ETL 与 DuckDB 秒查库）。

所属层级：Tier 1 扩展行情处理层（仅由 ``bigb-batch`` / 本地离线 ETL / ``bigb-api`` 按需只读加载，
严禁被极轻盯盘容器 ``bigb-monitor`` 导入）。

核心架构（适配飞牛 NAS 12TB 机械大盘 + 1TB 专用卷 + 8GB RAM）：
1. **关注名单逐笔明细按「股票 + 年份」转置存储**（``<store>/<EXCHANGE>/<CODE>/<YYYY>.parquet``）；
2. **全市场日频微结构精华表按交易日分区存储**（``BIGB_HOME/data/raw/l2_daily_micro/``）；
3. **按剩余性能 70% 硬顶调度**：线程与内存预算由 ``resources.compute_resource_budget`` 启动时锁定。

注意：本包采用 PEP 562 惰性导出——``import bigb_stock.l2.resources`` 不会连带导入 Polars，
CLI 因此可以先算出线程预算并设置 ``POLARS_MAX_THREADS`` 再加载重依赖。
"""

from __future__ import annotations

import importlib
from typing import Any

_EXPORTS: dict[str, str] = {
    "DEFAULT_LARGE_ORDER_YUAN": "bigb_stock.l2.aggregator",
    "DEFAULT_SUPER_ORDER_YUAN": "bigb_stock.l2.aggregator",
    "aggregate_stock_day_bars_1m": "bigb_stock.l2.aggregator",
    "aggregate_stock_day_micro": "bigb_stock.l2.aggregator",
    "DailyArchiveSource": "bigb_stock.l2.etl",
    "L2ETLConfig": "bigb_stock.l2.etl",
    "L2ETLReport": "bigb_stock.l2.etl",
    "compact_year_staging": "bigb_stock.l2.etl",
    "discover_daily_archives": "bigb_stock.l2.etl",
    "find_7z_binary": "bigb_stock.l2.etl",
    "process_single_day": "bigb_stock.l2.etl",
    "run_l2_etl": "bigb_stock.l2.etl",
    "L2_TICK_COLUMNS": "bigb_stock.l2.parser",
    "ParsedL2DayStock": "bigb_stock.l2.parser",
    "parse_l2_csv_bytes": "bigb_stock.l2.parser",
    "parse_l2_csv_file": "bigb_stock.l2.parser",
    "L2MicroDatasetPlugin": "bigb_stock.l2.plugin",
    "L2TickStore": "bigb_stock.l2.query",
    "format_time_ms": "bigb_stock.l2.query",
    "ResourceBudget": "bigb_stock.l2.resources",
    "compute_resource_budget": "bigb_stock.l2.resources",
    "load_symbols_file": "bigb_stock.l2.symbols",
}

__all__ = sorted(_EXPORTS)


def __getattr__(name: str) -> Any:
    mod_name = _EXPORTS.get(name)
    if mod_name is None:
        raise AttributeError(f"module 'bigb_stock.l2' has no attribute {name!r}")
    value = getattr(importlib.import_module(mod_name), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return __all__
