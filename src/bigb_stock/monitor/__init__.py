"""极轻异步盘中盯盘与看门狗守护子系统（bigb_stock.monitor）。

所属层级：盘中实时监控层，部署于独立容器 ``bigb-monitor``（内存预算上限 192MB）。
架构红线：
- 严格遵循零重依赖隔离守卫（见 ``tests/test_architecture_guards.py``），
  严禁导入 DuckDB、Polars、PyArrow、Pandas、LightGBM、Matplotlib、Tushare 等重依赖，
  亦禁止跨层依赖 ``signal`` / ``ranker`` / ``eval_lab`` / ``review`` / ``ingest``。
- 统一导出盘中盯盘主循环（``MonitorRunner``）、计划热加载器（``WatchLoader``）、
  分时内存状态引擎（``IntradayStateEngine``）、三段式纪律评估器（``PlanEvaluator``）、
  执行出口（``AlertSink`` / ``QMTOrderSink``）及死信心跳看门狗函数。
"""

from bigb_stock.monitor.evaluator import PlanEvaluator
from bigb_stock.monitor.events import FeedAdapter
from bigb_stock.monitor.runner import MonitorRunner, is_monitor_active_time
from bigb_stock.monitor.sinks import AlertSink, ExecutionSink, QMTOrderSink
from bigb_stock.monitor.state import IntradayStateEngine, SymbolIntradayState
from bigb_stock.monitor.watch_loader import WatchLoader
from bigb_stock.monitor.watchdog import (
    BATCH_STATUS_FILENAME,
    HEARTBEAT_FILENAME,
    HealthCheckResult,
    check_batch_deadline,
    check_monitor_heartbeat,
    check_system_health,
    is_open_trading_day,
    write_batch_status_atomic,
    write_heartbeat_atomic,
)

__all__ = [
    "BATCH_STATUS_FILENAME",
    "HEARTBEAT_FILENAME",
    "AlertSink",
    "ExecutionSink",
    "FeedAdapter",
    "HealthCheckResult",
    "IntradayStateEngine",
    "MonitorRunner",
    "PlanEvaluator",
    "QMTOrderSink",
    "SymbolIntradayState",
    "WatchLoader",
    "check_batch_deadline",
    "check_monitor_heartbeat",
    "check_system_health",
    "is_monitor_active_time",
    "is_open_trading_day",
    "write_batch_status_atomic",
    "write_heartbeat_atomic",
]
