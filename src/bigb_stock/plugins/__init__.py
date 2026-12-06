"""热插拔扩展插件体系统一导出入口（bigb_stock.plugins）。

所属层级：扩展插件基础设施层（运行于 ``bigb-batch`` / ``bigb-api``）。
核心组成：
- **契约与红线**（``contracts``）：定义 ``DatasetPlugin`` 及预留扩展协议，声明严禁插件越界覆盖的
  核心行情湖保留表集合 ``RESERVED_CORE_TABLES`` 与合法性校验器 ``validate_dataset_spec``；
- **自动发现注册表**（``registry``）：统一发现内置插件、``${BIGB_HOME}/plugins`` 外部热插拔目录与
  Python ``entry_points`` 插件，并应用 ``sources.toml`` 中的启停与数据集白名单配置；
- **统一沙箱执行器**（``runner``）：在拉数落盘全链路强制执行核心表写保护、日期防污校验、
  ``(code, exchange)`` / ``(source, theme_id)`` 身份对齐、禁 ``ts_code`` 落盘与原子写入。
"""

from bigb_stock.plugins.contracts import (
    RESERVED_CORE_TABLES,
    ChannelPlugin,
    DatasetPlugin,
    DatasetScope,
    DatasetSpec,
    IndicatorPlugin,
    IntelPlugin,
    PartitionMode,
    ScheduleMode,
    validate_dataset_spec,
)
from bigb_stock.plugins.registry import (
    ENTRY_POINT_GROUP,
    PluginOrigin,
    PluginRecord,
    PluginRegistry,
    discover_plugins,
)
from bigb_stock.plugins.runner import PluginRunner, PluginRunResult

__all__ = [
    "ENTRY_POINT_GROUP",
    "RESERVED_CORE_TABLES",
    "ChannelPlugin",
    "DatasetPlugin",
    "DatasetScope",
    "DatasetSpec",
    "IndicatorPlugin",
    "IntelPlugin",
    "PartitionMode",
    "PluginOrigin",
    "PluginRecord",
    "PluginRegistry",
    "PluginRunResult",
    "PluginRunner",
    "ScheduleMode",
    "discover_plugins",
    "validate_dataset_spec",
]
