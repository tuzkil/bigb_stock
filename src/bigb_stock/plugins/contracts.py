"""插件接口契约与核心表写保护红线模块（bigb_stock.plugins.contracts）。

所属层级：扩展插件基础设施层。
架构约束：
- 面向外部数据源扩张，开放标准 ``DatasetPlugin`` 协议实现“零改主干代码”接入新扩展表；
- **核心表写保护红线**：``RESERVED_CORE_TABLES`` 锁定第一层权威行情湖全部核心基础表，
  任何内置或外部插件试图声明/覆盖这些表名时，均由 ``validate_dataset_spec`` 硬拦截并抛出 ``PermissionError``；
- ``IntelPlugin`` / ``IndicatorPlugin`` / ``ChannelPlugin`` 按 Spec 4.1 仅保留内部接口协议，
  避免过早抽象，待出现第二个成熟实现时再开放自动发现机制。
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Literal, Protocol, runtime_checkable

PartitionMode = Literal["date", "snapshot"]
DatasetScope = Literal["market", "stock", "sector"]
ScheduleMode = Literal["post_market", "intraday", "manual"]

# 核心权威行情湖保留表名：任何插件均严禁声明或覆盖（确保主源复权与行情湖一致性不被第三方源污染）
RESERVED_CORE_TABLES: frozenset[str] = frozenset(
    {
        "daily_kline",
        "adj_factor",
        "daily_basic",
        "stk_limit",
        "index_daily",
        "moneyflow",
        "moneyflow_em",
        "hist_st_flags",
        "trade_cal",
        "stock_basic",
        "sw_members",
        "sw_classify",
        "stock_company",
        "namechange",
        "sw_index",
    }
)

# 严格的表名字符集白名单：防路径穿越（../）、目录分隔符及 DuckDB 视图标识符注入
_SAFE_TABLE_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{1,63}$")


@dataclass(frozen=True, slots=True)
class DatasetSpec:
    """数据集插件单表契约声明（不可变值对象）。

    字段说明:
        name: 目标 Parquet 目录及逻辑表名（须满足 ``^[a-z][a-z0-9_]{1,63}$`` 且不在保留核心表中）。
        partition_by: 存储分区模式，``"date"`` 按 ``YYYY/YYYYMMDD.parquet`` 日分区，``"snapshot"`` 落单文件 ``data.parquet``。
        scope: 数据粒度作用域，决定 ``PluginRunner`` 的身份对齐策略：
            ``"stock"`` 对齐 ``(code, exchange)``；``"sector"`` 隔离至 ``(source, theme_id)``；``"market"`` 为全市场宏观行。
        primary_keys: 去重与确定性排序所用联合主键列名元组。
        schedule: 调度时机标签（``"post_market"`` 盘后日更 / ``"intraday"`` 盘中 / ``"manual"`` 手动）。
        allow_backfill: 是否允许历史回补。
        earliest_date: 数据源可回溯最早日期（可选，``YYYYMMDD``）。
        optional: 是否为可选扩展表（``True`` 时拉取失败仅记告警降级，不阻断盘后主链路）。
        description: 面向 CLI 与运维面板的中文表用途说明。
    """

    name: str
    partition_by: PartitionMode = "date"
    scope: DatasetScope = "stock"
    primary_keys: tuple[str, ...] = ("code", "exchange", "trade_date")
    schedule: ScheduleMode = "post_market"
    allow_backfill: bool = True
    earliest_date: str | None = None
    optional: bool = True
    description: str = ""

    def to_dict(self) -> dict[str, Any]:
        """转换为纯 JSON 兼容字典，供 CLI 与 API 查询插件元数据时返回。"""
        return {
            "name": self.name,
            "partition_by": self.partition_by,
            "scope": self.scope,
            "primary_keys": list(self.primary_keys),
            "schedule": self.schedule,
            "allow_backfill": self.allow_backfill,
            "earliest_date": self.earliest_date,
            "optional": self.optional,
            "description": self.description,
        }


def validate_dataset_spec(spec: DatasetSpec, *, plugin_id: str = "") -> None:
    """校验数据集名称合法性与核心表写保护边界。

    异常:
        ValueError: 表名不符合安全标识符正则（防路径穿越与非法文件名）。
        PermissionError: 试图写入 ``RESERVED_CORE_TABLES`` 中任一核心权威表时硬拦截。
    """
    name = (spec.name or "").strip()
    if not _SAFE_TABLE_NAME_RE.match(name):
        raise ValueError(
            f"invalid dataset name {spec.name!r} from plugin {plugin_id!r}; "
            "must match ^[a-z][a-z0-9_]{1,63}$"
        )
    if name in RESERVED_CORE_TABLES:
        raise PermissionError(
            f"plugin {plugin_id!r} is forbidden from writing reserved core table {name!r}"
        )


@runtime_checkable
class DatasetPlugin(Protocol):
    """标准数据集插件协议（Spec 4.2）：接入新外部数据源只需实现此接口。

    插件仅负责远程拉取与字段初解析，返回原始字典列表；
    安全校验、证券代码/题材对齐、日期一致性校验、主键去重与 Parquet 原子落盘均由 ``PluginRunner`` 统一兜底。
    """

    plugin_id: str
    version: str
    datasets: tuple[DatasetSpec, ...]

    def health_check(self) -> dict[str, Any]:
        """返回插件健康状态字典（如配置参数、连通状态与数据集列表）。"""
        ...

    def fetch(
        self,
        dataset: str,
        *,
        trade_date: str | None = None,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """拉取指定数据集的原始 Python 字典列表，交由 ``PluginRunner`` 对齐与落盘。

        参数:
            dataset: 目标数据集名称（必须存在于 ``self.datasets`` 中）。
            trade_date: 目标交易日（``YYYYMMDD``，快照型表可为 ``None``）。
            **kwargs: 扩展透传参数（如 ``historical=True``）。
        """
        ...


# ----------------------------------------------------------------------
# 以下 3 类插件按 Spec 4.1 仅保留内部接口协议，待出现第二个实现时再开放自动发现
# ----------------------------------------------------------------------


@runtime_checkable
class IntelPlugin(Protocol):
    """外部投研情报插件内部协议（严格只读，严禁写入 ``data/raw/``）。"""

    plugin_id: str
    version: str

    def query(self, symbol: str, *, topic: str = "summary", **kwargs: Any) -> dict[str, Any]:
        """按标的与主题查询外部只读投研情报。"""
        ...


@runtime_checkable
class IndicatorPlugin(Protocol):
    """自定义指标插件内部协议（输出标准 ``overlay`` / ``pane`` / ``markers`` 绘图协议）。"""

    plugin_id: str
    version: str
    display_mode: Literal["overlay", "pane"]

    def compute(self, bars: Any, *, params: dict[str, Any] | None = None) -> dict[str, Any]:
        """基于历史 K 线计算自定义技术指标序列。"""
        ...


@runtime_checkable
class ChannelPlugin(Protocol):
    """消息通知与交互通道插件内部协议。"""

    plugin_id: str
    version: str
    channel_name: str

    def send(self, message: Any) -> bool:
        """向目标外部通道投递单条消息，返回是否送达成功。"""
        ...
