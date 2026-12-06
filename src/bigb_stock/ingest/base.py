"""批处理数据源抽象协议与按表路由注册表。

所属层级：Tier 1 行情采集层（``ingest``）基础契约模块。
设计意图：
- 采用能力声明制（Capability-based）而非硬编码数据源名称，各 Provider 通过
  ``capabilities`` 声明支持的数据表集合；
- 结合 ``config/sources.toml`` 中的表级路由配置（``routing``），实现 Pro/Free 双线
  或第三方源（Tushare / 通达信 / BaoStock / 东财 / Choice / L2 / MCP）无缝热切换。
"""

from __future__ import annotations

from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class BatchDataProvider(Protocol):
    """能力声明制批处理数据源协议（Capability-based）。

    所有批量行情采集适配器均需满足此协议，便于在运行时做类型检查与按表路由。

    属性说明：
    - ``name``：数据源唯一标识（如 ``"tushare"``、``"tdx"``、``"eastmoney"``）；
    - ``capabilities``：该数据源声明支持的逻辑表名不可变集合。
    """

    name: str
    capabilities: frozenset[str]

    def fetch(self, table: str, **kwargs: Any) -> list[dict[str, Any]]:
        """按逻辑表名抓取原始记录列表，后续交由 ``DataNormalizer`` 统一标准化后落盘。

        参数：
        - ``table``：目标逻辑表名（必须包含在 ``self.capabilities`` 中）；
        - ``**kwargs``：表级查询参数（如 ``trade_date``、``start_date``、``symbols`` 等）。

        返回：
        - 原始字段字典组成的列表（尚未统一字段类型与主键结构）。
        """
        ...


class ProviderRegistry:
    """按表路由的数据源插件注册表。

    维护 ``provider_name -> BatchDataProvider`` 映射，并在解析表路由时执行能力边界校验，
    防止将某张表误路由到不支持该能力的 Provider。
    """

    def __init__(self) -> None:
        """初始化空的数据源注册表。"""
        self._providers: dict[str, BatchDataProvider] = {}

    def register(self, provider: BatchDataProvider) -> None:
        """注册或覆盖一个批处理数据源插件（以 ``provider.name`` 为键）。"""
        self._providers[provider.name] = provider

    def get(self, name: str) -> BatchDataProvider:
        """按名称获取已注册的数据源插件；未注册时抛出 ``KeyError``。"""
        if name not in self._providers:
            raise KeyError(f"batch provider not registered: {name}")
        return self._providers[name]

    def resolve_for_table(self, table: str, routing: dict[str, str]) -> BatchDataProvider:
        """根据表路由配置解析目标数据源，并校验该数据源是否声明了对应表能力。

        参数：
        - ``table``：待采集的逻辑表名；
        - ``routing``：表名到数据源名的映射字典（来源于 ``sources.toml``）。

        返回：
        - 已注册且具备 ``table`` 能力的 ``BatchDataProvider`` 实例。

        异常：
        - ``KeyError``：表未配置路由，或目标数据源未注册；
        - ``ValueError``：目标数据源未在 ``capabilities`` 中声明该表。
        """
        provider_name = routing.get(table)
        if not provider_name:
            raise KeyError(f"no routing configured for table: {table}")
        # 以 "mcp:" 前缀声明的子服务端（如 "mcp:wind"）统一路由至共享的 "mcp" 适配器
        if provider_name.startswith("mcp:"):
            provider = self.get("mcp")
        else:
            provider = self.get(provider_name)
        # 强制校验能力集合，避免配置错误引发静默空拉或接口错配
        if table not in provider.capabilities:
            raise ValueError(
                f"provider {provider.name!r} does not declare capability {table!r}; "
                f"available={sorted(provider.capabilities)}"
            )
        return provider

    def list_providers(self) -> list[str]:
        """返回按字典序排列的所有已注册数据源名称列表。"""
        return sorted(self._providers.keys())
