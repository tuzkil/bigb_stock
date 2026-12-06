"""小批量特权 MCP（Model Context Protocol）数据源适配器。

所属层级：Tier 2 外部只读情报适配层（挂接在 ``ingest.providers`` 能力注册表下）。
架构红线：
1. 严禁利用 MCP JSON-RPC 通道批量拉取全市场 5000+ 只股票的日线行情，代码内硬编码
   100 只标的硬上限护栏；
2. 严禁将 MCP 返回的外部情报混入 Tier 1 权威行情湖 ``data/raw/``，仅作为按需查询的
   临时风控/特权因子上下文。
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any


class MCPBatchProvider:
    """小批量特权 MCP 数据源适配器。

    红线约束：
    1. 严禁拿 MCP 走 JSON-RPC 拉全市场 5000 股批量日线。
    2. 严禁写入 Tier 1 权威行情湖 data/raw/；外部情报仅限按需查询临时上下文。
    """

    name = "mcp"
    capabilities = frozenset({"special_factor", "news_intel"})

    def __init__(self, endpoint_or_cmd: str = "", enabled: bool = False) -> None:
        """初始化 MCP 适配器连接端点与开关状态。

        参数：
        - ``endpoint_or_cmd``：MCP Server 的 HTTP 端点或 stdio 启动命令；
        - ``enabled``：默认关闭（``False``），未显式开启时静默返回空列表。
        """
        self._endpoint = endpoint_or_cmd
        self._enabled = enabled

    def fetch(self, table: str, **kwargs: Any) -> list[dict[str, Any]]:
        """按小批量标的清单拉取特权因子或外部新闻情报。

        安全护栏：若传入 ``symbols`` 超过 100 只，直接拒绝执行并抛出 ``ValueError``，
        防止误路由导致全市场批量拉取打爆外部 MCP 配额或阻塞事件循环。
        """
        if table not in self.capabilities:
            raise ValueError(f"unsupported table for mcp: {table}")
        if not self._enabled:
            return []

        symbols = list(kwargs.get("symbols") or [])
        # 硬性安全护栏：限制单次 MCP 调用标的数 <= 100，严防全市场误拉取
        if len(symbols) > 100:
            raise ValueError(
                f"MCP batch guardrail triggered: refusing bulk fetch for {len(symbols)} > 100 symbols"
            )
        now_iso = datetime.now(UTC).isoformat()
        _ = now_iso
        raise NotImplementedError("MCP batch client hook ready; configure mcp_servers.toml first")
