"""盘中实时行情事件流适配器协议模块（bigb_stock.monitor.events）。

所属层级：盘中实时监控层（``bigb-monitor``，严格零重依赖）。
模块职责：定义统一的异步行情源协议 ``FeedAdapter``，将东方财富 HTTP 轮询、
通达信 pytdx、Windows NUC QMT 桥接等异构上游行情源抽象为标准化 ``MarketEvent`` 异步流，
供 ``MonitorRunner`` 透明消费并实现主备源无感故障切换。
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Protocol, runtime_checkable

from bigb_stock.core.contracts import MarketEvent


@runtime_checkable
class FeedAdapter(Protocol):
    """盘中异步行情事件流适配器协议（Poll / TDX / NUC QMT / Choice / TV Webhook 统一产出）。

    属性:
        name: 行情源唯一标识名（如 ``"eastmoney"``、``"tdx"``、``"qmt"``），用于心跳与告警日志。
    """

    name: str

    async def stream(self, symbols_fn) -> AsyncIterator[MarketEvent]:
        """持续产生标准化 MarketEvent 异步流。

        参数:
            symbols_fn: 无参回调函数，每次轮询前调用以获取当前热重载后的有效盯盘标的列表
                （如 ``["600519.SH", "000001.SZ"]``），确保增删自选或计划作废时无需重连。

        产出:
            标准化的 ``MarketEvent``（通常为 ``QuoteTick`` / ``TradeTick``）异步迭代器。
        """
        ...
