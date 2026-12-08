"""盘中实时行情与外部警报适配器子包（bigb_stock.monitor.adapters）。

所属层级：盘中实时监控接入层（``bigb-monitor``，严格零重依赖）。
统一导出各上游接入实现：
- ``EastmoneyPollAdapter``：一期纯 Linux 免费 HTTP 批量快照主源；
- ``TdxPollAdapter``：通达信 ``pytdx`` 免费备源；
- ``QMTBridgeAdapter``：局域网 Windows NUC 极薄 QMT 桥接源；
- ``TradingViewWebhookHandler``：带鉴权的 TradingView 画线警报接收器。
"""

from bigb_stock.monitor.adapters.eastmoney import EastmoneyPollAdapter, parse_eastmoney_quotes
from bigb_stock.monitor.adapters.qmt_client import QMTBridgeAdapter
from bigb_stock.monitor.adapters.sina import SinaPollAdapter, parse_sina_quotes
from bigb_stock.monitor.adapters.tdx import TdxPollAdapter
from bigb_stock.monitor.adapters.tencent import TencentPollAdapter, parse_tencent_quotes
from bigb_stock.monitor.adapters.tv_webhook import TradingViewWebhookHandler

__all__ = [
    "EastmoneyPollAdapter",
    "QMTBridgeAdapter",
    "SinaPollAdapter",
    "TdxPollAdapter",
    "TencentPollAdapter",
    "TradingViewWebhookHandler",
    "parse_eastmoney_quotes",
    "parse_sina_quotes",
    "parse_tencent_quotes",
]
