"""批处理多源数据适配器子包（Providers）。

集中导出所有遵循 ``BatchDataProvider`` 协议的数据源插件实现：
- ``TushareBatchProvider``：Pro/Free 双档主源（日线、复权因子、基础维度、涨跌停、资金流等）；
- ``TdxBatchProvider``：通达信免费主站池（Free 档宽基指数主源与按需分钟线）；
- ``BaoStockBatchProvider``：免费历史 ST/停牌精补与宽基指数备源；
- ``EastmoneyBatchProvider``：东方财富免费资金流（严格物理隔离至 ``moneyflow_em``）；
- ``L2LocalArchiveProvider``：本地 Level-2 压缩归档流式微结构特征抽取器；
- ``ChoiceBatchProvider``：东财 Choice / EmQuantAPI 商业数据源预留适配器；
- ``MCPBatchProvider``：小批量特权 MCP 外部情报源适配器（带防全市场批量拉取护栏）。
"""

from bigb_stock.ingest.providers.baostock_provider import BaoStockBatchProvider
from bigb_stock.ingest.providers.choice_provider import ChoiceBatchProvider
from bigb_stock.ingest.providers.eastmoney_provider import EastmoneyBatchProvider
from bigb_stock.ingest.providers.l2_local_provider import L2LocalArchiveProvider
from bigb_stock.ingest.providers.mcp_provider import MCPBatchProvider
from bigb_stock.ingest.providers.tdx_provider import TdxBatchProvider
from bigb_stock.ingest.providers.tushare_provider import TushareBatchProvider

__all__ = [
    "BaoStockBatchProvider",
    "ChoiceBatchProvider",
    "EastmoneyBatchProvider",
    "L2LocalArchiveProvider",
    "MCPBatchProvider",
    "TdxBatchProvider",
    "TushareBatchProvider",
]
