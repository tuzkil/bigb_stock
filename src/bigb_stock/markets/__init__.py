"""市场规则抽象与实现层统一导出入口。

对外导出跨市场交易规则协议 ``MarketSpec``、涨跌停价格值对象 ``LimitPrices``、
A 股市场实现 ``CNAStockMarket``、上海时区常量 ``TZ_SHANGHAI`` 及市场注册/查找函数。
"""

from bigb_stock.markets.base import LimitPrices, MarketSpec
from bigb_stock.markets.cn_a import (
    BSE_OPEN_DATE,
    CHINEXT_REG_EFFECTIVE_DATE,
    MAIN_BOARD_REG_EFFECTIVE_DATE,
    ST_LIMIT_10PCT_EFFECTIVE_DATE,
    STAR_OPEN_DATE,
    TZ_SHANGHAI,
    CNAStockMarket,
    get_market_spec,
    ipo_no_limit_trading_days,
    is_unreformed_s_share,
    register_market_spec,
    resolve_listing_trading_day,
)

__all__ = [
    "BSE_OPEN_DATE",
    "CHINEXT_REG_EFFECTIVE_DATE",
    "CNAStockMarket",
    "LimitPrices",
    "MAIN_BOARD_REG_EFFECTIVE_DATE",
    "MarketSpec",
    "ST_LIMIT_10PCT_EFFECTIVE_DATE",
    "STAR_OPEN_DATE",
    "TZ_SHANGHAI",
    "get_market_spec",
    "ipo_no_limit_trading_days",
    "is_unreformed_s_share",
    "register_market_spec",
    "resolve_listing_trading_day",
]
