"""跨市场交易规则协议（Protocol）与通用值对象定义。

所属层级：
    Markets 市场规则层（抽象基类/协议层）。

模块职责：
    将具体证券市场的交易所编码标准化、板块划分、涨跌停计算、T+1 可成交性校验
    以及集合竞价/连续竞价交易时段判断抽象为统一的 ``MarketSpec`` 协议，
    使上层策略、回测评估与盘中盯盘引擎与单一市场实现解耦（当前优先实现中国 A 股 ``CN_A``）。
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol, runtime_checkable


@dataclass(frozen=True, slots=True)
class LimitPrices:
    """单日涨跌停参考价格边界值对象（不可变）。

    Attributes:
        limit_up: 经交易所舍入规则计算后的涨停价（元）；处于新股不设涨跌幅限制窗口时为 ``None``。
        limit_down: 经交易所舍入规则计算后的跌停价（元）；处于新股不设涨跌幅限制窗口时为 ``None``。
        limit_pct: 对应板块/状态的涨跌幅限制百分比（如 10.0、20.0、30.0、5.0）；无涨跌幅限制时为 ``None``。
        no_limit: 是否处于不设涨跌幅限制的交易日（如注册制新股前 5 个交易日、北交所新股上市首日）。
    """

    limit_up: float | None
    limit_down: float | None
    limit_pct: float | None
    no_limit: bool = False


@runtime_checkable
class MarketSpec(Protocol):
    """跨市场交易规则协议（当前首期落地 ``CN_A`` 中国 A 股市场）。

    实现类需声明市场代码、本地交易时区及交收制度，并提供代码归一化、
    板块判定、选股池资格、涨跌停价计算、次日可执行性判断与盘中时段识别接口。
    """

    market_code: str
    timezone_name: str
    settlement_cycle: str

    def normalize_symbol(self, raw_symbol: str) -> str:
        """将任意数据源风格的证券代码归一化为标准格式 ``code.exchange``。"""
        ...

    def classify_board(self, symbol: str) -> str:
        """识别证券所属交易板块（``main_board`` / ``chinext`` / ``star`` / ``bse`` / ``other``）。"""
        ...

    def is_eligible_universe(self, symbol: str, main_board_only: bool = True) -> bool:
        """判断标的是否属于目标选股池（支持限定仅主板或放开双创板块）。"""
        ...

    def calc_limit_prices(
        self,
        pre_close: float,
        symbol: str,
        is_st: bool = False,
        *,
        trade_date: str | None = None,
        name: str | None = None,
        list_date: str | None = None,
        listing_trading_day: int | None = None,
        trading_dates: Sequence[str] | None = None,
    ) -> LimitPrices:
        """按交易所精度规则计算当日涨停价、跌停价及对应涨跌幅上限（含新股无涨跌幅窗口判定）。"""
        ...

    def is_t1_buyable(
        self,
        open_price: float,
        high_price: float,
        low_price: float,
        close_price: float,
        pre_close: float,
        symbol: str,
        is_st: bool = False,
        official_limit_up: float | None = None,
        *,
        trade_date: str | None = None,
        name: str | None = None,
        list_date: str | None = None,
        listing_trading_day: int | None = None,
        trading_dates: Sequence[str] | None = None,
    ) -> tuple[bool, str]:
        """判断次日（T+1）开盘及全天行情在实盘中是否具备可成交条件。

        Returns:
            ``(是否可买, 状态码说明)`` 二元组；用于回测评估过滤一字涨停买不进等失真样本。
        """
        ...

    def is_auction_window(self, dt: datetime) -> bool:
        """判断给定时间戳是否处于开盘集合竞价窗口内。"""
        ...

    def is_continuous_trading(self, dt: datetime) -> bool:
        """判断给定时间戳是否处于连续竞价交易时段内。"""
        ...

    def is_intraday_session(self, dt: datetime) -> bool:
        """判断给定时间戳是否处于盘中活跃盯盘时段（含集合竞价与收盘缓冲）。"""
        ...
