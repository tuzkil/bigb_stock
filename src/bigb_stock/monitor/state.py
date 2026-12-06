"""纯内存极轻盘中分时状态聚合引擎（bigb_stock.monitor.state）。

所属层级：盘中实时监控层（``bigb-monitor``，严格零重依赖，192MB 内存上限）。
核心职责：
- 仅基于 Python 标准库 ``dataclass(slots=True)`` 与定长 ``deque`` 维护每只盯盘标的的当日盘中快照；
- 实时计算分时均价（VWAP）、跟踪盘中量比，并在 ``QuoteTick`` 跨分钟切换时增量合成 1 分钟 K 线（``BarEvent``）；
- 跨交易日由 ``MonitorRunner`` 显式调用 ``reset()`` 清空，确保无跨日脏状态累积。
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

from bigb_stock.core.contracts import BarEvent, MarketEvent, QuoteTick, TradeTick


@dataclass(slots=True)
class SymbolIntradayState:
    """单只标的的当日盘中内存状态快照（启用 ``slots=True`` 压缩对象内存占用）。

    字段说明:
        symbol: 标准化证券代码（如 ``"600519.SH"``）。
        last_price: 最新成交价（元）。
        vwap: 当日实时分时成交均价（成交额 / 成交量，保留 4 位小数）。
        total_volume: 当日累计成交量（股）。
        total_amount: 当日累计成交额（元）。
        intraday_vol_ratio: 最新盘中量比（默认 1.0）。
        last_source: 最近一次更新该状态的行情源名称。
        last_ts: 最近一次事件的 ISO 时间戳字符串。
        recent_prices: 最近 120 笔价格的定长双端队列，防止长时间运行内存无界增长。
        current_bar_minute: 当前正在聚合的分钟窗口键（格式 ``YYYY-MM-DDTHH:MM``）。
        bar_open / bar_high / bar_low / bar_close: 当前 1 分钟 K 线的开/高/低/收盘价。
        bar_start_vol / bar_start_amt: 当前分钟窗口起始时的当日累计量/额，用于作差求分钟增量。
    """

    symbol: str
    last_price: float = 0.0
    vwap: float = 0.0
    total_volume: float = 0.0
    total_amount: float = 0.0
    intraday_vol_ratio: float = 1.0
    last_source: str = ""
    last_ts: str = ""
    recent_prices: deque[float] = field(default_factory=lambda: deque(maxlen=120))
    current_bar_minute: str = ""
    bar_open: float = 0.0
    bar_high: float = 0.0
    bar_low: float = 0.0
    bar_close: float = 0.0
    bar_start_vol: float = 0.0
    bar_start_amt: float = 0.0


class IntradayStateEngine:
    """纯内存极轻状态聚合器：计算实时分时均价 VWAP、量比与合成 1 分钟 K 线。"""

    def __init__(self) -> None:
        """初始化空的标的盘中状态映射表。"""
        self._states: dict[str, SymbolIntradayState] = {}

    def reset(self) -> None:
        """跨交易日切换时清空当日内存分时状态，防止昨日累计量额与分钟窗污染今日计算。"""
        self._states.clear()

    def get_state(self, symbol: str) -> SymbolIntradayState | None:
        """按标准化标的代码查询当前盘中状态，尚未收到任何行情时返回 ``None``。"""
        return self._states.get(symbol)

    def update(self, event: MarketEvent) -> tuple[SymbolIntradayState, BarEvent | None]:
        """消费单条实时行情事件，更新对应标的盘中状态并在分钟切换时产出闭合 1 分钟 K 线。

        参数:
            event: 标准化盘中事件（支持 ``QuoteTick`` 快照与 ``TradeTick`` 逐笔成交；
                其他事件类型如 ``ExternalAlertEvent`` 仅确保状态槽位存在但不改动量价）。

        返回:
            二元组 ``(state, closed_bar)``：前者为更新后的标的盘中状态，
            后者为刚刚闭合的上一分钟 ``BarEvent``（未跨分钟时为 ``None``）。
        """
        st = self._states.get(event.symbol)
        if st is None:
            st = SymbolIntradayState(symbol=event.symbol)
            self._states[event.symbol] = st

        closed_bar: BarEvent | None = None
        if isinstance(event, QuoteTick):
            # 快照事件携带当日累计成交量（股）与成交额（元），直接覆盖最新快照
            st.last_price = event.last_price
            st.total_volume = event.volume
            st.total_amount = event.amount
            # 当成交量与成交额均有效时按总额/总量计算真实 VWAP，否则退化为现价（如集合竞价初期）
            if event.volume > 0 and event.amount > 0:
                st.vwap = round(event.amount / event.volume, 4)
            else:
                st.vwap = event.last_price
            if event.vol_ratio > 0:
                st.intraday_vol_ratio = event.vol_ratio
            st.last_source = event.source
            st.last_ts = event.timestamp
            st.recent_prices.append(event.last_price)

            # 按分钟前缀（YYYY-MM-DDTHH:MM）切分 1 分钟 K 线窗口
            minute_key = event.timestamp[:16]  # YYYY-MM-DDTHH:MM
            if st.current_bar_minute and minute_key != st.current_bar_minute and st.bar_open > 0:
                # 进入新分钟：先将上一分钟累积的 OHLC 及增量量额封口产出 BarEvent
                closed_bar = BarEvent(
                    market=event.market,
                    symbol=event.symbol,
                    timestamp=st.current_bar_minute + ":00",
                    freq="1m",
                    open_price=st.bar_open,
                    high_price=st.bar_high,
                    low_price=st.bar_low,
                    close_price=st.bar_close,
                    volume=max(0.0, event.volume - st.bar_start_vol),
                    amount=max(0.0, event.amount - st.bar_start_amt),
                )
                # 开启新分钟窗口并记录新窗口基准累计量额
                st.current_bar_minute = minute_key
                st.bar_open = st.bar_high = st.bar_low = st.bar_close = event.last_price
                st.bar_start_vol = event.volume
                st.bar_start_amt = event.amount
            elif not st.current_bar_minute:
                # 当日首笔有效快照：初始化首个分钟窗口
                st.current_bar_minute = minute_key
                st.bar_open = st.bar_high = st.bar_low = st.bar_close = event.last_price
                st.bar_start_vol = event.volume
                st.bar_start_amt = event.amount
            else:
                # 仍在当前分钟内：动态刷新最高/最低/最新收盘价
                st.bar_high = max(st.bar_high, event.last_price)
                st.bar_low = min(st.bar_low, event.last_price)
                st.bar_close = event.last_price

        elif isinstance(event, TradeTick):
            # 逐笔成交事件携带单笔量价，需增量累加计算当日总成交量、总额与动态 VWAP
            st.last_price = event.price
            st.total_volume += event.volume
            st.total_amount += event.price * event.volume
            if st.total_volume > 0:
                st.vwap = round(st.total_amount / st.total_volume, 4)
            st.last_source = event.source
            st.last_ts = event.timestamp
            st.recent_prices.append(event.price)

        return st, closed_bar
