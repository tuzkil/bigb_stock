"""中国 A 股市场（沪/深/北交易所）交易规则实现与市场注册表。

所属层级：
    Markets 市场规则层（``MarketSpec`` 协议的 ``CN_A`` 具体实现，亦为全仓涨跌停与新股规则单一真源）。

核心规则与架构约定：
    1. 证券标识解析委托给 ``core.symbols.SymbolNormalizer``，并在纯 6 位代码输入时
       默认按股票语义解析（避免 ``000001`` 在无提示下与上证指数歧义冲突）；
    2. 新股上市初期不设涨跌幅限制窗口（最高优先级，先于常规涨跌停比例判定）：
       - 沪深主板（``2023-04-10`` 全面注册制起上市）：上市前 5 个交易日不设涨跌幅限制，第 6 日起 ±10%；
       - 创业板（``2020-08-24`` 注册制起上市）/ 科创板（``2019-07-22`` 开板起）：上市前 5 个交易日不设涨跌幅限制，第 6 日起 ±20%；
       - 北交所（``2021-11-15`` 开市起）：仅上市首日不设涨跌幅限制，第 2 日起 ±30%；
       - 历史核准制主板（``2023-04-10`` 前上市）：无 5 日无涨跌幅窗口（旧规首日 +44%/-36%，次日起 ±10%）；
    3. 常规板块与涨跌停幅度及交易所精确舍入规则（全程使用 ``Decimal`` 杜绝浮点偏差）：
       - 北交所（``bse``）：±30%，涨停按 0.01 元向下取整（``ROUND_DOWN``）、跌停向上取整（``ROUND_UP``）；
       - 科创板（``star``）/ 创业板（``chinext``）：±20%（含双创 ST），四舍五入至分（``ROUND_HALF_UP``）；
       - 未股改 ``S`` 股（如 ``S佳通``，非 ``ST``）：±5%，四舍五入至分；
       - 沪深主板风险警示 ``ST`` / ``*ST``：``2026-07-06`` 前（或未传日期时的保守兼容兜底）为 ±5%，
         **``2026-07-06`` 起正式调整为 ±10%**（与主板普通股一致），四舍五入至分；
       - 沪深主板普通股（``main_board``）：±10%，四舍五入至分；
    4. ``is_t1_buyable`` 用于回测与评估层识别一字涨停、疑似未标记历史 ST 一字板（仅 ``2026-07-06`` 前）
       与一字跌停，并在新股无涨跌幅窗口期免除假涨跌停拦截；
    5. 时段判断统一换算至 ``Asia/Shanghai`` 时区，支持集合竞价、连续竞价及盘中盯盘窗口。
"""

from __future__ import annotations

import re
from bisect import bisect_left, bisect_right
from collections.abc import Sequence
from datetime import date, datetime, time, timedelta
from decimal import ROUND_DOWN, ROUND_HALF_UP, ROUND_UP, Decimal
from zoneinfo import ZoneInfo

from bigb_stock.core.symbols import NormalizedSymbol, SymbolNormalizer
from bigb_stock.markets.base import LimitPrices, MarketSpec

# A 股交易所统一采用的北京时间时区
TZ_SHANGHAI = ZoneInfo("Asia/Shanghai")
# 用于快速识别不带交易所前后缀的纯 6 位数字代码
_PLAIN_6_RE = re.compile(r"^\d{6}$")

# 关键交易制度生效日期常量（YYYYMMDD）
# 2026-07-06 起沪深主板风险警示股票（ST / *ST）涨跌幅限制由 5% 调整为 10%
ST_LIMIT_10PCT_EFFECTIVE_DATE = "20260706"
# 2023-04-10 起全面注册制沪深主板新股上市前 5 个交易日不设涨跌幅限制
MAIN_BOARD_REG_EFFECTIVE_DATE = "20230410"
# 2020-08-24 起创业板注册制新股上市前 5 个交易日不设涨跌幅限制
CHINEXT_REG_EFFECTIVE_DATE = "20200824"
# 2019-07-22 科创板开板起新股上市前 5 个交易日不设涨跌幅限制
STAR_OPEN_DATE = "20190722"
# 2021-11-15 北交所开市起新股上市首日不设涨跌幅限制（次日起 ±30%）
BSE_OPEN_DATE = "20211115"


def _norm_date8(val: str | None) -> str:
    """将日期字符串标准化为 8 位 ``YYYYMMDD``，非法或空值返回空串。"""
    if not val:
        return ""
    cleaned = str(val).strip().replace("-", "")[:8]
    return cleaned if len(cleaned) == 8 and cleaned.isdigit() else ""


def is_unreformed_s_share(name: str | None) -> bool:
    """识别未股改 ``S`` 股（如 ``S佳通`` ``600182.SH``，仍执行 ±5% 涨跌幅限制）。

    注意必须排除以 ``"ST"`` 开头的风险警示股，仅匹配纯 ``"S"`` 前缀的未股改股票。
    """
    if not name:
        return False
    upper = name.strip().upper()
    return upper.startswith("S") and not upper.startswith("ST")


def ipo_no_limit_trading_days(board: str, list_date: str | None = None) -> int:
    """返回对应板块新股上市初期不设涨跌幅限制的交易日天数（1-based 闭区间长度）。

    Args:
        board: 板块标识（``"main_board"`` / ``"chinext"`` / ``"star"`` / ``"bse"`` / ``"other"``）。
        list_date: 新股上市日期（``YYYYMMDD`` 或 ``YYYY-MM-DD``），用于区分注册制前后历史制度。

    Returns:
        无涨跌幅限制交易日天数：北交所 ``1`` 天；科创板 ``5`` 天；创业板（``>=20200824``）``5`` 天；
        沪深主板（``>=20230410``）``5`` 天；核准制历史旧股或其他资产返回 ``0``。
    """
    ld = _norm_date8(list_date)
    if board == "bse":
        return 1
    if board == "star":
        return 5
    if board == "chinext":
        if ld and ld < CHINEXT_REG_EFFECTIVE_DATE:
            return 0
        return 5
    if board == "main_board":
        if ld and ld < MAIN_BOARD_REG_EFFECTIVE_DATE:
            return 0
        return 5
    return 0


def resolve_listing_trading_day(
    trade_date: str | None,
    list_date: str | None,
    *,
    listing_trading_day: int | None = None,
    trading_dates: Sequence[str] | None = None,
) -> int | None:
    """计算目标交易日为新股上市后的第几个交易日（上市首日计为 ``1``）。

    优先级：
    1. 显式传入 ``listing_trading_day``（>= 1）时直接采用；
    2. 传入已排序交易日历序列 ``trading_dates`` 时，通过二分查找统计 ``[list_date, trade_date]``
       闭区间内的真实开市交易日数（严格排除周末与法定节假日）；
    3. 未传交易日历时：``trade_date == list_date`` 精确返回 ``1``；若自然日间隔 > 20 天则必已
       超出 5 个交易日窗口（直接返回自然日差值）；其余短区间按工作日（周一至周五）近似计数。
    """
    if listing_trading_day is not None:
        return int(listing_trading_day) if int(listing_trading_day) >= 1 else None

    td = _norm_date8(trade_date)
    ld = _norm_date8(list_date)
    if not td or not ld or td < ld:
        return None
    if td == ld:
        return 1

    if trading_dates:
        # 假定 trading_dates 为升序 YYYYMMDD 开市日列表，闭区间计数保证首日=1、第5日=5、第6日=6
        start_idx = bisect_left(trading_dates, ld)
        end_idx = bisect_right(trading_dates, td)
        count = end_idx - start_idx
        return count if count >= 1 else None

    d_list = date(int(ld[:4]), int(ld[4:6]), int(ld[6:8]))
    d_trade = date(int(td[:4]), int(td[4:6]), int(td[6:8]))
    cal_days = (d_trade - d_list).days
    # 超过 20 个自然日必然已跨越 5 个交易日（即使叠加春节/国庆长假）
    if cal_days > 20:
        return cal_days
    weekdays = 0
    cur = d_list
    while cur <= d_trade:
        if cur.weekday() < 5:
            weekdays += 1
        cur += timedelta(days=1)
    return max(1, weekdays)


class CNAStockMarket:
    """中国 A 股市场规则实现（覆盖上交所 SSE / 深交所 SZSE / 北交所 BSE）。

    实现 ``MarketSpec`` 协议，提供多源证券代码转换、板块分类、选股池资格判定、
    精准涨跌停价格计算、T+1 实盘可成交性检测及北京时间交易时段判断。
    """

    market_code: str = "CN_A"
    timezone_name: str = "Asia/Shanghai"
    settlement_cycle: str = "T+1"

    def parse_symbol(self, raw_symbol: str | tuple[int, str] | NormalizedSymbol) -> NormalizedSymbol:
        """将多源输入解析为标准化的 ``NormalizedSymbol`` 对象。

        若输入为纯 6 位数字字符串，默认补齐 ``asset_type="stock"`` 上下文，
        防止 ``000001`` 等代码在 A 股股票场景下因与上证指数重号而报错。
        """
        if isinstance(raw_symbol, str) and _PLAIN_6_RE.match(raw_symbol.strip()):
            return SymbolNormalizer.normalize(raw_symbol, asset_type="stock")
        return SymbolNormalizer.normalize(raw_symbol)

    def normalize_symbol(self, raw_symbol: str) -> str:
        """将任意输入代码归一化为 ``code.exchange`` 标准全称（如 ``000001.SZ``）。"""
        return self.parse_symbol(raw_symbol).full_code

    def to_baostock(self, symbol: str) -> str:
        """转换为 BaoStock 格式（如 ``sz.000001``）。"""
        return SymbolNormalizer.to_baostock(self.parse_symbol(symbol))

    def to_eastmoney(self, symbol: str) -> str:
        """转换为东方财富 SecID 格式（如 ``1.600519``、``0.000001``）。"""
        return SymbolNormalizer.to_eastmoney(self.parse_symbol(symbol))

    def to_tdx(self, symbol: str) -> tuple[int, str]:
        """转换为通达信（pytdx）行情接口所需的 ``(market_code, 6位代码)`` 元组。

        说明：保留 pytdx 传统约定 ``1=沪市, 0=深市``；北交所股票在兼容旧版通达信
        行情服务器时回落到 ``0``（若需区分北交所市场码 ``2`` 请直接调用 ``SymbolNormalizer.to_tdx``）。
        """
        sym = self.parse_symbol(symbol)
        # 保持与 pytdx 1=SH、0=SZ 的历史兼容；北交所若需市场码 2 可直接使用 SymbolNormalizer.to_tdx
        if sym.exchange == "SH":
            return (1, sym.code)
        return (0, sym.code)

    def to_tradingview(self, symbol: str) -> str:
        """转换为 TradingView 格式（如 ``SSE:600519``、``SZSE:000001``）。"""
        return SymbolNormalizer.to_tradingview(self.parse_symbol(symbol))

    def classify_board(self, symbol: str) -> str:
        """识别股票所属交易板块。

        仅对 ``asset_type == "stock"`` 进行细分，非股票资产（指数/ETF/行业）一律返回 ``"other"``。
        返回值集合：``"main_board"`` / ``"chinext"`` / ``"star"`` / ``"bse"`` / ``"other"``。
        """
        sym = self.parse_symbol(symbol)
        if sym.asset_type != "stock":
            return "other"
        mapping = {
            "main": "main_board",
            "chinext": "chinext",
            "star": "star",
            "bse": "bse",
        }
        return mapping.get(sym.board or "", "other")

    def is_eligible_universe(self, symbol: str, main_board_only: bool = True) -> bool:
        """判断标的是否符合策略基础股票池准入范围。

        Args:
            symbol: 证券代码（任意受支持格式）。
            main_board_only: 为 ``True`` 时仅允许沪深主板（默认）；为 ``False`` 时
                放开至主板 + 创业板 + 科创板（不含北交所与非股票资产）。
        """
        try:
            board = self.classify_board(symbol)
        except ValueError:
            return False
        if main_board_only:
            return board == "main_board"
        return board in {"main_board", "chinext", "star"}

    def is_ipo_no_limit_day(
        self,
        symbol: str,
        trade_date: str | None = None,
        *,
        list_date: str | None = None,
        listing_trading_day: int | None = None,
        trading_dates: Sequence[str] | None = None,
    ) -> bool:
        """判断标的在指定交易日是否处于新股不设涨跌幅限制时间段。

        规则：
        - 沪深全面注册制主板（``list_date >= 20230410``）/ 创业板（``>= 20200824``）/ 科创板：前 5 个交易日；
        - 北交所：仅上市首日（第 1 个交易日）；
        - 核准制历史老主板/老创业板及非股票资产返回 ``False``。
        """
        board = self.classify_board(symbol)
        max_days = ipo_no_limit_trading_days(board, list_date=list_date)
        if max_days <= 0:
            return False
        n_day = resolve_listing_trading_day(
            trade_date,
            list_date,
            listing_trading_day=listing_trading_day,
            trading_dates=trading_dates,
        )
        return n_day is not None and 1 <= n_day <= max_days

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
        """根据前收盘价、板块、ST 状态、交易日与新股上市时间计算交易所精确涨跌停价。

        Args:
            pre_close: 前一交易日收盘价（常规交易日必须为正数；新股无涨跌幅期允许为 0）。
            symbol: 证券代码，用于判定所属板块。
            is_st: 是否处于风险警示（ST / *ST）状态。
            trade_date: 交易日期（``YYYYMMDD``），用于判定主板 ST 2026-07-06 新旧制度及新股窗口。
            name: 可选证券简称，用于识别未股改 S 股（如 ``S佳通``，仍为 ±5%）。
            list_date: 可选新股上市日期（``YYYYMMDD``），配合 ``trade_date`` 判定新股无涨跌幅窗口。
            listing_trading_day: 可选显式指定“上市第 N 个交易日”（1-based，优先于 ``list_date`` 计算）。
            trading_dates: 可选升序开市交易日历序列，用于跨节假日精确计算上市第 N 个交易日。

        Raises:
            ValueError: 当非新股无涨跌幅窗口且 ``pre_close <= 0`` 时抛出。
        """
        # 1. 最高优先级：处于新股不设涨跌幅限制窗口期时直接返回 no_limit=True
        if self.is_ipo_no_limit_day(
            symbol,
            trade_date,
            list_date=list_date,
            listing_trading_day=listing_trading_day,
            trading_dates=trading_dates,
        ):
            return LimitPrices(limit_up=None, limit_down=None, limit_pct=None, no_limit=True)

        if pre_close <= 0:
            raise ValueError(f"pre_close must be positive, got {pre_close}")
        board = self.classify_board(symbol)
        # 2. 常规涨跌幅判定优先级：
        #    北交所 30% > 科创/创业板 20%（含双创 ST）> 未股改 S 股 5%
        #    > 主板 ST（2026-07-06 起 10%，之前或未传日期保守 5%）> 主板普通 10%
        if board == "bse":
            rate = Decimal("0.30")
        elif board in {"star", "chinext"}:
            rate = Decimal("0.20")
        elif is_unreformed_s_share(name):
            rate = Decimal("0.05")
        elif is_st:
            td = _norm_date8(trade_date)
            # 2026-07-06 起沪深主板 ST/*ST 涨跌幅限制由 5% 调整为 10%；缺省日期保守沿用历史 5%
            if td and td >= ST_LIMIT_10PCT_EFFECTIVE_DATE:
                rate = Decimal("0.10")
            else:
                rate = Decimal("0.05")
        else:
            rate = Decimal("0.10")

        # 3. 全程使用 Decimal 避免浮点误差：北交所单边收敛截断，沪深交易所四舍五入至分（0.01 元）
        base = Decimal(str(pre_close))
        cent = Decimal("0.01")
        if board == "bse":
            up = float((base * (Decimal("1") + rate)).quantize(cent, rounding=ROUND_DOWN))
            down = float((base * (Decimal("1") - rate)).quantize(cent, rounding=ROUND_UP))
        else:
            up = float((base * (Decimal("1") + rate)).quantize(cent, rounding=ROUND_HALF_UP))
            down = float((base * (Decimal("1") - rate)).quantize(cent, rounding=ROUND_HALF_UP))
        return LimitPrices(limit_up=up, limit_down=down, limit_pct=float(rate * 100), no_limit=False)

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
        """检验次日（T+1）日线在实盘中是否具备可执行买入条件。

        用于回测与信号归因评估（``eval_lab``），过滤停牌、一字涨停买不进、
        2026-07-06 前历史缺失 ST 标记导致的隐性 5% 一字板，以及一字跌停流动性枯竭等异常情形；
        若处于新股不设涨跌幅限制窗口，则不存在涨跌停板封死阻碍。
        """
        # 新股不设涨跌幅窗口：只要有正常开盘价即视为可成交，不套用常规涨跌停板拦截
        if self.is_ipo_no_limit_day(
            symbol,
            trade_date,
            list_date=list_date,
            listing_trading_day=listing_trading_day,
            trading_dates=trading_dates,
        ):
            if open_price <= 0:
                return False, "invalid_or_suspended"
            return True, "buyable"

        if open_price <= 0 or pre_close <= 0:
            return False, "invalid_or_suspended"

        # 优先使用交易所官方涨停价；缺失时按板块、日期与 ST 规则公式推算
        calc_lim = self.calc_limit_prices(
            pre_close,
            symbol=symbol,
            is_st=is_st,
            trade_date=trade_date,
            name=name,
        )
        limit_up = official_limit_up
        if limit_up is None or limit_up <= 0:
            limit_up = calc_lim.limit_up

        # 允许约 1 分钱（0.011 元）的舍入与浮点容差，判定 OHLC 四价几乎重合（一字板）
        tol = 0.011
        one_price = (
            abs(open_price - high_price) <= tol
            and abs(open_price - low_price) <= tol
            and abs(open_price - close_price) <= tol
        )
        if limit_up is not None and open_price >= limit_up - tol and one_price:
            return False, "one_price_limit_up"

        # 历史 ST 标志表缺失时的保守兜底：仅在 2026-07-06 主板 ST 5% 旧规时期启用
        td = _norm_date8(trade_date)
        if official_limit_up is None and not is_st and one_price and (not td or td < ST_LIMIT_10PCT_EFFECTIVE_DATE):
            open_pct = (open_price / pre_close - 1.0) * 100.0
            if open_pct >= 4.8:
                return False, "suspected_st_one_price_up"

        limit_down = calc_lim.limit_down
        if limit_down is not None and close_price <= limit_down + tol and one_price:
            return False, "one_price_limit_down"

        return True, "buyable"

    def _local_time(self, dt: datetime) -> time:
        """提取北京时间本地时刻（naive datetime 假定已为北京时间，aware datetime 自动转换）。"""
        if dt.tzinfo is None:
            return dt.time()
        return dt.astimezone(TZ_SHANGHAI).time()

    def is_auction_window(self, dt: datetime) -> bool:
        """判断是否处于 A 股早盘开盘集合竞价窗口（09:15:00 - 09:26:00，含撮合结果回传缓冲 1 分钟）。"""
        t = self._local_time(dt)
        return time(9, 15) <= t <= time(9, 26)

    def is_continuous_trading(self, dt: datetime) -> bool:
        """判断是否处于 A 股连续竞价时段（上午 09:30-11:30，下午 13:00-15:00）。"""
        t = self._local_time(dt)
        return (time(9, 30) <= t <= time(11, 30)) or (time(13, 0) <= t <= time(15, 0))

    def is_intraday_session(self, dt: datetime) -> bool:
        """判断是否处于盘中活跃盯盘窗口（09:15-15:01，含早盘竞价与尾盘收盘落盘缓冲）。"""
        t = self._local_time(dt)
        return time(9, 15) <= t <= time(15, 1)


# 全局市场规则注册表，默认内置中国 A 股市场（CN_A）
_MARKETS: dict[str, MarketSpec] = {
    "CN_A": CNAStockMarket(),
}


def get_market_spec(market_code: str = "CN_A") -> MarketSpec:
    """按市场代码（大小写不敏感）获取已注册的 ``MarketSpec`` 实现。"""
    code = market_code.upper()
    if code not in _MARKETS:
        raise KeyError(f"unsupported market: {market_code}")
    return _MARKETS[code]


def register_market_spec(spec: MarketSpec) -> None:
    """向全局注册表动态注册新的市场规则实现（便于未来扩展港股/美股等市场）。"""
    _MARKETS[spec.market_code.upper()] = spec
