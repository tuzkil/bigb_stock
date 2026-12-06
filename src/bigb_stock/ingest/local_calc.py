"""本地精确指标与涨跌停价计算引擎。

所属层级：Tier 1 行情采集层（``ingest``）本地衍生计算模块。
核心职责：
1. 计算单根 K 线振幅百分比（兼容新股首日/历史分区缺失 ``pre_close`` 的回退场景）；
2. 依据沪深北三大交易所精确规则（含板块差异、未股改 S 股、主板 ST 新旧制度切换及
   北交所单边截断取整规则）使用 ``Decimal`` 零浮点误差计算涨跌停价格；
3. 为 Free 档提供免积分本地 ``stk_limit`` 批量生成能力，并为 Pro 档提供官方
   ``stk_limit`` 与本地公式的交叉校验工具，及时发现异常除权或接口错位。
"""

from __future__ import annotations

from collections.abc import Sequence
from decimal import ROUND_DOWN, ROUND_HALF_UP, ROUND_UP, Decimal
from typing import Any

from bigb_stock.markets.cn_a import (
    MAIN_BOARD_REG_EFFECTIVE_DATE,
    ST_LIMIT_10PCT_EFFECTIVE_DATE,
    CNAStockMarket,
    is_unreformed_s_share,
)

# 复用的无状态 A 股市场规则实例，确保 local_calc 与 markets.cn_a 始终同源一致
_CN_A_MARKET = CNAStockMarket()
# 向后兼容别名（保留模块级公开常量与内部辅助函数名）
_is_unreformed_s_share = is_unreformed_s_share
__all_constants__ = (ST_LIMIT_10PCT_EFFECTIVE_DATE, MAIN_BOARD_REG_EFFECTIVE_DATE)


def compute_amplitude_pct(
    high: float,
    low: float,
    pre_close: float | None,
    open_price: float | None = None,
) -> float:
    """计算单根 K 线振幅 (%) = round((high - low) / ref_price * 100, 4)。

    参数：
    - ``high`` / ``low``：当日最高价与最低价；
    - ``pre_close``：前收盘价（优先作为基准分母）；
    - ``open_price``：开盘价（当 ``pre_close`` 缺失或 <= 0，如新股首日或北交所早期分区时兜底）。

    返回：
    - 保留 4 位小数的振幅百分比；若基准价均无效则返回 ``0.0``。
    """
    denom = pre_close if (pre_close is not None and pre_close > 0) else open_price
    if denom is None or denom <= 0:
        return 0.0
    return round((high - low) / denom * 100.0, 4)


def is_ipo_no_limit_day(
    code: str,
    exchange: str,
    trade_date: str | None,
    *,
    list_date: str | None = None,
    listing_trading_day: int | None = None,
    trading_dates: Sequence[str] | None = None,
) -> bool:
    """判断指定证券在 ``trade_date`` 当日是否处于新股不设涨跌幅限制时间段。

    直接复用 ``CNAStockMarket.is_ipo_no_limit_day`` 单一真源：
    - 沪深主板（2023-04-10 全面注册制起）/ 创业板（2020-08-24 起）/ 科创板：上市前 5 个交易日；
    - 北交所：上市首日（第 1 个交易日）。
    """
    if not code or not exchange:
        return False
    try:
        return _CN_A_MARKET.is_ipo_no_limit_day(
            f"{code}.{exchange.upper()}",
            trade_date,
            list_date=list_date,
            listing_trading_day=listing_trading_day,
            trading_dates=trading_dates,
        )
    except ValueError:
        return False


def _limit_rate_for_stock(
    code: str,
    exchange: str,
    *,
    is_st: bool = False,
    trade_date: str | None = None,
    name: str | None = None,
) -> Decimal:
    """根据证券代码、交易所、ST 状态、交易日和名称判定涨跌幅限制比例。

    判定优先级（由高到低）：
    1. 北交所（``BJ``）：统一 ±30%；
    2. 科创板（``68xxxx.SH``）与创业板（``30xxxx.SZ``）：统一 ±20%（含 ST 标的）；
    3. 未股改 S 股：沿用 ±5%；
    4. 沪深主板 ST/*ST：按 ``ST_LIMIT_10PCT_EFFECTIVE_DATE``（20260706）分界，
       之前（或未传日期时的保守兜底）为 ±5%，生效日及之后为 ±10%；
    5. 沪深主板普通 A 股：±10%。
    """
    ex = exchange.upper()
    if ex == "BJ":
        return Decimal("0.30")
    if (ex == "SH" and code.startswith("68")) or (ex == "SZ" and code.startswith("30")):
        return Decimal("0.20")
    if is_unreformed_s_share(name):
        return Decimal("0.05")
    if is_st:
        td = trade_date.replace("-", "")[:8] if trade_date else ""
        # 日期缺失时保守按历史 5% 处理，避免老数据误判为 10%
        if not td or td < ST_LIMIT_10PCT_EFFECTIVE_DATE:
            return Decimal("0.05")
        return Decimal("0.10")
    return Decimal("0.10")


def calc_stk_limit(
    pre_close: float,
    code: str,
    exchange: str,
    *,
    is_st: bool = False,
    trade_date: str | None = None,
    name: str | None = None,
    list_date: str | None = None,
    listing_trading_day: int | None = None,
    trading_dates: Sequence[str] | None = None,
) -> tuple[float, float]:
    """按沪深北交易所精确规则本地计算涨跌停价（含新股无涨跌幅限制窗口识别）。

    规则：
    - 新股不设涨跌幅窗口（沪深全面注册制主板/双创前 5 个交易日、北交所首日）：返回 ``(0.0, 0.0)`` 表示无涨跌停价；
    - 北交所 (BJ)：±30%，涨停价按 0.01 元向下取整 (ROUND_DOWN)，跌停价按 0.01 元向上取整 (ROUND_UP)；
    - 科创板 (68xxxx.SH) / 创业板 (30xxxx.SZ)：±20% (含 ST)，四舍五入至分 (ROUND_HALF_UP)；
    - 沪深主板未股改 S 股：±5%，四舍五入至分；
    - 沪深主板 ST/*ST：2026-07-06 前 ±5%，2026-07-06 起 ±10%，四舍五入至分；
    - 沪深主板普通股：±10%，四舍五入至分。

    返回：
    - ``(up_limit, down_limit)`` 二元组；无有效前收或处于新股无涨跌幅窗口时返回 ``(0.0, 0.0)``。
    """
    if is_ipo_no_limit_day(
        code,
        exchange,
        trade_date,
        list_date=list_date,
        listing_trading_day=listing_trading_day,
        trading_dates=trading_dates,
    ):
        return 0.0, 0.0
    if pre_close <= 0:
        return 0.0, 0.0
    ex = exchange.upper()
    rate = _limit_rate_for_stock(code, ex, is_st=is_st, trade_date=trade_date, name=name)
    # 全程使用 Decimal 避免二进制浮点误差（如 10.005 * 1.1 舍入偏差 1 分钱）
    base = Decimal(str(pre_close))
    cent = Decimal("0.01")
    if ex == "BJ":
        # 北交所规则要求涨跌停价格严格收敛在 ±30% 区间内：涨停向下舍、跌停向上入
        up = float((base * (Decimal("1") + rate)).quantize(cent, rounding=ROUND_DOWN))
        down = float((base * (Decimal("1") - rate)).quantize(cent, rounding=ROUND_UP))
    else:
        # 沪深交易所按“四舍五入”精确至最小变动价位 0.01 元
        up = float((base * (Decimal("1") + rate)).quantize(cent, rounding=ROUND_HALF_UP))
        down = float((base * (Decimal("1") - rate)).quantize(cent, rounding=ROUND_HALF_UP))
    return up, down


# 向后兼容别名
calc_local_stk_limit = calc_stk_limit


def build_local_stk_limit_rows(
    kline_rows: list[dict[str, Any]],
    st_flags: dict[tuple[str, str], bool] | None = None,
    *,
    name_map: dict[tuple[str, str], str] | None = None,
    list_date_map: dict[tuple[str, str], str] | None = None,
    trading_dates: Sequence[str] | None = None,
    source: str = "local_calc",
) -> list[dict[str, Any]]:
    """根据当日日线 ``pre_close``、ST 标记与新股上市日期批量计算本地涨跌停表行（供 Free 档及 Pro 交叉校验）。

    说明：处于新股不设涨跌幅限制窗口期（沪深注册制主板/双创前 5 个交易日、北交所首日）的标的
    将自动跳过，避免生成虚假的 ±10%/±20%/±30% 涨跌停价。
    """
    st_map = st_flags or {}
    nm_map = name_map or {}
    ld_map = list_date_map or {}
    out: list[dict[str, Any]] = []
    for row in kline_rows:
        code = str(row.get("code") or "")
        exchange = str(row.get("exchange") or "")
        td = str(row.get("trade_date") or "").replace("-", "")[:8]
        pre_close = float(row.get("pre_close") or 0.0)
        # 跳过主键不完整或无有效前收（如新股上市首日无涨跌幅基准）的记录
        if not code or not exchange or not td or pre_close <= 0:
            continue
        key = (code, exchange)
        list_date = ld_map.get(key) or (str(row.get("list_date")) if row.get("list_date") else None)
        # 新股不设涨跌幅限制窗口内不写入虚假涨跌停价
        if is_ipo_no_limit_day(code, exchange, td, list_date=list_date, trading_dates=trading_dates):
            continue
        name = nm_map.get(key)
        is_st = bool(st_map.get(key, False))
        up, down = calc_stk_limit(
            pre_close,
            code,
            exchange,
            is_st=is_st,
            trade_date=td,
            name=name,
            list_date=list_date,
            trading_dates=trading_dates,
        )
        if up <= 0 or down <= 0:
            continue
        out.append(
            {
                "code": code,
                "exchange": exchange,
                "asset_type": "stock",
                "trade_date": td,
                "up_limit": up,
                "down_limit": down,
                "pre_close": round(pre_close, 4),
                "source": source,
            }
        )
    out.sort(key=lambda r: (r["code"], r["exchange"], r["trade_date"]))
    return out


def cross_validate_stk_limit(
    official_rows: list[dict[str, Any]],
    kline_rows: list[dict[str, Any]],
    *,
    st_flags: dict[tuple[str, str], bool] | None = None,
    name_map: dict[tuple[str, str], str] | None = None,
    list_date_map: dict[tuple[str, str], str] | None = None,
    trading_dates: Sequence[str] | None = None,
    tolerance: float = 1e-4,
    max_mismatch_samples: int = 10,
) -> dict[str, Any]:
    """用本地规则交叉校验 Pro 官方 ``stk_limit``（排查异常复权/除权或接口错位）。

    传入 ``list_date_map``（及可选 ``trading_dates``）时，自动跳过处于新股无涨跌幅窗口内的标的，
    并在返回汇总中通过 ``skipped_ipo_no_limit`` 统计跳过数量。
    """
    # 以 (code, exchange) 建立当日日线快速索引，避免 O(N^2) 查找
    k_by_key: dict[tuple[str, str], dict[str, Any]] = {
        (str(r["code"]), str(r["exchange"])): r for r in kline_rows if r.get("code") and r.get("exchange")
    }
    st_map = st_flags or {}
    nm_map = name_map or {}
    ld_map = list_date_map or {}

    compared = 0
    exact = 0
    skipped_ipo = 0
    mismatches: list[dict[str, Any]] = []

    for off in official_rows:
        code = str(off.get("code") or "")
        exch = str(off.get("exchange") or "")
        td = str(off.get("trade_date") or "").replace("-", "")[:8]
        krow = k_by_key.get((code, exch))
        if krow is None:
            continue
        list_date = ld_map.get((code, exch))
        if is_ipo_no_limit_day(code, exch, td, list_date=list_date, trading_dates=trading_dates):
            skipped_ipo += 1
            continue
        pre_close = float(krow.get("pre_close") or off.get("pre_close") or 0.0)
        off_up = float(off.get("up_limit") or 0.0)
        off_dn = float(off.get("down_limit") or 0.0)
        if pre_close <= 0 or off_up <= 0 or off_dn <= 0:
            continue

        compared += 1
        name = nm_map.get((code, exch))
        is_st = bool(st_map.get((code, exch), False))
        calc_up, calc_dn = calc_stk_limit(
            pre_close,
            code,
            exch,
            is_st=is_st,
            trade_date=td,
            name=name,
        )
        if abs(calc_up - off_up) <= tolerance and abs(calc_dn - off_dn) <= tolerance:
            exact += 1
        elif len(mismatches) < max_mismatch_samples:
            mismatches.append(
                {
                    "code": code,
                    "exchange": exch,
                    "trade_date": td,
                    "pre_close": pre_close,
                    "calc_up": calc_up,
                    "calc_down": calc_dn,
                    "official_up": off_up,
                    "official_down": off_dn,
                }
            )

    match_rate = round(exact / compared, 6) if compared > 0 else 1.0
    return {
        "compared": compared,
        "exact_matches": exact,
        "match_rate": match_rate,
        "mismatch_count": compared - exact,
        "skipped_ipo_no_limit": skipped_ipo,
        "mismatches_sample": mismatches,
    }
