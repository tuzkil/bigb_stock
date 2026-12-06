"""客观结构锚点与盘口标尺计算模块。

本模块属于盘后复盘「算 → 评 → 验」流水线的“客观事实计算”阶段，完全由 Python 确定性
计算关键均线、波动率（ATR14）、阶段高低点、因果供需区及次日涨跌停价。计算结果既会作为
不可篡改的事实标尺注入 AI 复盘提示词（防大模型数值幻觉），也用于后续防幻觉护栏校验与
规则兜底计划构建。
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from bigb_stock.markets import CNAStockMarket
from bigb_stock.signal.bar_patterns import compute_causal_bar_patterns
from bigb_stock.signal.features import compute_atr14, compute_ema_series


def compute_objective_anchors(
    bars: list[dict[str, Any]],
    symbol: str,
    is_st: bool = False,
    *,
    next_trade_date: str | None = None,
    name: str | None = None,
    list_date: str | None = None,
    trading_dates: Sequence[str] | None = None,
) -> dict[str, Any]:
    """由 Python 精确计算结构锚点，作为 AI 复盘与规则兜底的客观标尺。

    计算策略：所有趋势与形态指标均在因果前复权序列上计算以消除除权跳空，随后通过末日
    缩放因子映射回实盘未复权价格坐标系，使输出的支撑/阻力与次日真实盘口报价直接对齐。

    Args:
        bars: 标的日线 OHLC 字典列表，需包含 `trade_date` 与原始价，可选 `adj_*` 复权价。
        symbol: 统一证券标识，用于按主板/创科/北交所规则计算次日涨跌停价。
        is_st: 是否为 ST / *ST 标的（2026-07-06 前主板 5%，2026-07-06 起主板 10%）。
        next_trade_date: 可选次一交易日日期（缺省时取末根 K 线的 `trade_date`）。
        name: 可选证券简称（用于识别未股改 S 股）。
        list_date: 可选上市日期（用于识别新股不设涨跌幅限制窗口）。
        trading_dates: 可选全市场升序开市日列表。

    Returns:
        包含现价、5/20/60 日高低点、`ema20`、`ma60`、`atr14`、`nearest_demand`、
        `nearest_supply`、`range_pos_250d` 与 `next_limit_up` / `next_limit_down` / `next_no_limit` 的锚点字典。

    Raises:
        ValueError: 当 `bars` 为空列表时抛出。
    """
    if not bars:
        raise ValueError(f"cannot compute anchors from empty bars for {symbol}")

    # 强制按交易日正序排列，保证滑窗统计与因果 K 线形态扫描严格依赖历史顺序
    ordered = sorted(bars, key=lambda r: str(r["trade_date"]))
    opens = [float(r.get("adj_open") or r["open"]) for r in ordered]
    highs = [float(r.get("adj_high") or r["high"]) for r in ordered]
    lows = [float(r.get("adj_low") or r["low"]) for r in ordered]
    closes = [float(r.get("adj_close") or r["close"]) for r in ordered]

    # 计算复权价 -> 实盘未复权价的末日换算系数，保证指标形态无除权失真且最终价位可直接用于次日盯盘
    raw_close = float(ordered[-1]["close"])
    close_now = closes[-1]
    scale = (raw_close / close_now) if close_now > 0 else 1.0

    # 均线、ATR14 与因果供需形态均在复权序列上求解后再统一缩放回现价尺度
    ema20 = compute_ema_series(closes, period=20)[-1] * scale
    ma60 = (sum(closes[-60:]) / len(closes[-60:])) * scale
    atr14 = compute_atr14(highs, lows, closes, period=14) * scale
    pat = compute_causal_bar_patterns(opens, highs, lows, closes)

    # 依据最新真实收盘价、日期与所属板块/ST/新股窗口计算次日 A 股涨跌停价，供护栏校验边界使用
    ref_td = next_trade_date or str(ordered[-1].get("trade_date") or "") or None
    ref_name = name or str(ordered[-1].get("name") or "") or None
    ref_list_date = list_date or str(ordered[-1].get("list_date") or "") or None
    lim = CNAStockMarket().calc_limit_prices(
        raw_close,
        symbol=symbol,
        is_st=is_st,
        trade_date=ref_td,
        name=ref_name,
        list_date=ref_list_date,
        trading_dates=trading_dates,
    )
    return {
        "close": round(raw_close, 2),
        "open": round(float(ordered[-1]["open"]), 2),
        "high": round(float(ordered[-1]["high"]), 2),
        "low": round(float(ordered[-1]["low"]), 2),
        "high_20": round(max(highs[-20:]) * scale, 2),
        "low_20": round(min(lows[-20:]) * scale, 2),
        "high_60": round(max(highs[-60:]) * scale, 2),
        "low_60": round(min(lows[-60:]) * scale, 2),
        "low_5": round(min(lows[-5:]) * scale, 2),
        "ema20": round(ema20, 2),
        "ma60": round(ma60, 2),
        "atr14": round(atr14, 2),
        # 若因果形态未识别出有效供需区，则分别回退至 20 日低点（需求）与 60 日高点（供给）
        "nearest_demand": round(pat.nearest_demand * scale, 2) if pat.nearest_demand else round(min(lows[-20:]) * scale, 2),
        "nearest_supply": round(pat.nearest_supply * scale, 2) if pat.nearest_supply else round(max(highs[-60:]) * scale, 2),
        "range_pos_250d": pat.range_pos_250d,
        "next_limit_up": lim.limit_up,
        "next_limit_down": lim.limit_down,
        "next_no_limit": lim.no_limit,
    }
