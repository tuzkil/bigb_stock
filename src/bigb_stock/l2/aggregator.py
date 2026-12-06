"""Level-2 逐笔成交母单还原微结构聚合引擎（日频精华表 + 1 分钟主力资金表）。

所属层级：``bigb_stock.l2`` 特征聚合层。
核心指标设计原则：
1. **三档自适应母单还原（防主力拆单伪装）**：
   - 档位 1（``order_vol``，2021–2025 增强数据）：直接利用预关联的原始母单委托量 × 委托价
     （``buy_order_volume * buy_order_price``）判定大单（≥ 20 万）与特大单（≥ 100 万），
     即使一笔百万级买单被对手盘拆成几十笔小成交，每一笔成交金额都能准确归入主力大单流向；
   - 档位 2（``order_id_sum``，早年无委托量列但有委托序号）：按 ``buy_order_id`` / ``sale_order_id``
     窗口聚合当日成交总额作为母单规模；
   - 档位 3（``tick_amt``，无委托号兜底）：退化为按单笔成交额判定；
2. **抢筹扫单与折价砸盘激进度**：利用 ``buy_order_price > price``（主动加价吃盘口）与
   ``sale_order_price < price``（主动折价核按钮砸盘）量化盘口进攻意愿；
3. **四象限主力行为与双边全口径净吸筹**：在主动大买/大卖之外，进一步利用对手盘母单规模拆出
   **被动大买承接**（小卖砸向大托单，低位吸筹）与 **被动大卖压盘**（小买撞向大压单，高位派发）
   以及 **大单互殴（机构换手）**；``l2_total_large_net_yuan`` 自动抵消大单互殴，精确刻画主力大单
   相对散户小单的真实筹码净转移；
4. **无量纲比例特征免疫除权**：输出 ``l2_large_net_ratio``、``l2_passive_large_net_ratio``、
   ``l2_total_large_net_ratio``、``l2_super_net_ratio``、``l2_active_buy_ratio``、
   ``l2_aggressive_net_ratio`` 与 ``l2_close_vs_vwap_pct``，跨年回测与因子对比天然免受历史送转除权漂移影响。
"""

from __future__ import annotations

from typing import Any

import polars as pl

from bigb_stock.l2.parser import ParsedL2DayStock

# 默认大单（20 万元）与特大单（100 万元）母单金额阈值
DEFAULT_LARGE_ORDER_YUAN = 200_000.0
DEFAULT_SUPER_ORDER_YUAN = 1_000_000.0


def _attach_parent_order_amounts(
    df: pl.DataFrame,
    *,
    has_order_volume: bool,
) -> tuple[pl.DataFrame, str]:
    """为逐笔 DataFrame 附加 ``_buy_parent_yuan`` 与 ``_sale_parent_yuan`` 母单规模列并返回使用口径。"""
    if df.is_empty():
        return (
            df.with_columns(
                pl.lit(0.0, dtype=pl.Float64).alias("_buy_parent_yuan"),
                pl.lit(0.0, dtype=pl.Float64).alias("_sale_parent_yuan"),
            ),
            "empty",
        )

    if has_order_volume:
        # 档位 1：优先使用原始委托量 × 委托价（委托价缺失/为 0 时回退成交价）
        buy_ref_px = pl.when(pl.col("buy_order_price") > 0.0).then(pl.col("buy_order_price")).otherwise(pl.col("price"))
        sale_ref_px = (
            pl.when(pl.col("sale_order_price") > 0.0).then(pl.col("sale_order_price")).otherwise(pl.col("price"))
        )
        buy_parent = (
            pl.when(pl.col("buy_order_volume") > 0)
            .then(pl.col("buy_order_volume").cast(pl.Float64) * buy_ref_px)
            .otherwise(pl.col("amount"))
        )
        sale_parent = (
            pl.when(pl.col("sale_order_volume") > 0)
            .then(pl.col("sale_order_volume").cast(pl.Float64) * sale_ref_px)
            .otherwise(pl.col("amount"))
        )
        return (
            df.with_columns(
                buy_parent.alias("_buy_parent_yuan"),
                sale_parent.alias("_sale_parent_yuan"),
            ),
            "order_vol",
        )

    # 档位 2：若无原始委托量，则检查是否具备有效双边委托序号，按同单号窗口汇总还原母单金额
    has_ids = bool(df.select(((pl.col("buy_order_id") > 0) | (pl.col("sale_order_id") > 0)).any()).item())
    if has_ids:
        buy_parent = (
            pl.when(pl.col("buy_order_id") > 0)
            .then(pl.col("amount").sum().over("buy_order_id"))
            .otherwise(pl.col("amount"))
        )
        sale_parent = (
            pl.when(pl.col("sale_order_id") > 0)
            .then(pl.col("amount").sum().over("sale_order_id"))
            .otherwise(pl.col("amount"))
        )
        return (
            df.with_columns(
                buy_parent.alias("_buy_parent_yuan"),
                sale_parent.alias("_sale_parent_yuan"),
            ),
            "order_id_sum",
        )

    # 档位 3：退化为单笔成交额判定
    return (
        df.with_columns(
            pl.col("amount").alias("_buy_parent_yuan"),
            pl.col("amount").alias("_sale_parent_yuan"),
        ),
        "tick_amt",
    )


def aggregate_stock_day_micro(
    parsed: ParsedL2DayStock,
    *,
    large_order_yuan: float = DEFAULT_LARGE_ORDER_YUAN,
    super_order_yuan: float = DEFAULT_SUPER_ORDER_YUAN,
    source: str = "l2_ticks",
) -> dict[str, Any]:
    """将单只股票单日标准化逐笔聚合为 ``l2_daily_micro`` 单行微结构特征字典。

    涵盖基础量额/VWAP、主动买卖净流、母单还原大单/特大单净流与占比、抢筹/砸盘激进度、
    开盘集合竞价、开盘 30 分钟/尾盘 30 分钟主力资金节奏及深市撤单统计。
    """
    df, mode = _attach_parent_order_amounts(parsed.ticks_df, has_order_volume=parsed.has_order_volume)

    if df.is_empty():
        return {
            "code": parsed.code,
            "exchange": parsed.exchange,
            "asset_type": "stock",
            "trade_date": parsed.trade_date,
            "l2_tick_count": 0,
            "l2_total_vol": 0,
            "l2_total_amount_yuan": 0.0,
            "l2_avg_trade_yuan": 0.0,
            "l2_vwap": 0.0,
            "l2_close_vs_vwap_pct": 0.0,
            "l2_active_buy_yuan": 0.0,
            "l2_active_sell_yuan": 0.0,
            "l2_net_inflow_yuan": 0.0,
            "l2_active_buy_ratio": 0.5,
            "l2_large_buy_yuan": 0.0,
            "l2_large_sell_yuan": 0.0,
            "l2_large_net_inflow_yuan": 0.0,
            "l2_large_net_ratio": 0.0,
            "l2_passive_large_buy_yuan": 0.0,
            "l2_passive_large_sell_yuan": 0.0,
            "l2_passive_large_net_ratio": 0.0,
            "l2_total_large_net_yuan": 0.0,
            "l2_total_large_net_ratio": 0.0,
            "l2_large_vs_large_yuan": 0.0,
            "l2_large_vs_large_ratio": 0.0,
            "l2_super_buy_yuan": 0.0,
            "l2_super_sell_yuan": 0.0,
            "l2_super_net_inflow_yuan": 0.0,
            "l2_super_net_ratio": 0.0,
            "l2_aggressive_buy_yuan": 0.0,
            "l2_aggressive_sell_yuan": 0.0,
            "l2_aggressive_net_ratio": 0.0,
            "l2_auction_vol": 0,
            "l2_auction_amount_yuan": 0.0,
            "l2_open30m_net_inflow_yuan": 0.0,
            "l2_open30m_large_net_yuan": 0.0,
            "l2_tail30m_net_inflow_yuan": 0.0,
            "l2_tail30m_large_net_yuan": 0.0,
            "l2_cancel_count": parsed.cancel_count,
            "l2_cancel_vol": parsed.cancel_vol,
            "l2_rows_raw": parsed.rows_raw,
            "l2_rows_dropped": parsed.rows_dropped,
            "l2_tran_id_fallback": parsed.tran_id_fallback,
            "l2_parent_order_mode": mode,
            "source": source,
        }

    is_b = pl.col("side") == "B"
    is_s = pl.col("side") == "S"
    buy_is_large = pl.col("_buy_parent_yuan") >= large_order_yuan
    sale_is_large = pl.col("_sale_parent_yuan") >= large_order_yuan
    is_large_b = is_b & buy_is_large
    is_large_s = is_s & sale_is_large
    # 仅在具备双边独立母单信息时计算被动大单承接/压盘与大单互殴，避免 tick_amt 兜底模式自相抵消
    has_bilateral_parent = mode in {"order_vol", "order_id_sum"}
    is_passive_large_b = (is_s & buy_is_large) if has_bilateral_parent else pl.lit(False)
    is_passive_large_s = (is_b & sale_is_large) if has_bilateral_parent else pl.lit(False)
    is_large_clash = ((is_b | is_s) & buy_is_large & sale_is_large) if has_bilateral_parent else pl.lit(False)
    is_super_b = is_b & (pl.col("_buy_parent_yuan") >= super_order_yuan)
    is_super_s = is_s & (pl.col("_sale_parent_yuan") >= super_order_yuan)

    # 激进抢筹（买方委托价高于成交价）与激进砸盘（卖方委托价低于成交价）
    is_agg_b = is_b & (pl.col("buy_order_price") > (pl.col("price") + 1e-6))
    is_agg_s = is_s & (pl.col("sale_order_price") > 0.0) & (pl.col("sale_order_price") < (pl.col("price") - 1e-6))

    # 关键交易时段切分（毫秒整数，严格避免字符串字典序问题）
    is_auction = pl.col("trade_time_ms") <= 92559999
    is_open30 = (pl.col("trade_time_ms") >= 93000000) & (pl.col("trade_time_ms") <= 100000000)
    is_tail30 = (pl.col("trade_time_ms") >= 143000000) & (pl.col("trade_time_ms") <= 150059999)

    amt = pl.col("amount")
    signed_amt = pl.when(is_b).then(amt).when(is_s).then(-amt).otherwise(0.0)
    signed_large_amt = pl.when(is_large_b).then(amt).when(is_large_s).then(-amt).otherwise(0.0)

    agg = df.select(
        pl.len().alias("tick_count"),
        pl.col("volume").sum().alias("total_vol"),
        amt.sum().alias("total_amt"),
        pl.col("price").last().alias("last_px"),
        pl.when(is_b).then(amt).otherwise(0.0).sum().alias("active_buy"),
        pl.when(is_s).then(amt).otherwise(0.0).sum().alias("active_sell"),
        pl.when(is_large_b).then(amt).otherwise(0.0).sum().alias("large_buy"),
        pl.when(is_large_s).then(amt).otherwise(0.0).sum().alias("large_sell"),
        pl.when(is_passive_large_b).then(amt).otherwise(0.0).sum().alias("passive_large_buy"),
        pl.when(is_passive_large_s).then(amt).otherwise(0.0).sum().alias("passive_large_sell"),
        pl.when(is_large_clash).then(amt).otherwise(0.0).sum().alias("large_vs_large"),
        pl.when(is_super_b).then(amt).otherwise(0.0).sum().alias("super_buy"),
        pl.when(is_super_s).then(amt).otherwise(0.0).sum().alias("super_sell"),
        pl.when(is_agg_b).then(amt).otherwise(0.0).sum().alias("agg_buy"),
        pl.when(is_agg_s).then(amt).otherwise(0.0).sum().alias("agg_sell"),
        pl.when(is_auction).then(pl.col("volume")).otherwise(0).sum().alias("auction_vol"),
        pl.when(is_auction).then(amt).otherwise(0.0).sum().alias("auction_amt"),
        pl.when(is_open30).then(signed_amt).otherwise(0.0).sum().alias("open30_net"),
        pl.when(is_open30).then(signed_large_amt).otherwise(0.0).sum().alias("open30_large_net"),
        pl.when(is_tail30).then(signed_amt).otherwise(0.0).sum().alias("tail30_net"),
        pl.when(is_tail30).then(signed_large_amt).otherwise(0.0).sum().alias("tail30_large_net"),
    ).row(0, named=True)

    tick_count = int(agg["tick_count"] or 0)
    total_vol = int(agg["total_vol"] or 0)
    total_amt = float(agg["total_amt"] or 0.0)
    last_px = float(agg["last_px"] or 0.0)
    active_buy = float(agg["active_buy"] or 0.0)
    active_sell = float(agg["active_sell"] or 0.0)
    large_buy = float(agg["large_buy"] or 0.0)
    large_sell = float(agg["large_sell"] or 0.0)
    passive_large_buy = float(agg["passive_large_buy"] or 0.0)
    passive_large_sell = float(agg["passive_large_sell"] or 0.0)
    large_vs_large = float(agg["large_vs_large"] or 0.0)
    super_buy = float(agg["super_buy"] or 0.0)
    super_sell = float(agg["super_sell"] or 0.0)
    agg_buy = float(agg["agg_buy"] or 0.0)
    agg_sell = float(agg["agg_sell"] or 0.0)

    vwap = (total_amt / total_vol) if total_vol > 0 else 0.0
    close_vs_vwap = ((last_px / vwap) - 1.0) * 100.0 if vwap > 0 and last_px > 0 else 0.0
    active_tot = active_buy + active_sell
    large_net = large_buy - large_sell
    passive_large_net = passive_large_buy - passive_large_sell
    total_large_net = large_net + passive_large_net
    super_net = super_buy - super_sell

    return {
        "code": parsed.code,
        "exchange": parsed.exchange,
        "asset_type": "stock",
        "trade_date": parsed.trade_date,
        "l2_tick_count": tick_count,
        "l2_total_vol": total_vol,
        "l2_total_amount_yuan": round(total_amt, 2),
        "l2_avg_trade_yuan": round(total_amt / tick_count, 2) if tick_count > 0 else 0.0,
        "l2_vwap": round(vwap, 4),
        "l2_close_vs_vwap_pct": round(close_vs_vwap, 4),
        "l2_active_buy_yuan": round(active_buy, 2),
        "l2_active_sell_yuan": round(active_sell, 2),
        "l2_net_inflow_yuan": round(active_buy - active_sell, 2),
        "l2_active_buy_ratio": round(active_buy / active_tot, 4) if active_tot > 0 else 0.5,
        "l2_large_buy_yuan": round(large_buy, 2),
        "l2_large_sell_yuan": round(large_sell, 2),
        "l2_large_net_inflow_yuan": round(large_net, 2),
        "l2_large_net_ratio": round(large_net / total_amt, 4) if total_amt > 0 else 0.0,
        "l2_passive_large_buy_yuan": round(passive_large_buy, 2),
        "l2_passive_large_sell_yuan": round(passive_large_sell, 2),
        "l2_passive_large_net_ratio": round(passive_large_net / total_amt, 4) if total_amt > 0 else 0.0,
        "l2_total_large_net_yuan": round(total_large_net, 2),
        "l2_total_large_net_ratio": round(total_large_net / total_amt, 4) if total_amt > 0 else 0.0,
        "l2_large_vs_large_yuan": round(large_vs_large, 2),
        "l2_large_vs_large_ratio": round(large_vs_large / total_amt, 4) if total_amt > 0 else 0.0,
        "l2_super_buy_yuan": round(super_buy, 2),
        "l2_super_sell_yuan": round(super_sell, 2),
        "l2_super_net_inflow_yuan": round(super_net, 2),
        "l2_super_net_ratio": round(super_net / total_amt, 4) if total_amt > 0 else 0.0,
        "l2_aggressive_buy_yuan": round(agg_buy, 2),
        "l2_aggressive_sell_yuan": round(agg_sell, 2),
        "l2_aggressive_net_ratio": round((agg_buy - agg_sell) / total_amt, 4) if total_amt > 0 else 0.0,
        "l2_auction_vol": int(agg["auction_vol"] or 0),
        "l2_auction_amount_yuan": round(float(agg["auction_amt"] or 0.0), 2),
        "l2_open30m_net_inflow_yuan": round(float(agg["open30_net"] or 0.0), 2),
        "l2_open30m_large_net_yuan": round(float(agg["open30_large_net"] or 0.0), 2),
        "l2_tail30m_net_inflow_yuan": round(float(agg["tail30_net"] or 0.0), 2),
        "l2_tail30m_large_net_yuan": round(float(agg["tail30_large_net"] or 0.0), 2),
        "l2_cancel_count": parsed.cancel_count,
        "l2_cancel_vol": parsed.cancel_vol,
        "l2_rows_raw": parsed.rows_raw,
        "l2_rows_dropped": parsed.rows_dropped,
        "l2_tran_id_fallback": parsed.tran_id_fallback,
        "l2_parent_order_mode": mode,
        "source": source,
    }


def aggregate_stock_day_bars_1m(
    parsed: ParsedL2DayStock,
    *,
    large_order_yuan: float = DEFAULT_LARGE_ORDER_YUAN,
    super_order_yuan: float = DEFAULT_SUPER_ORDER_YUAN,
) -> pl.DataFrame:
    """将单只股票单日逐笔成交聚合为带主力资金方向的 1 分钟 K 线（``l2_bar_1m``）。

    输出列含 ``code, exchange, trade_date, minute, open, high, low, close, vol, amount_yuan,
    tick_count, active_buy_yuan, active_sell_yuan, net_inflow_yuan, large_net_yuan, super_net_yuan``，
    可直接用于 Web 看盘终端的 1m / 8m 主动买卖差（CVD）与大单净流入副图。
    """
    df, _ = _attach_parent_order_amounts(parsed.ticks_df, has_order_volume=parsed.has_order_volume)
    if df.is_empty():
        return pl.DataFrame(
            schema={
                "code": pl.Utf8,
                "exchange": pl.Utf8,
                "trade_date": pl.Utf8,
                "minute": pl.Utf8,
                "open": pl.Float64,
                "high": pl.Float64,
                "low": pl.Float64,
                "close": pl.Float64,
                "vol": pl.Int64,
                "amount_yuan": pl.Float64,
                "tick_count": pl.Int64,
                "active_buy_yuan": pl.Float64,
                "active_sell_yuan": pl.Float64,
                "net_inflow_yuan": pl.Float64,
                "large_net_yuan": pl.Float64,
                "super_net_yuan": pl.Float64,
            }
        )

    is_b = pl.col("side") == "B"
    is_s = pl.col("side") == "S"
    amt = pl.col("amount")
    is_large_b = is_b & (pl.col("_buy_parent_yuan") >= large_order_yuan)
    is_large_s = is_s & (pl.col("_sale_parent_yuan") >= large_order_yuan)
    is_super_b = is_b & (pl.col("_buy_parent_yuan") >= super_order_yuan)
    is_super_s = is_s & (pl.col("_sale_parent_yuan") >= super_order_yuan)

    # trade_time_ms (HHMMSSmmm) // 100000 得到 HHMM 整数（如 930、1459、1500）
    hhmm = (pl.col("trade_time_ms") // 100000).cast(pl.Int32)
    minute_str = (
        (hhmm // 100).cast(pl.Utf8).str.zfill(2) + pl.lit(":") + (hhmm % 100).cast(pl.Utf8).str.zfill(2)
    )

    return (
        df.with_columns(hhmm.alias("_hhmm"), minute_str.alias("minute"))
        .group_by(["_hhmm", "minute"], maintain_order=True)
        .agg(
            pl.col("price").first().alias("open"),
            pl.col("price").max().alias("high"),
            pl.col("price").min().alias("low"),
            pl.col("price").last().alias("close"),
            pl.col("volume").sum().alias("vol"),
            amt.sum().round(2).alias("amount_yuan"),
            pl.len().cast(pl.Int64).alias("tick_count"),
            pl.when(is_b).then(amt).otherwise(0.0).sum().round(2).alias("active_buy_yuan"),
            pl.when(is_s).then(amt).otherwise(0.0).sum().round(2).alias("active_sell_yuan"),
            pl.when(is_b).then(amt).when(is_s).then(-amt).otherwise(0.0).sum().round(2).alias("net_inflow_yuan"),
            pl.when(is_large_b).then(amt).when(is_large_s).then(-amt).otherwise(0.0).sum().round(2).alias("large_net_yuan"),
            pl.when(is_super_b).then(amt).when(is_super_s).then(-amt).otherwise(0.0).sum().round(2).alias("super_net_yuan"),
        )
        .sort("_hhmm")
        .select(
            pl.lit(parsed.code).cast(pl.Utf8).alias("code"),
            pl.lit(parsed.exchange).cast(pl.Utf8).alias("exchange"),
            pl.lit(parsed.trade_date).cast(pl.Utf8).alias("trade_date"),
            "minute",
            "open",
            "high",
            "low",
            "close",
            "vol",
            "amount_yuan",
            "tick_count",
            "active_buy_yuan",
            "active_sell_yuan",
            "net_inflow_yuan",
            "large_net_yuan",
            "super_net_yuan",
        )
    )
