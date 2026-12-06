"""V2-B 双引擎实盘选股策略与退出计划模块（Dual V2 Scanner）。

所属层级：signal 核心量化策略层。
核心策略架构：
1. 大盘环境门控（以中证 1000 `000852.SH` 为基准）：
   - 右侧多头态（收盘 >= MA20）：开启 **引擎 A2（右侧低位点火）**，捕捉贴近 EMA20
     的首次温和放量突破（刻意排除已触发剧烈量价异动的追高票），叠加中盘、低位、
     低波动、温和换手与前 3 日先企稳的股性过滤；
   - 左侧急跌态（近 20 日跌幅 <= -8%）：开启 **引擎 B2（左侧超跌共振）**，在 5 日尾窗上
     识别 S4 超跌缩量企稳阳线并做严格 5 日去重（只取首次反转日），叠加高弹性 ATR 与
     近 5 日主力资金未大幅流出过滤。
2. 退出计划（`build_exit_plan`）：
   - `E2`（主力平衡止盈）：浮盈 >= +20% 后启动峰值回撤 -10% 移动止盈（保底 +12%，最长 40 日）；
   - `U2`（骑牛趋势止盈）：浮盈 >= +20% 后改用收盘跌破 MA10 退出让利润奔跑（保底 +10%，最长 50 日）；
   - 止损差异：A2 启用 -8% 硬止损与 T+3 跌破 EMA20 止损；B2 左侧超跌为避免底部宽幅洗盘不设该两项止损。
3. 工程与因果约束：
   - 严格通过 `PointInTimeReader` 仅读取 `<= T` 数据；
   - 面向 NAS 8GB 内存限制采用 4 阶段列裁剪 + 按 `symbol_chunk_size` 分块扫描并主动释放大表，
     保证单次扫描内存峰值远低于 1.2GB 预算。
"""

from __future__ import annotations

import gc
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from typing import Any

import numpy as np
import polars as pl

from bigb_stock.core.pit_reader import MoneyflowTier, PointInTimeReader
from bigb_stock.markets import CNAStockMarket


@dataclass(frozen=True, slots=True)
class DualV2Params:
    """经过 2022-2025 全样本 + 2026 黑箱 + 134 张人工标注消融验证的 V2-B 双引擎入场参数。

    参数分组：
    - `a2_*`: 引擎 A2（右侧低位点火）的流通盘、250 日位置、中短期涨幅、换手/波动/日内涨幅及竞价跳空门槛；
    - `b2_*`: 引擎 B2（左侧超跌共振）的大盘 20 日跌幅门控、深跌乖离、ATR 弹性、缩量反弹阳线、5 日资金流及跳空门槛；
    - 公共硬门：最低 20 日日均成交额（5000 万元）、最小上市交易 K 线数（60 根）及量价/EMA20 触发参数。
    """

    # 引擎 A2（右侧低位点火 + V2 股性过滤）
    a2_min_circ_mv_yi: float = 20.0
    a2_max_circ_mv_yi: float = 150.0
    a2_max_range_pos_250d: float = 0.45
    a2_max_ret_60d: float = 12.0
    a2_max_ret_20d: float = 6.0
    a2_min_turnover: float = 1.0
    a2_max_turnover: float = 3.8
    a2_max_atr14_pct: float = 3.8
    a2_min_t_pct_chg: float = 1.2
    a2_max_t_pct_chg: float = 5.0
    a2_max_t_amp_pct: float = 6.0
    a2_min_price: float = 4.0
    a2_gap_range: tuple[float, float] = (-2.5, 2.0)

    # 引擎 B2（左侧超跌共振 + V2 股性过滤）
    b2_max_idx852_r20: float = -8.0
    b2_min_circ_mv_yi: float = 20.0
    b2_max_circ_mv_yi: float = 100.0
    b2_max_ret_20d: float = -15.0
    b2_max_ema20_dist_pct: float = -9.0
    b2_min_atr14_pct: float = 3.5
    b2_max_turnover: float = 4.0
    b2_max_avg_tr_20d: float = 6.5
    b2_min_vol_ratio_ma20: float = 0.45
    b2_max_vol_ratio_ma20: float = 1.10
    b2_min_close_pos: float = 0.60
    b2_min_body_pct: float = 1.8
    b2_min_body_ratio: float = 0.40
    b2_min_main_net_5d_pct: float = -6.0
    b2_gap_range: tuple[float, float] = (-3.0, 2.5)

    # 公共基础硬门 & 触发参数
    min_avg_amt_20: float = 50_000_000.0
    min_bars: int = 60
    ema_band_pct: float = 5.0
    ema_vol_mult: float = 2.0
    vol_ratio_threshold: float = 2.5
    price_chg_buffer: float = 5.0


def build_exit_plan(engine: str, exit_mode: str = "E2") -> dict[str, Any]:
    """返回实盘/模拟执行所需的严格退出计划参数（支持主力 E2 与骑牛 U2）。

    Args:
        engine: 触发引擎类型（"A2" 右侧低位点火，或 "B2" 左侧超跌共振）。
        exit_mode: 止盈退出模式：
            - "E2"：主力平衡模式（浮盈 +20% 触发峰值回撤 -10% 移动止盈，锁利底线 +12%，最长持仓 40 日）；
            - "U2"：骑牛趋势模式（浮盈 +20% 触发收盘破 MA10 止盈，锁利底线 +10%，最长持仓 50 日）。

    Returns:
        包含止损线、T+3 破 EMA20 规则、止盈激活/回撤/MA10 规则、时间止损与次日开盘跳空容忍带的字典。

    Raises:
        ValueError: 当 `exit_mode` 不是 "E2" 或 "U2" 时抛出。
    """
    mode = exit_mode.upper()
    if mode not in {"E2", "U2"}:
        raise ValueError(f"Unsupported exit_mode: {exit_mode!r}; expected 'E2' or 'U2'")
    is_a2 = engine.upper() == "A2"
    is_e2 = mode == "E2"
    return {
        "engine": "A2" if is_a2 else "B2",
        "exit_mode": mode,
        "sl_pct": -8.0 if is_a2 else None,  # 仅 A2 右侧引擎启用 -8% 硬止损；B2 超跌靠低位仓位与时间窗消化波动
        "t3_below_ema20_exit": is_a2,  # A2 若买入第 3 日仍跌破 EMA20 判定假突破离场
        "trigger_pct": 20.0,  # 持仓浮盈达到 +20% 后激活利润保护机制
        "trail_dd_pct": 10.0 if is_e2 else None,  # E2 启用最高点回撤 10% 移动止盈
        "ma10_close_exit": not is_e2,  # U2 不设固定回撤比例，改以收盘跌破 MA10 趋势离场
        "floor_pct": 12.0 if is_e2 else 10.0,  # 一旦激活止盈，至少锁定 +12%(E2) / +10%(U2) 利润底线
        "max_hold_days": 40 if is_e2 else 50,  # 激活止盈后的最长持仓交易日上限
        "non_triggered_max_days": 20,  # 20 个交易日内始终未达 +20% 触发线则到期换仓，提升资金效率
        "open_gap_range": [-2.5, 2.0] if is_a2 else [-3.0, 2.5],  # 次日竞价可执行跳空区间，超限放弃追高/接飞刀
    }


# Stage 1 读取 daily_kline 时的最小列投影，避免加载无用字段以严控峰值内存
_DUAL_V2_BAR_COLS: tuple[str, ...] = (
    "code",
    "exchange",
    "full_code",
    "trade_date",
    "close",
    "vol",
    "amount_yuan",
    "adj_open",
    "adj_high",
    "adj_low",
    "adj_close",
)


class DualV2Scanner:
    """严格 <= T 的 V2-B 双引擎选股扫描器（严禁访问 > T 未来数据）。"""

    def __init__(
        self,
        reader: PointInTimeReader,
        params: DualV2Params | None = None,
        *,
        moneyflow_tier: MoneyflowTier = "pro",
        symbol_chunk_size: int = 1200,
    ) -> None:
        """初始化 Dual V2 扫描器。

        Args:
            reader: 严格因果数据湖读取器（PointInTimeReader）。
            params: 双引擎入场参数配置；为 None 时采用验证过的 DualV2Params 默认值。
            moneyflow_tier: 资金流数据档位（"pro" 走 moneyflow，"free"/"auto" 兼容 moneyflow_em）。
            symbol_chunk_size: Stage 1 分块扫描 K 线的单批股票数（0 表示不分块；默认 1200 兼顾速度与内存）。
        """
        self.reader = reader
        self.params = params or DualV2Params()
        self.moneyflow_tier: MoneyflowTier = moneyflow_tier
        self.symbol_chunk_size = max(0, int(symbol_chunk_size))
        self._market = CNAStockMarket()

    def scan_date(
        self,
        trade_date: str,
        *,
        top_k: int = 5,
        exit_mode: str = "E2",
        moneyflow_tier: MoneyflowTier | None = None,
    ) -> dict[str, Any]:
        """在指定交易日 T 收盘后运行 V2-B 双引擎全市场扫描并输出 Top-K 标的。

        Args:
            trade_date: 目标信号日（支持 YYYYMMDD 或 YYYY-MM-DD）。
            top_k: 最终去重排序后保留的最大候选只数（默认 5 只）。
            exit_mode: 附带退出计划的模式（"E2" 或 "U2"）。
            moneyflow_tier: 可选单次调用覆盖的资金流档位。

        Returns:
            包含策略版本、中证 1000 市场状态、A2/B2 计数、参数快照与带退出计划 `picks` 列表的完整结果字典。
        """
        td = trade_date.replace("-", "")[:8]
        td_dt = datetime.strptime(td, "%Y%m%d").date()
        # 向前多回溯 450 自然日，确保 250 日滚动高低点与 60 日涨幅窗口完整覆盖节假日
        start_clean = (td_dt - timedelta(days=450)).strftime("%Y%m%d")
        p = self.params
        eff_tier: MoneyflowTier = moneyflow_tier or self.moneyflow_tier

        # 仅扫描沪深主板标的（main_board_only=True），同时缓存当前名称 ST 标记作为历史 ST 缺失兜底
        basic_pl = self.reader.load_stock_basic(columns=["code", "exchange", "full_code", "name", "industry"])
        eligible_syms: list[tuple[str, str]] = []
        meta_rows: list[dict[str, Any]] = []
        for row in basic_pl.to_dicts():
            code = str(row.get("code") or "").strip()
            exch = str(row.get("exchange") or "").strip().upper()
            full_code = str(row.get("full_code") or (f"{code}.{exch}" if code and exch else ""))
            if full_code and self._market.is_eligible_universe(full_code, main_board_only=True):
                eligible_syms.append((code, exch))
                name = str(row.get("name") or full_code)
                meta_rows.append(
                    {
                        "code": code,
                        "exchange": exch,
                        "symbol_name": name,
                        "industry": str(row.get("industry") or "未知"),
                        "cur_name_st": "ST" in name.upper(),
                    }
                )
        del basic_pl

        if not eligible_syms:
            return self._empty_result(td, exit_mode)

        basic_meta_pl = pl.DataFrame(meta_rows)
        del meta_rows

        # 先计算中证1000大盘环境（仅读单只指数），以便决定是否需要 B2 路径与资金流加载
        idx852_up, idx852_r20 = self._compute_idx852_regime(td, start_clean)
        need_b2 = idx852_r20 <= p.b2_max_idx852_r20

        # Stage 1: 分块扫描 daily_kline 并计算所有纯量价指标，仅保留当日快照与 20/5 日尾窗键
        key_cols = ["code", "exchange"]
        chunk_sz = self.symbol_chunk_size if self.symbol_chunk_size > 0 else len(eligible_syms)
        had_any_bars = False
        sw_ret_parts: list[pl.DataFrame] = []
        today_bar_parts: list[pl.DataFrame] = []
        bar_keys_20_parts: list[pl.DataFrame] = []
        bar_tail_5_parts: list[pl.DataFrame] = []

        for offset in range(0, len(eligible_syms), chunk_sz):
            chunk_syms = eligible_syms[offset : offset + chunk_sz]
            bars_pl = self.reader.load_bars_up_to(
                as_of_date=td,
                start_date=start_clean,
                symbols=chunk_syms,
                adj="hfq",
                columns=_DUAL_V2_BAR_COLS,
            )
            if bars_pl.is_empty():
                del bars_pl
                continue
            had_any_bars = True

            # 仅保留在 td 当日有真实 K 线的标的（停牌/退市标的不会进入 today_df 或 sw_rps）
            bars_pl = bars_pl.filter((pl.col("trade_date") == td).any().over(key_cols)).sort(
                ["code", "exchange", "trade_date"]
            )
            if bars_pl.is_empty():
                del bars_pl
                continue

            # 在 Polars 向量化管道中一次算出所有纯量价指标（全部分组键 over(code, exchange) 严格按个股隔离）：
            # - 均量类：prev_vol_ma5/10/20 使用 shift(1) 严格排除当日成交量避免放量自我稀释
            # - 收益类：prev3_ret 为 [t-4 -> t-1] 前 3 日累计涨跌幅，用于确认 A2 启动前股价已温和企稳
            # - 波动与结构类：atr14_pct、250 日区间分位、收盘位置 close_pos 与实体占比 body_ratio
            bars_pl = bars_pl.with_columns(
                [
                    pl.col("close").cast(pl.Float64).alias("t_price"),
                    pl.col("adj_close").ewm_mean(span=20, adjust=False).over(key_cols).alias("ema20"),
                    pl.col("amount_yuan").rolling_mean(window_size=20).over(key_cols).alias("avg_amt_20"),
                    pl.col("vol").rolling_mean(window_size=2).over(key_cols).alias("vol2"),
                    pl.col("vol").rolling_mean(window_size=20).over(key_cols).alias("vol20"),
                    pl.col("vol").shift(1).rolling_mean(window_size=5).over(key_cols).alias("prev_vol_ma5"),
                    pl.col("vol").shift(1).rolling_mean(window_size=10).over(key_cols).alias("prev_vol_ma10"),
                    pl.col("vol").shift(1).rolling_mean(window_size=20).over(key_cols).alias("prev_vol_ma20"),
                    (pl.col("adj_close") / pl.col("adj_close").shift(1).over(key_cols) - 1.0).mul(100.0).alias("t_pct_chg"),
                    (pl.col("adj_close") / pl.col("adj_close").shift(2).over(key_cols) - 1.0).mul(100.0).alias("price_chg_2d"),
                    (pl.col("adj_close") / pl.col("adj_open") - 1.0).mul(100.0).alias("t_body_pct"),
                    ((pl.col("adj_high") - pl.col("adj_low")) / pl.col("adj_close").shift(1).over(key_cols))
                    .mul(100.0)
                    .alias("t_amp_pct"),
                    (pl.col("adj_close").shift(1).over(key_cols) / pl.col("adj_close").shift(4).over(key_cols) - 1.0)
                    .mul(100.0)
                    .alias("prev3_ret"),
                    (pl.col("adj_close") / pl.col("adj_close").shift(5).over(key_cols) - 1.0).mul(100.0).alias("ret_5d_hist"),
                    (pl.col("adj_close") / pl.col("adj_close").shift(20).over(key_cols) - 1.0).mul(100.0).alias("ret_20d"),
                    (pl.col("adj_close") / pl.col("adj_close").shift(60).over(key_cols) - 1.0).mul(100.0).alias("ret_60d"),
                    pl.col("adj_high").rolling_max(window_size=250).over(key_cols).alias("high_250d"),
                    pl.col("adj_low").rolling_min(window_size=250).over(key_cols).alias("low_250d"),
                    pl.max_horizontal(
                        pl.col("adj_high") - pl.col("adj_low"),
                        (pl.col("adj_high") - pl.col("adj_close").shift(1).over(key_cols)).abs(),
                        (pl.col("adj_low") - pl.col("adj_close").shift(1).over(key_cols)).abs(),
                    )
                    .rolling_mean(window_size=14)
                    .over(key_cols)
                    .truediv(pl.col("adj_close"))
                    .mul(100.0)
                    .alias("atr14_pct"),
                    pl.when(pl.col("adj_high") > pl.col("adj_low"))
                    .then((pl.col("adj_close") - pl.col("adj_low")) / (pl.col("adj_high") - pl.col("adj_low")))
                    .otherwise(0.5)
                    .alias("close_pos"),
                    pl.when(pl.col("adj_high") > pl.col("adj_low"))
                    .then((pl.col("adj_close") - pl.col("adj_open")).abs() / (pl.col("adj_high") - pl.col("adj_low")))
                    .otherwise(0.0)
                    .alias("body_ratio"),
                    pl.col("code").cum_count().over(key_cols).alias("bar_idx"),
                ]
            ).with_columns(
                [
                    ((pl.col("adj_close") / pl.col("ema20") - 1.0) * 100.0).alias("ema20_dist_pct"),
                    ((pl.col("adj_close").shift(1).over(key_cols) / pl.col("ema20").shift(1).over(key_cols) - 1.0) * 100.0).alias(
                        "prev_ema20_dist"
                    ),
                    pl.col("t_pct_chg").rolling_median(window_size=19).over(key_cols).alias("med_ret_20"),
                    (pl.col("vol2") / pl.col("vol20")).alias("vol_ratio_vp"),
                    pl.when(pl.col("prev_vol_ma20") > 0)
                    .then(pl.col("vol") / pl.col("prev_vol_ma20"))
                    .otherwise(1.0)
                    .alias("vol_ratio_ma20"),
                    pl.when(pl.col("high_250d") > pl.col("low_250d"))
                    .then((pl.col("adj_close") - pl.col("low_250d")) / (pl.col("high_250d") - pl.col("low_250d")))
                    .otherwise(0.5)
                    .alias("range_pos_250d"),
                ]
            )

            td_rows = bars_pl.filter(pl.col("trade_date") == td)
            # 先保留全量当日主板 5 日收益，确保申万行业 RPS 基准覆盖全市场而非仅流动性过滤子集
            sw_ret_parts.append(td_rows.select([*key_cols, "trade_date", "ret_5d_hist"]))

            eligible_td = td_rows.filter(
                (pl.col("bar_idx") >= p.min_bars) & (pl.col("avg_amt_20") >= p.min_avg_amt_20)
            )
            if not eligible_td.is_empty():
                today_bar_parts.append(eligible_td)
                surviving = eligible_td.select(key_cols).unique()
                bars_surv = bars_pl.join(surviving, on=key_cols, how="semi")
                # 仅抽取存活标的近 20 bar 键（给 Stage 2 算 20 日均换手）与近 5 bar 明细（给 B2 算 5 日去重 S4 与资金流）
                tail_pos = pl.len().over(key_cols) - 1 - pl.int_range(0, pl.len()).over(key_cols)
                bar_keys_20_parts.append(bars_surv.filter(tail_pos < 20).select([*key_cols, "trade_date"]))
                if need_b2:
                    bar_tail_5_parts.append(
                        bars_surv.filter(tail_pos < 5).select(
                            [
                                *key_cols,
                                "trade_date",
                                "amount_yuan",
                                "vol",
                                "adj_open",
                                "adj_close",
                                "ret_20d",
                                "ema20_dist_pct",
                                "prev_vol_ma20",
                                "close_pos",
                            ]
                        )
                    )
                del bars_surv, surviving
            # 主动释放分块 DataFrame 并触发 GC，防止多批拼接前出现峰值内存飙升
            del td_rows, eligible_td, bars_pl
            gc.collect()

        if not had_any_bars:
            return self._empty_result(td, exit_mode)

        if not today_bar_parts:
            return {
                "strategy_version": "v2b",
                "exit_mode": exit_mode.upper(),
                "trade_date": td,
                "market_regime": {"idx852_up": idx852_up, "idx852_r20": round(idx852_r20, 2)},
                "counts": {"A2": 0, "B2": 0, "candidates_total": 0, "total": 0},
                "params": asdict(p),
                "picks": [],
            }

        today_df = pl.concat(today_bar_parts, how="vertical")
        bar_keys_20 = pl.concat(bar_keys_20_parts, how="vertical")
        bar_tail_5 = pl.concat(bar_tail_5_parts, how="vertical") if bar_tail_5_parts else None
        sw_ret_all = pl.concat(sw_ret_parts, how="vertical")
        del today_bar_parts, bar_keys_20_parts, bar_tail_5_parts, sw_ret_parts

        # 计算全市场申万行业 5 日强度 RPS（基于所有在 td 有交易的合法主板标的）
        sw_raw = self.reader.load_sw_members_up_to(as_of_date=td)
        if sw_raw is not None and not sw_raw.is_empty():
            sw_m = sw_raw.select(
                [
                    pl.col("code"),
                    pl.col("exchange"),
                    pl.col("index_code").alias("sw_code"),
                    pl.col("in_date").cast(pl.Utf8).str.replace_all("-", "").str.slice(0, 8),
                    pl.col("out_date").cast(pl.Utf8).fill_null("").str.replace_all("-", "").str.slice(0, 8),
                ]
            )
            sw_map_df = (
                sw_ret_all.join(sw_m, on=key_cols, how="left")
                .filter(
                    pl.col("sw_code").is_not_null()
                    & (pl.col("in_date") <= pl.col("trade_date"))
                    & ((pl.col("out_date") == "") | (pl.col("trade_date") < pl.col("out_date")))
                )
                .sort([*key_cols, "in_date"])
                .unique(subset=key_cols, keep="last")
            )
            sw_ind = (
                sw_map_df.group_by("sw_code")
                .agg(pl.col("ret_5d_hist").mean().alias("sw_ret_5d"))
                .with_columns(
                    pl.when(pl.len() > 1)
                    .then((pl.col("sw_ret_5d").rank(method="min") - 1.0) / (pl.len() - 1.0) * 100.0)
                    .otherwise(50.0)
                    .alias("sw_rps")
                )
            )
            sw_stock_rps = sw_map_df.join(sw_ind, on="sw_code", how="left").select([*key_cols, "sw_rps"])
            today_df = today_df.join(sw_stock_rps, on=key_cols, how="left").with_columns(pl.col("sw_rps").fill_null(50.0))
            del sw_m, sw_map_df, sw_ind, sw_stock_rps
        else:
            today_df = today_df.with_columns(pl.lit(50.0).alias("sw_rps"))
        del sw_raw, sw_ret_all

        surviving_syms = list(today_df.select(key_cols).unique().iter_rows())

        # Stage 2: 单独加载 daily_basic（仅 20 bar 尾窗 + 过滤标的 + 5 列裁剪）
        min_db_date = str(bar_keys_20["trade_date"].min())
        db_raw = self.reader.load_daily_basic_up_to(
            as_of_date=td,
            start_date=min_db_date,
            symbols=surviving_syms,
            columns=["code", "exchange", "trade_date", "turnover_rate", "circ_mv"],
        )
        if db_raw is not None and not db_raw.is_empty():
            db_pl = db_raw.select(
                [
                    pl.col("code"),
                    pl.col("exchange"),
                    pl.col("trade_date").cast(pl.Utf8).str.replace_all("-", "").str.slice(0, 8).alias("trade_date"),
                    pl.col("turnover_rate").cast(pl.Float64),
                    pl.col("circ_mv").cast(pl.Float64),
                ]
            )
        else:
            db_pl = pl.DataFrame(
                schema={
                    "code": pl.Utf8,
                    "exchange": pl.Utf8,
                    "trade_date": pl.Utf8,
                    "turnover_rate": pl.Float64,
                    "circ_mv": pl.Float64,
                }
            )
        del db_raw

        db_joined = (
            bar_keys_20.join(db_pl, on=[*key_cols, "trade_date"], how="left")
            .sort([*key_cols, "trade_date"])
            .with_columns(
                [
                    pl.col("turnover_rate").rolling_mean(window_size=20).over(key_cols).alias("avg_tr_20d"),
                    (pl.col("circ_mv") / 10000.0).alias("circ_mv_yi"),
                ]
            )
        )
        db_today = db_joined.filter(pl.col("trade_date") == td).select(
            [*key_cols, "turnover_rate", "circ_mv", "circ_mv_yi", "avg_tr_20d"]
        )
        db_turnover_tail = db_joined.select([*key_cols, "trade_date", "turnover_rate"]) if need_b2 else None
        del db_pl, db_joined, bar_keys_20
        gc.collect()

        # Stage 3: 仅加载 td 单日 hist_st_flags（避免读取 450 天全表）
        hist_st_raw = self.reader.load_optional_table_up_to(
            "hist_st_flags",
            as_of_date=td,
            start_date=td,
            symbols=surviving_syms,
            columns=["code", "exchange", "trade_date", "is_st"],
        )
        if hist_st_raw is not None and not hist_st_raw.is_empty():
            st_df = hist_st_raw.select(
                [
                    pl.col("code"),
                    pl.col("exchange"),
                    pl.col("trade_date").cast(pl.Utf8).str.replace_all("-", "").str.slice(0, 8).alias("trade_date"),
                    pl.col("is_st").cast(pl.Boolean).alias("real_is_st"),
                ]
            )
        else:
            st_df = pl.DataFrame(
                schema={"code": pl.Utf8, "exchange": pl.Utf8, "trade_date": pl.Utf8, "real_is_st": pl.Boolean}
            )
        del hist_st_raw

        today_df = (
            today_df.join(basic_meta_pl, on=key_cols, how="inner")
            .join(db_today, on=key_cols, how="left")
            .join(st_df, on=[*key_cols, "trade_date"], how="left")
            .with_columns(pl.col("real_is_st").fill_null(pl.col("cur_name_st")))
        )
        del basic_meta_pl, db_today, st_df

        # 公共基础硬门：剔除次新（< min_bars）、历史 ST、超小流通盘（< 20 亿）与低流动性标的
        today_clean = today_df.filter(
            (pl.col("bar_idx") >= p.min_bars)
            & (~pl.col("real_is_st"))
            & (pl.col("circ_mv") >= p.a2_min_circ_mv_yi * 10000.0)
            & (pl.col("avg_amt_20") >= p.min_avg_amt_20)
        )
        del today_df

        picks: list[dict[str, Any]] = []

        # === 引擎 A2（右侧低位点火）：仅在中证 1000 站上 MA20 的偏多环境中启用 ===
        if idx852_up and not today_clean.is_empty():
            # 构造排他型 ema20_vol_only：要求贴近 EMA20 温和放量突破，同时排除已触发剧烈量价异动(vol_price_trig)的追高标的
            vol_price_trig = (pl.col("vol_ratio_vp") >= p.vol_ratio_threshold) & (
                pl.col("price_chg_2d") > (pl.col("med_ret_20") + p.price_chg_buffer)
            )
            ema20_vol_only = (
                (pl.col("prev_ema20_dist").abs() <= p.ema_band_pct)
                & (pl.col("adj_close") > pl.col("ema20"))
                & (pl.col("prev_vol_ma5") > 0)
                & (pl.col("prev_vol_ma10") > 0)
                & (pl.col("vol") >= p.ema_vol_mult * pl.col("prev_vol_ma5"))
                & (pl.col("vol") >= p.ema_vol_mult * pl.col("prev_vol_ma10"))
                & (~vol_price_trig)
            )
            # 叠加 V2 股性过滤（20~150 亿中小盘、年线低位 <=0.45、中短期未透支、低波动、温和阳线、前3日先止跌回升）
            # 打分偏向：低换手、低年度分位、低 60 日涨幅、偏小市值与强申万行业（sw_rps 正权）
            a2_df = (
                today_clean.filter(
                    ema20_vol_only
                    & (pl.col("circ_mv_yi").is_between(p.a2_min_circ_mv_yi, p.a2_max_circ_mv_yi))
                    & (pl.col("range_pos_250d") <= p.a2_max_range_pos_250d)
                    & (pl.col("ret_60d") <= p.a2_max_ret_60d)
                    & (pl.col("ret_20d") <= p.a2_max_ret_20d)
                    & (pl.col("turnover_rate").is_between(p.a2_min_turnover, p.a2_max_turnover))
                    & (pl.col("atr14_pct") <= p.a2_max_atr14_pct)
                    & (pl.col("t_pct_chg").is_between(p.a2_min_t_pct_chg, p.a2_max_t_pct_chg))
                    & (pl.col("t_amp_pct") <= p.a2_max_t_amp_pct)
                    & (pl.col("prev3_ret") > 0.0)
                    & (pl.col("t_price") >= p.a2_min_price)
                )
                .with_columns(
                    (
                        -0.8 * pl.col("turnover_rate")
                        - 4.0 * pl.col("range_pos_250d")
                        - 0.05 * pl.col("ret_60d")
                        - 0.01 * pl.col("circ_mv_yi")
                        + 0.02 * pl.col("sw_rps")
                    ).alias("score")
                )
            )
            for r in a2_df.to_dicts():
                picks.append(self._format_pick(r, engine="A2", exit_mode=exit_mode))

        # === 引擎 B2（左侧超跌共振）：仅在中证 1000 近 20 日跌幅 <= -8% 的恐慌杀跌环境中启用 ===
        if need_b2 and not today_clean.is_empty() and bar_tail_5 is not None and db_turnover_tail is not None:
            # Stage 4: 在 5 bar 尾窗上计算严格 S4（5日去重）
            # S4 原始条件：20日深跌 + 远离 EMA20 负乖离 + 低换手缩量收光头阳线；
            # 5日去重：要求前 4 个交易日均未触发过 S4，确保只捕捉本轮杀跌后的首个止跌反转日。
            s4_raw = (
                (pl.col("ret_20d") <= -12.0)
                & (pl.col("ema20_dist_pct") <= -8.0)
                & (pl.col("turnover_rate") <= p.b2_max_turnover)
                & (pl.col("vol") <= p.b2_max_vol_ratio_ma20 * pl.col("prev_vol_ma20"))
                & (pl.col("adj_close") > pl.col("adj_open"))
                & (pl.col("close_pos") >= p.b2_min_close_pos)
            )
            dedup_s4_df = (
                bar_tail_5.join(db_turnover_tail, on=[*key_cols, "trade_date"], how="left")
                .sort([*key_cols, "trade_date"])
                .with_columns(s4_raw.alias("s4_raw"))
                .with_columns(
                    (
                        pl.col("s4_raw")
                        & ~(
                            pl.col("s4_raw").shift(1).fill_null(False).over(key_cols)
                            | pl.col("s4_raw").shift(2).fill_null(False).over(key_cols)
                            | pl.col("s4_raw").shift(3).fill_null(False).over(key_cols)
                            | pl.col("s4_raw").shift(4).fill_null(False).over(key_cols)
                        )
                    ).alias("is_s4")
                )
                .filter(pl.col("trade_date") == td)
                .select([*key_cols, "is_s4"])
            )
            # B2 预筛：进一步收紧 20 日跌幅/负乖离/流通盘、要求高波动弹性(atr14>=3.5%)及扎实阳线实体
            b2_pre_df = (
                today_clean.join(dedup_s4_df, on=key_cols, how="left")
                .with_columns(pl.col("is_s4").fill_null(False))
                .filter(
                    pl.col("is_s4")
                    & (pl.col("circ_mv_yi").is_between(p.b2_min_circ_mv_yi, p.b2_max_circ_mv_yi))
                    & (pl.col("ret_20d") <= p.b2_max_ret_20d)
                    & (pl.col("ema20_dist_pct") <= p.b2_max_ema20_dist_pct)
                    & (pl.col("atr14_pct") >= p.b2_min_atr14_pct)
                    & (pl.col("turnover_rate") <= p.b2_max_turnover)
                    & (pl.col("avg_tr_20d") <= p.b2_max_avg_tr_20d)
                    & (pl.col("vol_ratio_ma20") >= p.b2_min_vol_ratio_ma20)
                    & (pl.col("t_body_pct") >= p.b2_min_body_pct)
                    & (pl.col("body_ratio") >= p.b2_min_body_ratio)
                )
            )
            if not b2_pre_df.is_empty():
                b2_keys = b2_pre_df.select(key_cols).unique()
                b2_syms = list(b2_keys.iter_rows())
                b2_bar_keys_5 = bar_tail_5.join(b2_keys, on=key_cols, how="semi").select(
                    [*key_cols, "trade_date", "amount_yuan"]
                )
                min_mf_date = str(b2_bar_keys_5["trade_date"].min())
                mf_raw = self.reader.load_moneyflow_up_to(
                    as_of_date=td,
                    start_date=min_mf_date,
                    symbols=b2_syms,
                    tier=eff_tier,
                    columns=["code", "exchange", "trade_date", "main_net_wan", "mf_turnover_wan"],
                )
                if mf_raw is not None and not mf_raw.is_empty():
                    mf_pl = mf_raw.select(
                        [
                            pl.col("code"),
                            pl.col("exchange"),
                            pl.col("trade_date").cast(pl.Utf8).str.replace_all("-", "").str.slice(0, 8).alias("trade_date"),
                            pl.col("main_net_wan").cast(pl.Float64),
                            pl.col("mf_turnover_wan").cast(pl.Float64),
                        ]
                    )
                else:
                    mf_pl = pl.DataFrame(
                        schema={
                            "code": pl.Utf8,
                            "exchange": pl.Utf8,
                            "trade_date": pl.Utf8,
                            "main_net_wan": pl.Float64,
                            "mf_turnover_wan": pl.Float64,
                        }
                    )
                mf_joined = b2_bar_keys_5.join(mf_pl, on=[*key_cols, "trade_date"], how="left").sort(
                    [*key_cols, "trade_date"]
                )
                if eff_tier != "pro":
                    # free/auto 模式下若 moneyflow_em 未提供分单成交额，则安全回退至个股当日成交额(万元)
                    mf_joined = mf_joined.with_columns(
                        pl.when(pl.col("mf_turnover_wan").is_not_null())
                        .then(pl.col("mf_turnover_wan"))
                        .when(pl.col("main_net_wan").is_not_null())
                        .then(pl.col("amount_yuan").cast(pl.Float64) / 10000.0)
                        .otherwise(None)
                        .alias("mf_turnover_wan")
                    )
                mf_today = (
                    mf_joined.with_columns(
                        (
                            pl.col("main_net_wan").rolling_sum(window_size=5).over(key_cols)
                            / pl.col("mf_turnover_wan").rolling_sum(window_size=5).over(key_cols)
                            * 100.0
                        ).alias("main_net_5d_pct")
                    )
                    .filter(pl.col("trade_date") == td)
                    .select([*key_cols, "main_net_5d_pct"])
                )
                # B2 终筛与打分：过滤 5 日主力大举出逃的“飞刀股”，优先超跌更深、弹性更高、主力托底更好、市值更小标的
                b2_df = (
                    b2_pre_df.join(mf_today, on=key_cols, how="left")
                    .filter(pl.col("main_net_5d_pct").fill_null(0.0) >= p.b2_min_main_net_5d_pct)
                    .with_columns(
                        (
                            -0.3 * pl.col("ret_20d")
                            + 1.0 * pl.col("atr14_pct")
                            + 0.3 * pl.col("main_net_5d_pct").fill_null(0.0)
                            - 0.03 * pl.col("circ_mv_yi")
                        ).alias("score")
                    )
                )
                for r in b2_df.to_dicts():
                    picks.append(self._format_pick(r, engine="B2", exit_mode=exit_mode))

        # 同标的跨引擎去重：保留更高分的一条记录，同分按 full_code 字典序确定性破平，最后截取 top_k
        dedup: dict[str, dict[str, Any]] = {}
        for item in sorted(picks, key=lambda x: (-x["score"], x["full_code"])):
            if item["full_code"] not in dedup:
                dedup[item["full_code"]] = item
        ranked = list(dedup.values())[:top_k]

        return {
            "strategy_version": "v2b",
            "exit_mode": exit_mode.upper(),
            "trade_date": td,
            "market_regime": {"idx852_up": idx852_up, "idx852_r20": round(idx852_r20, 2)},
            "counts": {
                "A2": sum(1 for x in ranked if x["engine"] == "A2"),
                "B2": sum(1 for x in ranked if x["engine"] == "B2"),
                "candidates_total": len(dedup),
                "total": len(ranked),
            },
            "params": asdict(p),
            "picks": ranked,
        }

    def _compute_idx852_regime(self, td: str, start_clean: str) -> tuple[bool, float]:
        """计算截止 td 日中证 1000（000852.SH）的大盘环境状态。

        Args:
            td: 清洗后的 8 位交易日（YYYYMMDD）。
            start_clean: 历史回溯起始日（YYYYMMDD）。

        Returns:
            二元组 `(idx852_up, idx852_r20)`：
            - `idx852_up`: 最新收盘价是否 >= 近 20 日均线（决定 A2 右侧引擎是否开启）；
            - `idx852_r20`: 近 20 个交易日累计涨跌幅百分比（<= -8% 时触发 B2 左侧超跌引擎）。
            若中证 1000 指数数据缺失，安全返回 `(False, 0.0)` 保持双引擎均不盲目开火。
        """
        idx_df = self.reader.load_optional_table_up_to(
            "index_daily",
            as_of_date=td,
            start_date=start_clean,
            symbols=[("000852", "SH")],
            columns=["code", "exchange", "trade_date", "close"],
        )
        if idx_df is None or idx_df.is_empty():
            return False, 0.0
        sub852 = (
            idx_df.with_columns(pl.col("trade_date").cast(pl.Utf8).str.replace_all("-", "").str.slice(0, 8).alias("td"))
            .filter((pl.col("code") == "000852") & (pl.col("exchange") == "SH"))
            .sort("td")
        )
        if sub852.is_empty():
            return False, 0.0
        closes = sub852["close"].to_numpy().astype(float)
        ma20 = float(np.mean(closes[-20:])) if len(closes) >= 1 else 0.0
        idx852_up = bool(closes[-1] >= ma20)
        idx852_r20 = float((closes[-1] / closes[-21] - 1.0) * 100.0) if len(closes) >= 21 and closes[-21] > 0 else 0.0
        return idx852_up, idx852_r20

    @staticmethod
    def _format_pick(row: dict[str, Any], *, engine: str, exit_mode: str) -> dict[str, Any]:
        """将单个候选标的行记录规范化为带退出计划的输出字典。"""
        return {
            "engine": engine,
            "code": row["code"],
            "exchange": row["exchange"],
            "full_code": row["full_code"],
            "symbol_name": row["symbol_name"],
            "industry": row["industry"],
            "trade_date": row["trade_date"],
            "score": round(float(row["score"]), 3),
            "t_close": round(float(row["t_price"]), 2),
            "t_pct_chg": round(float(row["t_pct_chg"]), 2),
            "circ_mv_yi": round(float(row["circ_mv_yi"]), 1),
            "turnover_rate": round(float(row["turnover_rate"]), 2),
            "avg_tr_20d": round(float(row["avg_tr_20d"] or 0.0), 2),
            "vol_ratio_ma20": round(float(row["vol_ratio_ma20"] or 1.0), 2),
            "ret_20d": round(float(row["ret_20d"]), 2),
            "sw_rps": round(float(row["sw_rps"]), 1),
            "exit_plan": build_exit_plan(engine, exit_mode=exit_mode),
        }

    def _empty_result(self, td: str, exit_mode: str) -> dict[str, Any]:
        """在无可用行情或合法标的池为空时构造标准空结果载荷。"""
        return {
            "strategy_version": "v2b",
            "exit_mode": exit_mode.upper(),
            "trade_date": td,
            "market_regime": {"idx852_up": False, "idx852_r20": 0.0},
            "counts": {"A2": 0, "B2": 0, "candidates_total": 0, "total": 0},
            "picks": [],
        }
