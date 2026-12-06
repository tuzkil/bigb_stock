"""离线人工审阅工作台（Workbench）数据集与 2026 黑盒样本构建模块。

所属层级：``eval_lab`` 离线事后评测层。
架构隔离说明：
- 本模块同时使用 ``PointInTimeReader``（读取历史特征所需数据）与 ``OutcomeReader``（读取未来行情、涨跌停、
  历史 ST 与资金流以仿真完整出场路径与事后收益），仅允许在离线 ``eval_lab`` 任务中运行；
- 为防止人工审阅导致过拟合，构建管线将信号严格按时间隔离为两份产物：
  1. 2022~2025 审阅分层抽样包（``dual_a2_b2_2022_2025.json``），供人工在工作台看图打标与经验蒸馏；
  2. 2026 锁定黑盒样本表（``blackbox_2026.parquet``），不进入审阅界面，仅用于样本外规则验证。

核心功能：
- 严格遵循 A 股 T+1 锁仓规则的多模式出场仿真器（``simulate_exit``，支持 E2 / U2 / E4 与 E0 基准）；
- 双引擎（A2 右侧低位点火、B2 左侧超跌共振）全市场向量化特征工程与申万行业 RPS 计算；
- 面向前端 Lightweight Charts 的局部窗口动态前复权 K 线构建（避免静态全历史复权漂移）。
"""

from __future__ import annotations

import glob
import json
import os
import random
import tempfile
from bisect import bisect_right
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from bigb_stock.core.config import AppConfig
from bigb_stock.core.pit_reader import OutcomeReader, PointInTimeReader
from bigb_stock.eval_lab.outcomes import join_snapshots_and_outcomes
from bigb_stock.markets import CNAStockMarket

# 单笔双边交易综合成本默认扣减（佣金 + 印花税 + 滑点，单位：%）
COST_PCT = 0.15

# 供人工审阅工作台展示及经验蒸馏使用的 23 项核心客观特征元信息映射（特征键 -> 中文标签）
FEATURE_META: dict[str, str] = {
    "circ_mv_yi": "流通市值(亿)",
    "turnover_rate": "T日换手率(%)",
    "atr14_pct": "14日振幅ATR(%)",
    "ret_20d": "20日涨幅(%)",
    "ret_60d": "60日涨幅(%)",
    "range_pos_250d": "年内位置(0-1)",
    "ema20_dist_pct": "偏离EMA20(%)",
    "ma60_dist_pct": "偏离MA60(%)",
    "ma60_slope_10d": "MA60 10日斜率(%)",
    "ema20_vs_ma60_pct": "EMA20相对MA60(%)",
    "t_pct_chg": "T日涨跌幅(%)",
    "t_amp_pct": "T日振幅(%)",
    "t_body_pct": "T日K线实体(%)",
    "close_pos": "收盘位置(0-1)",
    "body_ratio": "实体占全天比",
    "prev3_ret": "T日前3日涨幅(%)",
    "vol_ratio_ma20": "量比(vs20日均量)",
    "main_net_5d_pct": "5日主力净流入(%)",
    "sw_rps": "申万行业RPS",
    "idx852_r20": "中证1000 20日涨幅(%)",
    "t_price": "T日股价(元)",
    "avg_tr_20d": "20日均换手(%)",
    "avg_amp_20d": "20日均振幅(%)",
}


@dataclass(slots=True)
class ExitSimResult:
    """单笔交易的出场路径仿真结果。

    字段说明：
    - ``net_ret_pct``: 扣除交易成本后的策略加权净收益率（%）；
    - ``e0_ret_pct``: 同笔信号在 E0 基准规则（+20% 固定止盈、最长 20 日）下的净收益率（%）；
    - ``hold_days``: 含买入日在内的实际持仓交易日数；
    - ``sell_offset``: 最终清仓日相对买入日（T+1，下标 0）的交易日偏移量；
    - ``sell_price_rel``: 最终清仓价相对 T+1 买入价的涨跌幅（%）；
    - ``split_offset`` / ``split_price_rel``: E4 分批止盈模式下首次半仓兑现的偏移量与相对涨幅（非分批模式为 ``None``）；
    - ``exit_reason``: 中文出场原因标签（如硬止损、移动追踪止盈离场、满 20 日到期平仓等）。
    """

    net_ret_pct: float
    e0_ret_pct: float
    hold_days: int
    sell_offset: int
    sell_price_rel: float
    split_offset: int | None
    split_price_rel: float | None
    exit_reason: str


def simulate_exit(
    o_rel: np.ndarray,
    h_rel: np.ndarray,
    l_rel: np.ndarray,
    c_rel: np.ndarray,
    ma10_rel: np.ndarray | None = None,
    *,
    rule: str = "E2",
    sl: float | None,
    t3_below_ema20_exit: bool,
    t3_below_ema20_flag: bool,
    cost: float = COST_PCT,
) -> ExitSimResult:
    """严格遵循 A 股 T+1 锁仓规则，同步仿真主出场策略（E2 / U2 / E4）与 E0 基准路径。

    输入约定：
    - ``o_rel`` / ``h_rel`` / ``l_rel`` / ``c_rel`` / ``ma10_rel`` 均为相对 T+1 买入开盘价的涨跌幅数组（%）；
    - 下标 ``0`` 固定对应 T+1 买入日（``o_rel[0] == 0.0``），受 A 股 T+1 约束买入当日不可卖出，
      因此所有卖出判定循环均从 ``d = 1``（即 T+2 日）开始。

    出场规则差异：
    - ``E0``（基准）：固定 +20% 止盈、最长持仓 20 日，叠加硬止损 ``sl`` 与 T+3 破 EMA20 次日止损；
    - ``E2``（V2-B 推荐）：触及 +20% 触发移动追踪状态（+12% 保底线 + 最高点回撤 10% 动态止盈），最长延至 40 日；
    - ``U2``（趋势跟随）：触及 +20% 启动 +10% 保底，随后沿 MA10 持有（收盘破 MA10 次日开盘走），最长延至 50 日；
    - ``E4``（历史分批）：触及 +20% 时先锁定 50% 半仓收益，余下 50% 启动 +10% 保底与 10% 移动追踪。
    """
    mode = rule.upper()
    if mode not in {"E2", "E4", "U2"}:
        raise ValueError(f"Unsupported exit rule: {rule!r}")

    n = len(c_rel)
    base_max = min(20, n)
    ext_max = min(50 if mode == "U2" else 40, n)

    # 1. 计算 E0 基准路径（固定 +20% 止盈 / 满 20 日到期平仓），用于衡量高级出场规则的超额贡献
    e0_ret = float(c_rel[base_max - 1]) - cost
    for d in range(1, base_max):
        if t3_below_ema20_exit and t3_below_ema20_flag and d == 3:
            e0_ret = float(o_rel[d]) - cost
            break
        op, hi, lo = float(o_rel[d]), float(h_rel[d]), float(l_rel[d])
        # 优先判定开盘跳空触发（真实按开盘价成交），再按保守原则先验盘中止损再验盘中止盈
        if sl is not None and op <= sl:
            e0_ret = op - cost
            break
        if op >= 20.0:
            e0_ret = op - cost
            break
        if sl is not None and lo <= sl:
            e0_ret = sl - cost
            break
        if hi >= 20.0:
            e0_ret = 20.0 - cost
            break

    # 2. 初始化主出场规则参数与持仓状态机
    is_split = mode == "E4"
    use_ma10 = mode == "U2"
    trig_pct = 20.0
    trig_floor = 12.0 if mode == "E2" else 10.0
    trail_dd = 10.0 if mode in {"E2", "E4"} else None

    tranches: list[tuple[float, float, int]] = []  # 记录各分批成交的 (仓位权重, 净收益率, 持仓天数)
    rem_weight = 1.0
    triggered = False
    peak = max(0.0, float(h_rel[0]))  # 持仓以来已创出的最高相对涨幅（含 T+1 买入日高点）
    pending_close_exit = False        # 昨日收盘触发破位条件时置 True，次日集合竞价开盘离场
    pending_reason = "跌破保底次日离场"
    split_offset: int | None = None
    split_price_rel: float | None = None

    for d in range(1, ext_max):
        op = float(o_rel[d])
        hi = float(h_rel[d])
        lo = float(l_rel[d])
        cl = float(c_rel[d])

        # 规则 A：A2 引擎短线弱势淘汰（若 T+3 收盘低于 EMA20 且尚未激活大涨追踪，则第 4 天即 d=3 开盘离场）
        if t3_below_ema20_exit and t3_below_ema20_flag and d == 3 and not triggered:
            tranches.append((rem_weight, op - cost, d + 1))
            return ExitSimResult(
                net_ret_pct=sum(w * r for w, r, _ in tranches),
                e0_ret_pct=e0_ret,
                hold_days=d + 1,
                sell_offset=d,
                sell_price_rel=op,
                split_offset=split_offset,
                split_price_rel=split_price_rel,
                exit_reason="T+3破EMA20次日止损",
            )

        # 规则 B：执行前一交易日收盘挂起的次日开盘离场指令（如破保底或破 MA10）
        if pending_close_exit:
            tranches.append((rem_weight, op - cost, d + 1))
            return ExitSimResult(
                net_ret_pct=sum(w * r for w, r, _ in tranches),
                e0_ret_pct=e0_ret,
                hold_days=d + 1,
                sell_offset=d,
                sell_price_rel=op,
                split_offset=split_offset,
                split_price_rel=split_price_rel,
                exit_reason=pending_reason,
            )

        # 规则 C：计算当日生效的动态防守线 eff_sl = max(初始硬止损, 触发保底线, 高点回撤移动追踪线)
        eff_sl = sl
        if triggered:
            if eff_sl is None or trig_floor > eff_sl:
                eff_sl = trig_floor
            if trail_dd is not None and peak > 0:
                # 基于复利比例换算：净值从 (1 + peak%) 回撤 trail_dd% 后的相对收益水位
                tr_lvl = (1.0 + peak / 100.0) * (1.0 - trail_dd / 100.0) * 100.0 - 100.0
                if eff_sl is None or tr_lvl > eff_sl:
                    eff_sl = tr_lvl

        # 规则 D：开盘跳空直接跌破防守线，按实际开盘价成交离场
        if eff_sl is not None and op <= eff_sl:
            tranches.append((rem_weight, op - cost, d + 1))
            reason = "移动追踪止盈离场" if (triggered and trail_dd is not None) else ("破保底+10%止盈离场" if triggered else f"硬止损{sl:.0f}%")
            return ExitSimResult(
                net_ret_pct=sum(w * r for w, r, _ in tranches),
                e0_ret_pct=e0_ret,
                hold_days=d + 1,
                sell_offset=d,
                sell_price_rel=op,
                split_offset=split_offset,
                split_price_rel=split_price_rel,
                exit_reason=reason,
            )

        # 规则 E：开盘即站上 +20% 触发线，激活追踪状态（E4 模式下同步按开盘价减半仓）
        just_triggered = False
        if not triggered and op >= trig_pct:
            triggered = True
            just_triggered = True
            if is_split:
                split_offset = d
                split_price_rel = op
                tranches.append((0.5, op - cost, d + 1))
                rem_weight = 0.5

        # 规则 F：盘中最低价触及防守线离场（若同日开盘刚触发，则跳过盘中防守以避免无分钟线时的先后顺序歧义）
        if not just_triggered and eff_sl is not None and lo <= eff_sl:
            tranches.append((rem_weight, eff_sl - cost, d + 1))
            reason = "移动追踪止盈离场" if (triggered and trail_dd is not None) else ("破保底+10%止盈离场" if triggered else f"硬止损{sl:.0f}%")
            return ExitSimResult(
                net_ret_pct=sum(w * r for w, r, _ in tranches),
                e0_ret_pct=e0_ret,
                hold_days=d + 1,
                sell_offset=d,
                sell_price_rel=eff_sl,
                split_offset=split_offset,
                split_price_rel=split_price_rel,
                exit_reason=reason,
            )

        # 规则 G：盘中最高价触及 +20% 触发线，激活追踪状态（E4 模式按触发线兑现半仓）
        if not triggered and hi >= trig_pct:
            triggered = True
            just_triggered = True
            if is_split:
                split_offset = d
                split_price_rel = trig_pct
                tranches.append((0.5, trig_pct - cost, d + 1))
                rem_weight = 0.5

        # 收盘前更新阶段最高涨幅（仅影响下一个交易日起生效的移动追踪线，防止日内前视）
        if hi > peak:
            peak = hi

        # 规则 H：触发当日冲高回落且收盘已跌破保底线时，挂起次日开盘离场
        if just_triggered and cl <= trig_floor:
            pending_close_exit = True
            pending_reason = f"触发后跌破保底+{trig_floor:.0f}%次日离场"

        # 规则 I：U2 模式下触发后若收盘有效跌破 MA10，则挂起次日开盘止盈
        if triggered and use_ma10 and ma10_rel is not None and not np.isnan(ma10_rel[d]) and cl < float(ma10_rel[d]):
            pending_close_exit = True
            pending_reason = "触发+20%后跌破MA10次日止盈"

        # 规则 J：未触发大涨追踪时，满 20 交易日按收盘价强制平仓释放资金
        if not triggered and d == base_max - 1:
            tranches.append((rem_weight, cl - cost, d + 1))
            return ExitSimResult(
                net_ret_pct=sum(w * r for w, r, _ in tranches),
                e0_ret_pct=e0_ret,
                hold_days=d + 1,
                sell_offset=d,
                sell_price_rel=cl,
                split_offset=split_offset,
                split_price_rel=split_price_rel,
                exit_reason="满20日到期平仓",
            )

        # 规则 K：已触发追踪后达到最长延展窗口（40 日或 50 日），按收盘价清仓
        if d == ext_max - 1:
            tranches.append((rem_weight, cl - cost, d + 1))
            return ExitSimResult(
                net_ret_pct=sum(w * r for w, r, _ in tranches),
                e0_ret_pct=e0_ret,
                hold_days=d + 1,
                sell_offset=d,
                sell_price_rel=cl,
                split_offset=split_offset,
                split_price_rel=split_price_rel,
                exit_reason=f"满{ext_max}日追踪清仓",
            )

    # 兜底：若行情序列不足 2 根或提前触达数据末端，则按最后一根收盘价平仓
    last_cl = float(c_rel[-1])
    tranches.append((rem_weight, last_cl - cost, n))
    return ExitSimResult(
        net_ret_pct=sum(w * r for w, r, _ in tranches),
        e0_ret_pct=e0_ret,
        hold_days=n,
        sell_offset=max(0, n - 1),
        sell_price_rel=last_cl,
        split_offset=split_offset,
        split_price_rel=split_price_rel,
        exit_reason="数据末端平仓",
    )


def simulate_e4_exit(
    o_rel: np.ndarray,
    h_rel: np.ndarray,
    l_rel: np.ndarray,
    c_rel: np.ndarray,
    *,
    sl: float | None,
    t3_below_ema20_exit: bool,
    t3_below_ema20_flag: bool,
    cost: float = COST_PCT,
) -> ExitSimResult:
    """向后兼容的 E4 分批止盈仿真封装，直接委托 ``simulate_exit(..., rule="E4")`` 执行。"""
    return simulate_exit(
        o_rel,
        h_rel,
        l_rel,
        c_rel,
        rule="E4",
        sl=sl,
        t3_below_ema20_exit=t3_below_ema20_exit,
        t3_below_ema20_flag=t3_below_ema20_flag,
        cost=cost,
    )


def _fmt_date(d: str) -> str:
    """将 ``YYYYMMDD`` 日期规整为 Lightweight Charts 所需的 ``YYYY-MM-DD`` 格式。"""
    s = str(d).replace("-", "")[:8]
    return f"{s[:4]}-{s[4:6]}-{s[6:8]}"


def _bucket_outcome(ret_pct: float) -> str:
    """按单笔策略净收益率划分审阅分层桶：``win``（>=+10%）、``fail``（<=-5%）或 ``neutral``。"""
    if ret_pct >= 10.0:
        return "win"
    if ret_pct <= -5.0:
        return "fail"
    return "neutral"


def _stratified_sample(rows: list[dict[str, Any]], target_n: int, rng: random.Random) -> list[dict[str, Any]]:
    """按 40% 显著盈利 / 35% 显著失败 / 25% 中性比例分层随机抽样，确保人工审阅兼顾正反例。

    若某一分层配额不足，则自动从其余分层的未抽中剩余样本中补齐至 ``target_n``，并最终随机打乱顺序，
    防止人工看图时因收益连续聚堆而产生锚定偏差。
    """
    if len(rows) <= target_n:
        out = list(rows)
        rng.shuffle(out)
        return out

    wins = [r for r in rows if r["outcome_bucket"] == "win"]
    fails = [r for r in rows if r["outcome_bucket"] == "fail"]
    neutrals = [r for r in rows if r["outcome_bucket"] == "neutral"]
    rng.shuffle(wins)
    rng.shuffle(fails)
    rng.shuffle(neutrals)

    q_win = min(len(wins), round(target_n * 0.40))
    q_fail = min(len(fails), round(target_n * 0.35))
    q_neu = min(len(neutrals), target_n - q_win - q_fail)

    picked = wins[:q_win] + fails[:q_fail] + neutrals[:q_neu]
    rem = target_n - len(picked)
    if rem > 0:
        leftovers = wins[q_win:] + fails[q_fail:] + neutrals[q_neu:]
        rng.shuffle(leftovers)
        picked.extend(leftovers[:rem])
    rng.shuffle(picked)
    return picked[:target_n]


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    """以同目录临时文件 + ``os.replace`` 原子写入紧凑格式 JSON，避免审阅数据包半写损坏。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp_name, path)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise


def build_workbench_bundle(
    cfg: AppConfig,
    *,
    n_per_engine: int = 100,
    min_mfe20: float = 10.0,
    strategy_version: str = "v2b",
    exit_rule: str = "E2",
    review_start: str = "20220701",
    review_end: str = "20251231",
    blackbox_start: str = "20260101",
    data_end_date: str = "20261124",
    seed: int = 42,
    output_dir: Path | None = None,
) -> dict[str, Any]:
    """端到端构建 2022~2025 人工审阅分层 JSON 包与严格隔离的 2026 黑盒回测 Parquet。

    关键参数：
    - ``n_per_engine``: A2 / B2 每个引擎抽样进入审阅工作台的卡片上限；
    - ``min_mfe20``: 审阅池最低 20 日最大潜能涨幅过滤阈值（默认 10%，聚焦高弹性标的供卖点/形态研判）；
    - ``strategy_version``: 策略版本（``v2b`` 在基础双引擎上叠加额外量价质量过滤）；
    - ``exit_rule``: 主出场仿真规则（``E2`` / ``U2`` / ``E4``）；
    - ``review_start`` / ``review_end``: 人工审阅样本起止日期；
    - ``blackbox_start`` / ``data_end_date``: 2026 锁定黑盒样本起止日期（严禁混入审阅卡片）；
    - ``seed``: 固定随机种子确保分层抽样可复现。
    """
    wb_dir = output_dir or (cfg.workspace_dir / "workbench")
    dataset_path = wb_dir / "datasets" / "dual_a2_b2_2022_2025.json"
    blackbox_path = wb_dir / "blackbox_2026.parquet"

    # 同时初始化历史读取器与事后读取器（架构约束：仅 eval_lab 允许此组合）
    pit = PointInTimeReader(cfg.raw_dir)
    out = OutcomeReader(cfg.raw_dir)
    mkt = CNAStockMarket()
    key_cols = ["code", "exchange"]

    # 阶段 1：筛选主板合规股票池并提取静态元信息（行业、名称及当前 ST 兜底标识）
    basic_pl = pit.load_stock_basic()
    eligible_syms: list[tuple[str, str]] = []
    meta_rows: list[dict[str, Any]] = []
    for row in basic_pl.to_dicts():
        code = str(row.get("code") or "").strip()
        exch = str(row.get("exchange") or "").strip().upper()
        sym = str(row.get("full_code") or (f"{code}.{exch}" if code and exch else ""))
        if sym and mkt.is_eligible_universe(sym, main_board_only=True):
            eligible_syms.append((code, exch))
            name = str(row.get("name") or sym)
            meta_rows.append(
                {
                    "code": code,
                    "exchange": exch,
                    "symbol_name": name,
                    "industry": str(row.get("industry") or "未知"),
                    "cur_name_st": "ST" in name.upper(),
                }
            )
    basic_meta_pl = pl.DataFrame(meta_rows)

    # 阶段 2：加载历史 ST 标志与中证 1000 指数（000852.SH）市场择时状态
    st_raw = out.load_optional_forward_table("hist_st_flags", start_date="20220101", end_date=data_end_date)
    if st_raw is not None and not st_raw.is_empty():
        st_df = st_raw.select(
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

    # 中证 1000（000852.SH）作为中小盘环境温度计：A2 要求站上 20 日均线，B2 要求 20 日超跌 <= -8%
    idx_df = (
        out.load_optional_forward_table("index_daily", start_date="20220101", end_date=data_end_date)
        .with_columns(pl.col("trade_date").cast(pl.Utf8).str.replace_all("-", "").str.slice(0, 8).alias("td"))
        .sort(["full_code", "td"])
    )
    sub852 = idx_df.filter((pl.col("code") == "000852") & (pl.col("exchange") == "SH"))
    tds852 = sub852["td"].to_list()
    cl852 = sub852["close"].to_numpy().astype(float)
    idx852_rows = []
    for i, td in enumerate(tds852):
        ma20 = float(np.mean(cl852[max(0, i - 19) : i + 1]))
        r20 = (cl852[i] / cl852[i - 20] - 1.0) * 100.0 if i >= 20 else 0.0
        idx852_rows.append({"trade_date": td, "idx852_up": bool(cl852[i] >= ma20), "idx852_r20": r20})
    idx852_pl = pl.DataFrame(idx852_rows)

    # 阶段 3：加载后复权日线、每日基本面、官方涨跌停、资金流与申万行业历史成分
    bars_pl = pit.load_bars_up_to(as_of_date=data_end_date, start_date="20220101", symbols=eligible_syms, adj="hfq")
    db_pl = pit.load_daily_basic_up_to(as_of_date=data_end_date, start_date="20220101").select(
        [
            pl.col("code"),
            pl.col("exchange"),
            pl.col("trade_date").cast(pl.Utf8).str.replace_all("-", "").str.slice(0, 8).alias("trade_date"),
            pl.col("turnover_rate").cast(pl.Float64),
            pl.col("circ_mv").cast(pl.Float64),
        ]
    )
    lim_pl = out.load_optional_forward_table("stk_limit", start_date="20220101", end_date=data_end_date).select(
        [
            pl.col("code"),
            pl.col("exchange"),
            pl.col("trade_date").cast(pl.Utf8).str.replace_all("-", "").str.slice(0, 8).alias("trade_date"),
            pl.col("up_limit").cast(pl.Float64),
            pl.col("down_limit").cast(pl.Float64),
        ]
    )

    mf_raw = out.load_optional_forward_table("moneyflow", start_date="20220101", end_date=data_end_date)
    if mf_raw is not None and not mf_raw.is_empty():
        # 主力净流入 = (大单+特大单买入) - (大单+特大单卖出)；双边总额除以 2 估算单边总成交额（万元）
        mf_pl = (
            mf_raw.select(
                [
                    pl.col("code"),
                    pl.col("exchange"),
                    pl.col("trade_date").cast(pl.Utf8).str.replace_all("-", "").str.slice(0, 8).alias("trade_date"),
                    pl.col("buy_sm_amount").cast(pl.Float64),
                    pl.col("sell_sm_amount").cast(pl.Float64),
                    pl.col("buy_md_amount").cast(pl.Float64),
                    pl.col("sell_md_amount").cast(pl.Float64),
                    pl.col("buy_lg_amount").cast(pl.Float64),
                    pl.col("sell_lg_amount").cast(pl.Float64),
                    pl.col("buy_elg_amount").cast(pl.Float64),
                    pl.col("sell_elg_amount").cast(pl.Float64),
                ]
            )
            .with_columns(
                [
                    (
                        pl.col("buy_sm_amount")
                        + pl.col("buy_md_amount")
                        + pl.col("buy_lg_amount")
                        + pl.col("buy_elg_amount")
                        + pl.col("sell_sm_amount")
                        + pl.col("sell_md_amount")
                        + pl.col("sell_lg_amount")
                        + pl.col("sell_elg_amount")
                    )
                    .truediv(2.0)
                    .alias("mf_turnover_wan"),
                    (
                        pl.col("buy_lg_amount")
                        + pl.col("buy_elg_amount")
                        - pl.col("sell_lg_amount")
                        - pl.col("sell_elg_amount")
                    ).alias("main_net_wan"),
                ]
            )
            .select(["code", "exchange", "trade_date", "main_net_wan", "mf_turnover_wan"])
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

    sw_raw = pit.load_sw_members_up_to(as_of_date=data_end_date)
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
    else:
        sw_m = pl.DataFrame(
            schema={"code": pl.Utf8, "exchange": pl.Utf8, "sw_code": pl.Utf8, "in_date": pl.Utf8, "out_date": pl.Utf8}
        )

    # 拼装多源宽表；历史 ST 缺失日期以当前名称是否含 ST 作为保守兜底
    df = (
        bars_pl.join(basic_meta_pl, on=key_cols, how="inner")
        .join(db_pl, on=[*key_cols, "trade_date"], how="left")
        .join(lim_pl, on=[*key_cols, "trade_date"], how="left")
        .join(st_df, on=[*key_cols, "trade_date"], how="left")
        .join(mf_pl, on=[*key_cols, "trade_date"], how="left")
        .join(idx852_pl, on="trade_date", how="left")
        .with_columns(pl.col("real_is_st").fill_null(pl.col("cur_name_st")))
        .sort(["full_code", "trade_date"])
    )

    # 阶段 4：Polars 向量化计算全量历史量价/波动/资金特征，以及仅用于离线事后评估的 T+1~T+20 前向列
    df = df.with_columns(
        [
            pl.col("close").cast(pl.Float64).alias("t_price"),
            pl.col("adj_close").ewm_mean(span=20, adjust=False).over(key_cols).alias("ema20"),
            pl.col("adj_close").rolling_mean(window_size=5).over(key_cols).alias("ma5"),
            pl.col("adj_close").rolling_mean(window_size=10).over(key_cols).alias("ma10"),
            pl.col("adj_close").rolling_mean(window_size=20).over(key_cols).alias("ma20"),
            pl.col("adj_close").rolling_mean(window_size=60).over(key_cols).alias("ma60"),
            pl.col("amount_yuan").rolling_mean(window_size=20).over(key_cols).alias("avg_amt_20"),
            pl.col("turnover_rate").rolling_mean(window_size=20).over(key_cols).alias("avg_tr_20d"),
            # 使用前一日截止的 20 日均量（shift(1)），避免把 T 日自身放量混入分母基准
            pl.col("vol").shift(1).rolling_mean(window_size=20).over(key_cols).alias("prev_vol_ma20"),
            (pl.col("adj_close") / pl.col("adj_close").shift(1).over(key_cols) - 1.0).mul(100.0).alias("t_pct_chg"),
            (pl.col("adj_close") / pl.col("adj_open") - 1.0).mul(100.0).alias("t_body_pct"),
            ((pl.col("adj_high") - pl.col("adj_low")) / pl.col("adj_close").shift(1).over(key_cols)).mul(100.0).alias("t_amp_pct"),
            ((pl.col("adj_high") - pl.col("adj_low")) / pl.col("adj_close").shift(1).over(key_cols) * 100.0)
            .rolling_mean(window_size=20)
            .over(key_cols)
            .alias("avg_amp_20d"),
            (pl.col("adj_close").shift(1).over(key_cols) / pl.col("adj_close").shift(4).over(key_cols) - 1.0).mul(100.0).alias("prev3_ret"),
            (pl.col("adj_close") / pl.col("adj_close").shift(5).over(key_cols) - 1.0).mul(100.0).alias("ret_5d_hist"),
            (pl.col("adj_close") / pl.col("adj_close").shift(20).over(key_cols) - 1.0).mul(100.0).alias("ret_20d"),
            (pl.col("adj_close") / pl.col("adj_close").shift(60).over(key_cols) - 1.0).mul(100.0).alias("ret_60d"),
            pl.col("adj_high").rolling_max(window_size=250).over(key_cols).alias("high_250d"),
            pl.col("adj_low").rolling_min(window_size=250).over(key_cols).alias("low_250d"),
            (pl.col("circ_mv") / 10000.0).alias("circ_mv_yi"),
            (
                pl.col("main_net_wan").rolling_sum(window_size=5).over(key_cols)
                / pl.col("mf_turnover_wan").rolling_sum(window_size=5).over(key_cols)
                * 100.0
            ).alias("main_net_5d_pct"),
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
            # 以下 shift(-k) 列仅用于离线回测评估（T+1 可买性、T+3 破 EMA20 及 T+2~T+20 最大可兑现涨幅 MFE20）
            pl.col("open").shift(-1).over(key_cols).alias("t1_raw_open"),
            pl.col("high").shift(-1).over(key_cols).alias("t1_raw_high"),
            pl.col("low").shift(-1).over(key_cols).alias("t1_raw_low"),
            pl.col("close").shift(-1).over(key_cols).alias("t1_raw_close"),
            pl.col("vol").shift(-1).over(key_cols).alias("t1_vol"),
            pl.col("up_limit").shift(-1).over(key_cols).alias("t1_up_limit"),
            pl.col("down_limit").shift(-1).over(key_cols).alias("t1_down_limit"),
            pl.col("adj_open").shift(-1).over(key_cols).alias("t1_adj_open"),
            pl.col("adj_close").shift(-3).over(key_cols).alias("t3_adj_close"),
            pl.col("adj_close").shift(-20).over(key_cols).alias("t20_adj_close"),
            # 严格遵守 T+1 锁仓：MFE20 只统计 T+2（shift(-2)）至 T+20（shift(-20)）可合法卖出的最高价
            pl.max_horizontal(*[pl.col("adj_high").shift(-k).over(key_cols) for k in range(2, 21)]).alias("sell_max_h20"),
        ]
    ).with_columns(
        [
            ((pl.col("adj_close") / pl.col("ema20") - 1.0) * 100.0).alias("ema20_dist_pct"),
            ((pl.col("adj_close") / pl.col("ma60") - 1.0) * 100.0).alias("ma60_dist_pct"),
            ((pl.col("ma60") / pl.col("ma60").shift(10).over(key_cols) - 1.0) * 100.0).alias("ma60_slope_10d"),
            ((pl.col("ema20") / pl.col("ma60") - 1.0) * 100.0).alias("ema20_vs_ma60_pct"),
            ((pl.col("t1_adj_open") / pl.col("adj_close") - 1.0) * 100.0).alias("open_gap_pct"),
            pl.when(pl.col("prev_vol_ma20") > 0)
            .then(pl.col("vol") / pl.col("prev_vol_ma20"))
            .otherwise(1.0)
            .alias("vol_ratio_ma20"),
            pl.when(pl.col("high_250d") > pl.col("low_250d"))
            .then((pl.col("adj_close") - pl.col("low_250d")) / (pl.col("high_250d") - pl.col("low_250d")))
            .otherwise(0.5)
            .alias("range_pos_250d"),
            (pl.col("t3_adj_close") < pl.col("ema20").shift(-3).over(key_cols)).alias("t3_below_ema20"),
            ((pl.col("t20_adj_close") / pl.col("t1_adj_open") - 1.0) * 100.0 - COST_PCT).alias("hold20_ret_pct"),
            ((pl.col("sell_max_h20") / pl.col("t1_adj_open") - 1.0) * 100.0 - COST_PCT).alias("mfe20_pct"),
            # T+1 可买性校验：排除停牌（vol<=0）、全天一字涨停（无开板）及一字跌停封死情形
            (
                (pl.col("t1_raw_open") > 0)
                & (pl.col("t1_vol") > 0)
                & ~(
                    (pl.col("t1_raw_high") <= pl.col("t1_raw_low"))
                    & (
                        pl.when(pl.col("t1_up_limit").is_not_null())
                        .then(pl.col("t1_raw_close") >= pl.col("t1_up_limit") - 0.01)
                        .otherwise(pl.col("t1_raw_close") >= pl.col("close") * 1.095)
                    )
                )
                & ~(
                    (pl.col("t1_raw_high") <= pl.col("t1_raw_low"))
                    & (
                        pl.when(pl.col("t1_down_limit").is_not_null())
                        .then(pl.col("t1_raw_close") <= pl.col("t1_down_limit") + 0.01)
                        .otherwise(pl.col("t1_raw_close") <= pl.col("close") * 0.905)
                    )
                )
            ).alias("t1_buyable"),
        ]
    )

    # 阶段 5：申万行业历史点位防穿越映射（in_date <= trade_date < out_date）与每日行业 5 日强度 RPS 计算
    if not sw_m.is_empty():
        sw_map_df = (
            df.select([*key_cols, "trade_date", "ret_5d_hist"])
            .join(sw_m, on=key_cols, how="left")
            .filter(
                pl.col("sw_code").is_not_null()
                & (pl.col("in_date") <= pl.col("trade_date"))
                & ((pl.col("out_date") == "") | (pl.col("trade_date") < pl.col("out_date")))
            )
            .sort([*key_cols, "trade_date", "in_date"])
            .unique(subset=[*key_cols, "trade_date"], keep="last")
        )
        # 按交易日横截面计算各申万行业的平均 5 日涨幅百分位排名（0~100）
        sw_ind_daily = (
            sw_map_df.group_by(["trade_date", "sw_code"])
            .agg(pl.col("ret_5d_hist").mean().alias("sw_ret_5d"))
            .with_columns(
                pl.when(pl.len().over("trade_date") > 1)
                .then((pl.col("sw_ret_5d").rank(method="min").over("trade_date") - 1.0) / (pl.len().over("trade_date") - 1.0) * 100.0)
                .otherwise(50.0)
                .alias("sw_rps")
            )
        )
        sw_stock_rps = sw_map_df.join(sw_ind_daily, on=["trade_date", "sw_code"], how="left").select([*key_cols, "trade_date", "sw_rps"])
        df = df.join(sw_stock_rps, on=[*key_cols, "trade_date"], how="left").with_columns(pl.col("sw_rps").fill_null(50.0))
    else:
        df = df.with_columns(pl.lit(50.0).alias("sw_rps"))

    # 阶段 6：S4 左侧超跌企稳阳线海选（20日超跌+深偏EMA20+缩量收阳+高位收盘），并施加 4 日冷却去重防止连续重复发信
    s4_raw = (
        (pl.col("ret_20d") <= -12.0)
        & (pl.col("ema20_dist_pct") <= -8.0)
        & (pl.col("turnover_rate") <= 4.0)
        & (pl.col("vol") <= 1.1 * pl.col("prev_vol_ma20"))
        & (pl.col("adj_close") > pl.col("adj_open"))
        & (pl.col("close_pos") >= 0.60)
    )
    df = df.with_columns(s4_raw.alias("s4_raw")).with_columns(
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

    # 基础硬闸门：剔除次新（<60 根 K 线）、历史 ST、微盘（流通市值 <20 亿）、低流动性（20日均成交 <5000 万）及不可买样本
    hard_gate = (
        (pl.col("bar_idx") >= 60)
        & (~pl.col("real_is_st"))
        & (pl.col("circ_mv") >= 200_000.0)
        & (pl.col("avg_amt_20") >= 50_000_000.0)
        & pl.col("t1_buyable")
        & pl.col("hold20_ret_pct").is_not_null()
        & pl.col("mfe20_pct").is_not_null()
        & (pl.col("trade_date") >= review_start)
    )
    base_clean = df.filter(hard_gate)

    # 关联历史信号快照中的 ema20_vol 候选池作为 A2 引擎的基础输入
    snap_files = sorted(glob.glob(str(cfg.artifacts_dir / "signals_snapshot/date=*/data.parquet")))
    snaps = pl.read_parquet(snap_files)
    outs = pl.read_parquet(cfg.artifacts_dir / "signal_outcomes.parquet")
    snap_joined = (
        join_snapshots_and_outcomes(snaps, outs)
        .rename({"symbol": "full_code", "signal_date": "trade_date"})
        .select(["full_code", "trade_date", "entry_source"])
    )
    ema_clean = base_clean.join(
        snap_joined.filter(pl.col("entry_source") == "ema20_vol"),
        on=["full_code", "trade_date"],
        how="inner",
    )

    # 阶段 7：构建双引擎过滤与白盒线性打分（A2 右侧低位温和点火 vs B2 左侧大盘超跌共振反抽）
    is_v2b = strategy_version.lower() == "v2b"

    # A2 引擎：要求中小盘偏多（000852 >= MA20）、中小市值低位横盘、温和换手且非追高放量，V2-B 叠加 >=4元 且涨幅>=1.2%
    a2_cond = (
        (pl.col("idx852_up") == True)  # noqa: E712
        & (pl.col("circ_mv_yi").is_between(20.0, 150.0))
        & (pl.col("range_pos_250d") <= 0.45)
        & (pl.col("ret_60d") <= 12.0)
        & (pl.col("ret_20d") <= 6.0)
        & (pl.col("turnover_rate").is_between(1.0, 3.8))
        & (pl.col("atr14_pct") <= 3.8)
        & (pl.col("open_gap_pct").is_between(-2.5, 2.0))
        & (pl.col("t_pct_chg") <= 5.0)
        & (pl.col("t_amp_pct") <= 6.0)
        & (pl.col("prev3_ret") > 0.0)
    )
    if is_v2b:
        a2_cond = a2_cond & (pl.col("t_price") >= 4.0) & (pl.col("t_pct_chg") >= 1.2)

    a2_df = ema_clean.filter(a2_cond).with_columns(
        [
            pl.lit("A2").alias("engine"),
            (
                -0.8 * pl.col("turnover_rate")
                - 4.0 * pl.col("range_pos_250d")
                - 0.05 * pl.col("ret_60d")
                - 0.01 * pl.col("circ_mv_yi")
                + 0.02 * pl.col("sw_rps")
            ).alias("score"),
        ]
    )

    # B2 引擎：要求大盘与个股深度共振超跌、具备足够弹性（ATR>=3.5%）且出现实体企稳阳线
    b2_cond = (
        (pl.col("idx852_r20") <= -8.0)
        & (pl.col("circ_mv_yi").is_between(20.0, 100.0))
        & (pl.col("ret_20d") <= -15.0)
        & (pl.col("ema20_dist_pct") <= -9.0)
        & (pl.col("atr14_pct") >= 3.5)
        & (pl.col("turnover_rate") <= 4.0)
        & (pl.col("main_net_5d_pct").fill_null(0.0) >= -6.0)
        & (pl.col("open_gap_pct").is_between(-3.0, 2.5))
        & (pl.col("t_body_pct") >= 1.8)
        & (pl.col("body_ratio") >= 0.40)
    )
    if is_v2b:
        b2_cond = b2_cond & (pl.col("avg_tr_20d") <= 6.5) & (pl.col("vol_ratio_ma20") >= 0.45)

    b2_df = (
        base_clean.filter(pl.col("is_s4"))
        .filter(b2_cond)
        .with_columns(
            [
                pl.lit("B2").alias("engine"),
                (
                    -0.3 * pl.col("ret_20d")
                    + 1.0 * pl.col("atr14_pct")
                    + 0.3 * pl.col("main_net_5d_pct").fill_null(0.0)
                    - 0.03 * pl.col("circ_mv_yi")
                ).alias("score"),
            ]
        )
    )

    # 阶段 8：按个股预构建 NumPy 行情数组索引，确保后续数千条信号窗口切片达到 O(1) 访问开销
    sym_bars: dict[str, dict[str, Any]] = {}
    bar_cols = [
        "full_code",
        "trade_date",
        "adj_open",
        "adj_high",
        "adj_low",
        "adj_close",
        "adj_factor",
        "vol",
        "amount_yuan",
        "turnover_rate",
        "ema20",
        "ma5",
        "ma10",
        "ma20",
    ]
    for sym_key, grp in df.select(bar_cols).partition_by("full_code", as_dict=True).items():
        s = sym_key[0] if isinstance(sym_key, tuple) else sym_key
        sym_bars[s] = {
            "tds": grp["trade_date"].to_list(),
            "ao": grp["adj_open"].to_numpy().astype(float),
            "ah": grp["adj_high"].to_numpy().astype(float),
            "al": grp["adj_low"].to_numpy().astype(float),
            "ac": grp["adj_close"].to_numpy().astype(float),
            "af": grp["adj_factor"].to_numpy().astype(float),
            "vol": grp["vol"].fill_null(0.0).to_numpy().astype(float),
            "amt": grp["amount_yuan"].fill_null(0.0).to_numpy().astype(float),
            "tr": grp["turnover_rate"].fill_null(0.0).to_numpy().astype(float),
            "ema20": grp["ema20"].to_numpy().astype(float),
            "ma5": grp["ma5"].to_numpy().astype(float),
            "ma10": grp["ma10"].to_numpy().astype(float),
            "ma20": grp["ma20"].to_numpy().astype(float),
        }

    feature_cols = list(FEATURE_META.keys())
    select_cols = [
        "engine",
        "code",
        "exchange",
        "full_code",
        "symbol_name",
        "industry",
        "trade_date",
        "score",
        "t3_below_ema20",
        "hold20_ret_pct",
        "mfe20_pct",
        *feature_cols,
    ]
    all_signals = pl.concat([a2_df.select(select_cols), b2_df.select(select_cols)])

    review_candidates: dict[str, list[dict[str, Any]]] = {"A2": [], "B2": []}
    blackbox_rows: list[dict[str, Any]] = []

    # 阶段 9：逐条仿真出场路径，并按时间边界严格分流至「2026 黑盒集」与「2022~2025 审阅候选池」
    for r in all_signals.to_dicts():
        sym = r["full_code"]
        sd = r["trade_date"]
        eng = r["engine"]
        sb = sym_bars.get(sym)
        if sb is None:
            continue
        tds = sb["tds"]
        # 通过二分查找定位严格晚于信号日 sd 的首个交易日下标 p1（即 T+1 建仓日）
        p1 = bisect_right(tds, sd)
        if p1 <= 0 or p1 + 20 > len(tds):
            continue
        ao, ah, al, ac = sb["ao"], sb["ah"], sb["al"], sb["ac"]
        if ao[p1] <= 0 or np.isnan(ao[p1]):
            continue

        p_end = min(len(tds), p1 + (50 if exit_rule.upper() == "U2" else 40))
        p_mfe40_end = min(len(tds), p1 + 40)
        entry_px = ao[p1]
        ma10_arr = sb["ma10"]
        # A2 右侧引擎启用 -8% 硬止损与 T+3 破 EMA20 淘汰；B2 左侧超跌引擎允许更大底部波动不设硬止损
        sim = simulate_exit(
            (ao[p1:p_end] / entry_px - 1.0) * 100.0,
            (ah[p1:p_end] / entry_px - 1.0) * 100.0,
            (al[p1:p_end] / entry_px - 1.0) * 100.0,
            (ac[p1:p_end] / entry_px - 1.0) * 100.0,
            (ma10_arr[p1:p_end] / entry_px - 1.0) * 100.0,
            rule=exit_rule,
            sl=-8.0 if eng == "A2" else None,
            t3_below_ema20_exit=(eng == "A2"),
            t3_below_ema20_flag=bool(r["t3_below_ema20"]),
        )
        clean_feats = {
            k: round(float(r[k]), 3) if r[k] is not None and not np.isnan(float(r[k])) else 0.0 for k in feature_cols
        }

        if sd >= blackbox_start:
            # 2026+ 信号仅写入黑盒表，严禁进入审阅抽样池，确保样本外验证零数据污染
            blackbox_rows.append(
                {
                    "engine": eng,
                    "code": r["code"],
                    "exchange": r["exchange"],
                    "full_code": sym,
                    "trade_date": sd,
                    "score": float(r["score"]),
                    "strategy_ret_pct": float(sim.net_ret_pct),
                    "e0_ret_pct": float(sim.e0_ret_pct),
                    "hold20_ret_pct": float(r["hold20_ret_pct"]),
                    "mfe20_pct": float(r["mfe20_pct"]),
                    "hold_days": int(sim.hold_days),
                    **clean_feats,
                }
            )
        elif review_start <= sd <= review_end:
            if float(r["mfe20_pct"]) < min_mfe20:
                continue
            mfe40_val = (
                float((np.max(ah[p1 + 1 : p_mfe40_end]) / entry_px - 1.0) * 100.0 - COST_PCT)
                if p1 + 1 < p_mfe40_end
                else float(r["mfe20_pct"])
            )
            review_candidates[eng].append(
                {
                    **r,
                    "sim": sim,
                    "p1": p1,
                    "mfe40_pct": mfe40_val,
                    "clean_feats": clean_feats,
                    "outcome_bucket": _bucket_outcome(sim.net_ret_pct),
                }
            )

    # 阶段 10：分引擎分层抽样并构造每张审阅卡片的局部动态前复权 K 线窗口
    rng = random.Random(seed)
    sampled_a2 = _stratified_sample(review_candidates["A2"], n_per_engine, rng)
    sampled_b2 = _stratified_sample(review_candidates["B2"], n_per_engine, rng)
    combined_sampled = sampled_a2 + sampled_b2
    rng.shuffle(combined_sampled)

    cards: list[dict[str, Any]] = []
    for item in combined_sampled:
        sym = item["full_code"]
        sd = item["trade_date"]
        eng = item["engine"]
        sim: ExitSimResult = item["sim"]
        sb = sym_bars[sym]
        p_t = item["p1"] - 1
        win_start = max(0, p_t - 60)
        win_end = min(len(sb["tds"]), p_t + 51)  # 约信号前 60 根 + 信号日 T + 信号后 50 根 K 线

        # 以局部审阅窗口末端的复权因子作为锚点做动态前复权（adj_price / end_adj_factor），
        # 既保证窗口内连续无除权跳空，又贴近当时历史真实股价量级且不受更远未来除权漂移影响
        end_af = sb["af"][win_end - 1]
        qfq_scale = 1.0 / end_af if end_af and not np.isnan(end_af) and end_af > 0 else 1.0

        # 额外附带窗口前最多 250 根动态前复权收盘价，供前端叠加长周期均线（如 MA60/MA250）及后端卖点重算
        pre_start = max(0, win_start - 250)
        pre_closes = [round(float(sb["ac"][idx] * qfq_scale), 2) for idx in range(pre_start, win_start)]

        bars_out: list[dict[str, Any]] = []
        for idx in range(win_start, win_end):
            bars_out.append(
                {
                    "time": _fmt_date(sb["tds"][idx]),
                    "open": round(float(sb["ao"][idx] * qfq_scale), 2),
                    "high": round(float(sb["ah"][idx] * qfq_scale), 2),
                    "low": round(float(sb["al"][idx] * qfq_scale), 2),
                    "close": round(float(sb["ac"][idx] * qfq_scale), 2),
                    "volume": round(float(sb["vol"][idx]), 2),
                    "amount_wan": round(float(sb["amt"][idx] / 10000.0), 1),
                    "turnover_rate": round(float(sb["tr"][idx]), 2),
                    "ema20": round(float(sb["ema20"][idx] * qfq_scale), 2) if not np.isnan(sb["ema20"][idx]) else None,
                    "ma5": round(float(sb["ma5"][idx] * qfq_scale), 2) if not np.isnan(sb["ma5"][idx]) else None,
                    "ma20": round(float(sb["ma20"][idx] * qfq_scale), 2) if not np.isnan(sb["ma20"][idx]) else None,
                }
            )

        t_index = p_t - win_start
        buy_index = t_index + 1
        buy_px_qfq = round(float(sb["ao"][p_t + 1] * qfq_scale), 2)

        raw_sell_idx = buy_index + sim.sell_offset
        sell_index = min(len(bars_out) - 1, max(buy_index, raw_sell_idx))
        sell_px_qfq = round(buy_px_qfq * (1.0 + sim.sell_price_rel / 100.0), 2)

        split_index: int | None = None
        split_px_qfq: float | None = None
        if sim.split_offset is not None and sim.split_price_rel is not None:
            cand_sp = buy_index + sim.split_offset
            if cand_sp < len(bars_out):
                split_index = cand_sp
                split_px_qfq = round(buy_px_qfq * (1.0 + sim.split_price_rel / 100.0), 2)

        cards.append(
            {
                "card_id": f"{eng}_{sd}_{sym.replace('.', '_')}",
                "engine": eng,
                "engine_label": "A2·右侧低位点火" if eng == "A2" else "B2·左侧超跌共振",
                "code": item["code"],
                "exchange": item["exchange"],
                "full_code": sym,
                "symbol_name": item["symbol_name"],
                "industry": item["industry"],
                "signal_date": _fmt_date(sd),
                "signal_date_raw": sd,
                "outcome_bucket": item["outcome_bucket"],
                "strategy_ret_pct": round(sim.net_ret_pct, 2),
                "e0_ret_pct": round(sim.e0_ret_pct, 2),
                "hold20_ret_pct": round(float(item["hold20_ret_pct"]), 2),
                "mfe20_pct": round(float(item["mfe20_pct"]), 2),
                "mfe40_pct": round(float(item["mfe40_pct"]), 2),
                "is_big_winner": bool(float(item["mfe20_pct"]) >= 20.0),
                "hold_days": int(sim.hold_days),
                "score": round(float(item["score"]), 3),
                "exit_reason": sim.exit_reason,
                "t_index": t_index,
                "buy_index": buy_index,
                "buy_price": buy_px_qfq,
                "split_sell_index": split_index,
                "split_sell_price": split_px_qfq,
                "sell_index": sell_index,
                "sell_price": sell_px_qfq,
                "pre_closes": pre_closes,
                "features": item["clean_feats"],
                "bars": bars_out,
            }
        )

    # 阶段 11：原子落盘审阅数据包 JSON 与 2026 黑盒回测 Parquet
    bundle = {
        "schema_version": 1,
        "dataset_id": "dual_a2_b2_2022_2025",
        "strategy_version": strategy_version,
        "exit_rule": exit_rule.upper(),
        "min_mfe20": min_mfe20,
        "review_window": [review_start, review_end],
        "blackbox_window": [blackbox_start, data_end_date],
        "feature_labels": FEATURE_META,
        "counts": {
            "total": len(cards),
            "A2": sum(1 for c in cards if c["engine"] == "A2"),
            "B2": sum(1 for c in cards if c["engine"] == "B2"),
            "pool_A2": len(review_candidates["A2"]),
            "pool_B2": len(review_candidates["B2"]),
            "blackbox_2026": len(blackbox_rows),
        },
        "cards": cards,
    }
    _atomic_write_json(dataset_path, bundle)

    wb_dir.mkdir(parents=True, exist_ok=True)
    bb_df = pl.DataFrame(blackbox_rows)
    bb_tmp = wb_dir / f".{blackbox_path.name}.tmp"
    bb_df.write_parquet(bb_tmp)
    os.replace(bb_tmp, blackbox_path)

    return {
        "dataset_path": str(dataset_path),
        "blackbox_path": str(blackbox_path),
        "counts": bundle["counts"],
    }
