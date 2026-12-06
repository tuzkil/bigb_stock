"""VPA + EMA20 大盘自适应月度选股与组合风控模块（VPAMonthlyScanner）。

所属层级：signal 核心月度策略层（威科夫供需量价 + EMA20 宏观三态切换）。
核心策略架构：
1. 大盘宏观三态判定（`_compute_macro_ema20_regime`）：
   - 以沪深 300 / 中证 500 / 中证 1000 等权日收益合成宽基指数（基点 1000），
     叠加沪深两市（上证+深证）成交额 20/60 日与 5/60 日量比，判定三种宏观环境：
     * `BULL`（放量多头）：指数站上 EMA20、EMA20 三日斜率为正、站上 EMA60 或 20 日涨 >=4%，且两市成交放大；
     * `RANGE_ABOVE_EMA20`（水上震荡）：非防御破位态且贴近/站于 EMA20 之上或斜率非负；
     * `BEAR_BELOW_EMA20`（水下破位）：空仓避险，等待月内放量站回右侧上车线再参与。
2. 双方案同屏输出与差异化选股引擎：
   - **方案乙 (`hybrid`，全天候主推)**：`BULL` 态 100% 满仓（8 只 × 12.5%，调用 `BULL_MIDCAP_EMA20`
     50~500 亿中盘右侧多头趋势引擎）；`RANGE_ABOVE_EMA20` 态 80% 仓位（8 只 × 10%，调用
     `RANGE_LOWPOS_SPRING` 25~160 亿 120 日低位缩量弹性弹簧引擎）；`BEAR_BELOW_EMA20` 态 0% 空仓避险；
   - **方案甲 (`bull-only`，纯右侧低回撤猎手)**：仅在 `BULL` 态 100% 满仓，其余月份 0% 空仓休息；
   - 空仓期仍输出 5 只水下抗跌站上 EMA20 观察池；开仓期额外生成 3 只顺延替补股，
     并按单行业最多 2 只（`max_per_industry=2`）执行行业分散约束。
3. 因果防泄漏与低内存设计：
   - 严格通过 `PointInTimeReader` 仅读取 `<= T` 数据，历史股票名通过 `load_namechange_up_to`
     仅检查 `start_date <= as_of_td` 而不窥探未来 `end_date`；
   - 分块扫描后复权 K 线、按需裁剪 60/20 日尾窗基本面与资金流，并将后复权均线除以当日 `adj_factor`
     动态还原为当日现价口径前复权参考位（`qfq_ema10 / qfq_ema20 / qfq_ma20`），用于实盘精确挂单与止损。
"""

from __future__ import annotations

import gc
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from typing import Any

import pandas as pd
import polars as pl

from bigb_stock.core.pit_reader import MoneyflowTier, PointInTimeReader
from bigb_stock.markets import CNAStockMarket


@dataclass(frozen=True, slots=True)
class VPAMonthlyParams:
    """经过 2022.07~2026.11 全周期（含 2025/2026 样本外）验证的 EMA20+量价月度策略参数。

    支持双模式同屏输出：
    - 方案乙 (HYBRID，默认主推)：
      * BULL (大盘 EMA20 放量多头)：100% 仓位（8只×12.5%），调用 50~500亿中盘 EMA20 右侧趋势引擎；
      * RANGE_ABOVE_EMA20 (大盘 EMA20 水上震荡)：80% 仓位（8只×10%），调用 25~160亿低位缩量弹性弹簧引擎；
      * BEAR_BELOW_EMA20 (大盘 EMA20 水下破位)：0% 空仓避险（仅输出观察池与右侧上车触发点）。
    - 方案甲 (BULL_ONLY，纯右侧低回撤猎手)：
      * 仅在 BULL 态 100% 满仓 50~500亿中盘 EMA20 右侧趋势；其余所有月份 100% 空仓休息。
    """

    # 公共与行业分散参数
    min_mature_days: int = 180
    min_bars: int = 60
    max_per_industry: int = 2
    max_open_gap_pct: float = 6.0
    backup_count: int = 3

    # 大盘 EMA20 三态阈值
    bull_r20_min: float = 0.04
    bull_amt_r20_60_min: float = 1.00
    bull_amt_r5_60_min: float = 1.25
    range_above_ema20_tol: float = 0.995
    gate_cut_ema20_ratio: float = 0.985
    gate_cut_slope_max: float = -0.002
    gate_add_ema20_ratio: float = 1.005
    gate_add_vol_ratio: float = 1.20

    # 牛市引擎（50~500亿去微盘偏见 + EMA20 右侧多头主升）
    bull_min_mv_yi: float = 50.0
    bull_max_mv_yi: float = 500.0
    bull_fallback_max_mv_yi: float = 800.0
    bull_min_amt20_yuan: float = 60_000_000.0
    bull_min_trf20: float = 1.8
    bull_max_trf20: float = 14.0
    bull_min_ud60: float = 1.10
    bull_rel_ema20_min: float = -0.05
    bull_rel_ema20_max: float = 0.10

    # 水上震荡引擎（25~160亿 120日低位缩量弹性弹簧）
    range_min_mv_yi: float = 25.0
    range_max_mv_yi: float = 160.0
    range_fallback_max_mv_yi: float = 220.0
    range_min_amt20_yuan: float = 40_000_000.0
    range_max_pos120: float = 0.30
    range_min_amp60: float = 0.024
    range_max_amp60: float = 0.055
    range_min_trf60: float = 1.6
    range_max_trf20: float = 5.5
    range_max_trf_5_60: float = 0.88


def build_vpa_stock_exit_plan(
    *,
    engine_type: str,
    board: str,
    ref_price: float,
    qfq_ema10: float,
    qfq_ema20: float,
    qfq_ma20: float,
) -> dict[str, Any]:
    """根据入选引擎（BULL_MIDCAP vs RANGE_SPRING）与板块（主板 10cm vs 创业板 20cm）生成精确止盈止损计划。

    设计差异说明：
    - 创业板（20cm）日内波动率约为沪深主板（10cm）的 1.3~1.5 倍，因此止损与移动止盈激活/回撤阈值同步放宽；
    - 牛市趋势引擎（`BULL_MIDCAP_EMA20`）叠加宏观共振止损与 EMA10 冲高锁利；
    - 震荡弹簧引擎（`RANGE_LOWPOS_SPRING`）为防系统性急跌错杀，设置“大盘平稳且持仓满 6 天后才触发放量破位”的防踩踏独立止损。

    Args:
        engine_type: 选股引擎标识（"BULL_MIDCAP_EMA20" 或 "RANGE_LOWPOS_SPRING"）。
        board: 所属板块名称（"创业板" 或 "主板"）。
        ref_price: 信号日 T 未复权收盘参考价。
        qfq_ema10: 折算至 T 日现价口径的 10 日指数均线。
        qfq_ema20: 折算至 T 日现价口径的 20 日指数均线。
        qfq_ma20: 折算至 T 日现价口径的 20 日简单均线。

    Returns:
        包含竞价可买区间、止损参考价/结构线/规则说明、分档止盈参数与可读文案的字典。
    """
    is_20cm = board == "创业板"
    is_bull_eng = engine_type == "BULL_MIDCAP_EMA20"

    # 板块自适应止盈阈值：创业板波动更大，适度抬高激活线并放宽移动止盈回撤容忍度
    tp_trail_act_pct = 35.0 if is_20cm else 28.0
    tp_trail_dd_pct = 15.0 if is_20cm else 12.0
    tp_ema10_act_pct = 28.0 if is_20cm else 22.0

    # 按引擎类型构建差异化止损规则与结构防线（EMA20*0.98 vs MA20*0.97）
    if is_bull_eng:
        sl_pct = -11.0 if is_20cm else -9.0
        sl_ref_px = round(ref_price * (1.0 + sl_pct / 100.0), 2)
        sl_line_px = round(qfq_ema20 * 0.98, 2)
        sl_rule = (
            f"宏观共振止损：大盘跌破EMA20*0.985且斜率转负时，若个股收盘<={sl_ref_px:.2f}元({sl_pct:+.0f}%)且跌破EMA20*0.98(现约{sl_line_px:.2f}元)，次日开盘止损；"
            f"另大盘连续2日破EMA20*0.985触发组合级砍仓至20%。"
        )
    else:
        sl_pct = -16.0 if is_20cm else -13.0
        sl_ref_px = round(ref_price * (1.0 + sl_pct / 100.0), 2)
        sl_line_px = round(qfq_ma20 * 0.97, 2)
        sl_rule = (
            f"防踩踏独立止损：系统性急跌(中证1000月跌<-3%)不恐慌割肉；大盘平稳期持仓满6天后，若放量(换手>=1.3倍20日均)跌破{sl_ref_px:.2f}元({sl_pct:+.0f}%)且相对中证1000超跌同幅并破MA20*0.97(现约{sl_line_px:.2f}元)，次日开盘止损。"
        )

    tp_ema_px = round(ref_price * (1.0 + tp_ema10_act_pct / 100.0), 2)
    tp_trail_px = round(ref_price * (1.0 + tp_trail_act_pct / 100.0), 2)
    tp_floor_px = round(ref_price * 1.12, 2)

    return {
        "board": board,
        "entry_gap_limit_pct": [-6.0, 6.0],
        "entry_price_band": [round(ref_price * 0.94, 2), round(ref_price * 1.06, 2)],
        "sl_pct": sl_pct,
        "sl_ref_price": sl_ref_px,
        "sl_struct_line_price": sl_line_px,
        "sl_rule_desc": sl_rule,
        "tp_ema10_activate_pct": tp_ema10_act_pct if is_bull_eng else None,
        "tp_ema10_activate_price": tp_ema_px if is_bull_eng else None,
        "tp_trail_activate_pct": tp_trail_act_pct,
        "tp_trail_activate_price": tp_trail_px,
        "tp_trail_drawdown_pct": tp_trail_dd_pct,
        "tp_floor_lock_pct": 12.0,
        "tp_floor_lock_price": tp_floor_px,
        "tp_climax_activate_pct": 30.0 if is_bull_eng else 35.0,
        "tp_rule_desc": (
            (
                f"①冲高>={tp_ema_px:.2f}元(+{tp_ema10_act_pct:.0f}%)后若收阴跌破EMA10*0.985(现约{qfq_ema10*0.985:.2f}元)且浮盈>=+8%次日锁利；"
                if is_bull_eng
                else ""
            )
            + f"②摸>={tp_trail_px:.2f}元(+{tp_trail_act_pct:.0f}%)激活移动止盈(峰值回撤-{tp_trail_dd_pct:.0f}%，保底{tp_floor_px:.2f}元/+12%)；"
            f"③天量(>=3倍20日均换手且>=14%)收大阴(<-5%)或长上影次日锁利；未触发则月末收盘换仓。"
        ),
    }


# Step 3 扫描 daily_kline 时的最小列裁剪（含 adj_factor 以便把后复权均线动态还原为当日现价口径）
_VPA_BAR_COLS: tuple[str, ...] = (
    "code",
    "exchange",
    "full_code",
    "trade_date",
    "close",
    "vol",
    "amount_yuan",
    "adj_factor",
    "adj_high",
    "adj_low",
    "adj_close",
)

# 宏观体检所需 5 大基准指数：上证/深证用于统计两市成交额，沪深300/中证500/中证1000用于等权合成宽基走势
_VPA_MACRO_INDEX_SYMS: tuple[tuple[str, str], ...] = (
    ("000001", "SH"),
    ("399001", "SZ"),
    ("000300", "SH"),
    ("000905", "SH"),
    ("000852", "SH"),
)


class VPAMonthlyScanner:
    """严格 <= T 的纯量价（EMA20 + 威科夫供需）月度持仓生成器。"""

    def __init__(
        self,
        reader: PointInTimeReader,
        params: VPAMonthlyParams | None = None,
        *,
        moneyflow_tier: MoneyflowTier = "pro",
        symbol_chunk_size: int = 1200,
    ) -> None:
        """初始化 VPA+EMA20 月度策略扫描器。

        Args:
            reader: 严格因果数据湖读取器（PointInTimeReader）。
            params: 月度策略参数配置；为 None 时采用验证过的 VPAMonthlyParams 默认值。
            moneyflow_tier: 资金流数据档位（"pro" / "free" / "auto"）。
            symbol_chunk_size: Step 3 分块扫描 K 线的单批标的数（默认 1200 控制 NAS 内存峰值）。
        """
        self.reader = reader
        self.params = params or VPAMonthlyParams()
        self.moneyflow_tier: MoneyflowTier = moneyflow_tier
        self.symbol_chunk_size = max(0, int(symbol_chunk_size))
        self._market = CNAStockMarket()

    def scan_date(
        self,
        trade_date: str,
        *,
        mode: str = "hybrid",
        moneyflow_tier: MoneyflowTier | None = None,
    ) -> dict[str, Any]:
        """在指定交易日 T 收盘后生成月度组合、双模式状态、替补池与逐票止盈止损计划。

        Args:
            trade_date: 请求扫描的日期（支持 YYYYMMDD 或 YYYY-MM-DD；若非交易日自动对齐至之前最近交易日）。
            mode: 执行模式，"hybrid"（方案乙全天候主推）或 "bull-only"（方案甲纯牛市猎手）。
            moneyflow_tier: 可选覆盖资金流档位。

        Returns:
            含宏观体检、双方案状态判定、正式持仓 `picks`、顺延替补 `backups`、
            空仓观察池 `watchlist` 与参数快照的结构化结果字典。

        Raises:
            ValueError: 当 `mode` 不是 "hybrid" 或 "bull-only" 时抛出。
        """
        mode_norm = mode.lower().strip()
        if mode_norm not in {"hybrid", "bull-only"}:
            raise ValueError(f"Unsupported mode: {mode!r}; expected 'hybrid' or 'bull-only'")

        eff_tier: MoneyflowTier = moneyflow_tier or self.moneyflow_tier
        td = trade_date.replace("-", "")[:8]
        td_dt = datetime.strptime(td, "%Y%m%d").date()
        # 向前多回溯 340 自然日，确保 120 根交易日区间（pos120）与 EMA60 充分收敛
        start_clean = (td_dt - timedelta(days=340)).strftime("%Y%m%d")

        # 1. 先做大盘宏观 EMA20 + 成交额体检，同时取得数据中实际对齐的最近交易日 actual_td
        regime_info = self._compute_macro_ema20_regime(td, start_clean)
        actual_td = regime_info["trade_date"]

        # 2. 加载股票基础元数据 + 严格时点历史名称（仅纳入主板与创业板，过滤科创板/北交所及未满 180 天次新）
        basic_pl = self.reader.load_stock_basic(
            columns=["code", "exchange", "full_code", "name", "industry", "list_date"]
        )
        nc_map = self._load_pit_names(actual_td)

        elig_syms: list[tuple[str, str]] = []
        ind_map: dict[str, str] = {}
        name_map: dict[str, str] = {}
        board_map: dict[str, str] = {}
        mature_map: dict[str, str] = {}
        st_name_syms: set[str] = set()

        for r in basic_pl.to_dicts():
            code = str(r.get("code") or "").strip()
            exch = str(r.get("exchange") or "").strip().upper()
            sym = str(r.get("full_code") or (f"{code}.{exch}" if code and exch else ""))
            if not sym:
                continue
            try:
                b = self._market.classify_board(sym)
            except Exception:
                continue
            if b in {"main_board", "main", "chinext"}:
                elig_syms.append((code, exch))
                ind_map[sym] = str(r.get("industry") or "未知")
                pit_nm = nc_map.get(sym) or str(r.get("name") or sym)
                name_map[sym] = pit_nm
                board_map[sym] = "创业板" if b == "chinext" else "主板"
                ld = str(r.get("list_date") or "19900101").replace("-", "")[:8]
                try:
                    md = (datetime.strptime(ld, "%Y%m%d") + timedelta(days=self.params.min_mature_days)).strftime("%Y%m%d")
                except Exception:
                    md = "19900701"
                mature_map[sym] = md
                if "ST" in pit_nm.upper():
                    st_name_syms.add(sym)
        del basic_pl, nc_map

        # 3. 计算全市场合格标的在 actual_td 当日的量价、换手与资金流截面宽表
        snap_df = self._compute_stock_snapshot(
            actual_td,
            start_clean,
            elig_syms,
            mature_map,
            st_name_syms,
            moneyflow_tier=eff_tier,
        )

        macro_state = regime_info["macro_state"]
        bull_only_triggered = macro_state == "BULL"

        # 4. 依据宏观三态与运行模式路由选股引擎及目标总仓位/单票权重
        if macro_state == "BULL":
            target_pos_pct = 100.0
            n_target = 8
            slot_weight_pct = 12.5
            active_engine = "BULL_MIDCAP_EMA20"
            cand_df, pool_tier = self._rank_bull_midcap(snap_df)
        elif macro_state == "RANGE_ABOVE_EMA20" and mode_norm == "hybrid":
            target_pos_pct = 80.0
            n_target = 8
            slot_weight_pct = 10.0
            active_engine = "RANGE_LOWPOS_SPRING"
            cand_df, pool_tier = self._rank_range_spring(snap_df)
        else:
            target_pos_pct = 0.0
            n_target = 0
            slot_weight_pct = 0.0
            active_engine = "CASH_DEFENSIVE"
            # 空仓避险期不输出买入仓位，但仍筛选水下抗跌且站上 EMA20 的中盘观察池供盘面跟踪
            cand_df, pool_tier = self._rank_bull_midcap(snap_df, watchlist_mode=True)

        # 5. 按行业分散上限（单行业 <= 2 只）顺序截取正式持仓 + 替补池（或空仓观察池）
        n_fetch = (n_target + self.params.backup_count) if n_target > 0 else 5
        diversified = self._pick_diversified(cand_df, ind_map=ind_map, count=n_fetch)

        primary_rows = diversified[:n_target] if n_target > 0 else []
        backup_rows = diversified[n_target : n_target + self.params.backup_count] if n_target > 0 else []
        watchlist_rows = diversified[:5] if n_target == 0 else []

        def _format_pick(row: dict[str, Any], rank_idx: int, role: str) -> dict[str, Any]:
            """将候选行转换为前端/报告友好的持仓条目，并把后复权均线换算为当日现价口径。"""
            code = str(row["code"])
            exchange = str(row["exchange"])
            sym = str(row["full_code"])
            board = board_map.get(sym, "主板")
            # 动态因果前复权换算：后复权均线 / 当日复权因子 = 以当日收盘价为基准的等比前复权均线价
            adj_f = float(row["adj_factor"]) if row["adj_factor"] and row["adj_factor"] > 0 else 1.0
            raw_close = float(row["close"])
            qfq_ema10 = float(row["ema10"]) / adj_f
            qfq_ema20 = float(row["ema20"]) / adj_f
            qfq_ma20 = float(row["ma20"]) / adj_f
            eng_for_plan = "RANGE_LOWPOS_SPRING" if active_engine == "RANGE_LOWPOS_SPRING" else "BULL_MIDCAP_EMA20"
            exit_plan = build_vpa_stock_exit_plan(
                engine_type=eng_for_plan,
                board=board,
                ref_price=raw_close,
                qfq_ema10=qfq_ema10,
                qfq_ema20=qfq_ema20,
                qfq_ma20=qfq_ma20,
            )
            return {
                "rank": rank_idx,
                "role": role,
                "code": code,
                "exchange": exchange,
                "full_code": sym,
                "name": name_map.get(sym, sym),
                "board": board,
                "industry": ind_map.get(sym, "未知"),
                "slot_weight_pct": slot_weight_pct if role == "PRIMARY" else 0.0,
                "close": round(raw_close, 2),
                "qfq_ema10": round(qfq_ema10, 2),
                "qfq_ema20": round(qfq_ema20, 2),
                "mv_yi": round(float(row["mv_yi"]), 1),
                "score": round(float(row["score"]), 4),
                "pos120": round(float(row["pos120"]), 3),
                "ema20_dist_pct": round(float(row["ema20_dist"]) * 100.0, 2),
                "ema20_slope_3d_pct": round(float(row["ema20_slope"]) * 100.0, 2),
                "trf20_pct": round(float(row["trf20"]), 2),
                "trf_5_60": round(float(row["trf_5_60"]), 2),
                "ud_60": round(float(row["ud_60"]), 2),
                "mf10_pct": round(float(row["mf10"]) * 100.0, 2),
                "exit_plan": exit_plan,
            }

        picks_out = [_format_pick(r, i + 1, "PRIMARY") for i, r in enumerate(primary_rows)]
        backups_out = [_format_pick(r, n_target + i + 1, "BACKUP") for i, r in enumerate(backup_rows)]
        watchlist_out = [_format_pick(r, i + 1, "WATCHLIST") for i, r in enumerate(watchlist_rows)]

        return {
            "requested_date": td,
            "signal_date": actual_td,
            "mode": mode_norm,
            "macro_regime": regime_info,
            "dual_mode_status": {
                "plan_A_bull_only": {
                    "triggered": bull_only_triggered,
                    "target_pos_pct": 100.0 if bull_only_triggered else 0.0,
                    "action": "100%满仓进攻（8只×12.5% 中盘EMA20趋势）" if bull_only_triggered else "0%空仓休息（未满足EMA20放量牛市）",
                },
                "plan_B_hybrid": {
                    "state": macro_state,
                    "target_pos_pct": 100.0 if macro_state == "BULL" else (80.0 if macro_state == "RANGE_ABOVE_EMA20" else 0.0),
                    "action": (
                        "100%满仓进攻（8只×12.5% 中盘EMA20趋势）"
                        if macro_state == "BULL"
                        else (
                            "80%仓位潜伏（8只×10% 低位缩量弹簧）"
                            if macro_state == "RANGE_ABOVE_EMA20"
                            else "0%空仓避险（大盘在EMA20水下，等右侧放量站回EMA20*1.005再进场）"
                        )
                    ),
                },
            },
            "active_execution": {
                "active_engine": active_engine,
                "pool_tier": pool_tier,
                "target_pos_pct": target_pos_pct,
                "slot_count": n_target,
                "slot_weight_pct": slot_weight_pct,
                "cand_pool_size": len(cand_df),
            },
            "picks": picks_out,
            "backups": backups_out,
            "watchlist": watchlist_out,
            "params": asdict(self.params),
        }

    def _load_pit_names(self, as_of_td: str) -> dict[str, str]:
        """严格因果还原截至 `as_of_td` 的历史股票简称映射，消除 ST 戴帽/摘帽未来函数。

        仅过滤 `start_date <= as_of_td` 并按生效日升序覆盖取最新名称，
        绝不查看 `end_date`（因为未来更名结束日期在 T 日尚未发生）。
        """
        nc_pl = self.reader.load_namechange_up_to(as_of_td)
        if nc_pl is None or nc_pl.is_empty() or "start_date" not in nc_pl.columns:
            return {}
        # 严格因果：仅取 start_date <= as_of_td 的最新生效名称，不读取未来 end_date
        sub = (
            nc_pl.with_columns(
                pl.col("start_date").cast(pl.Utf8).str.replace_all("-", "").str.slice(0, 8).alias("sd")
            )
            .filter(pl.col("sd") <= as_of_td)
            .sort(["full_code", "sd"])
        )
        out: dict[str, str] = {}
        for r in sub.to_dicts():
            fc = str(r.get("full_code") or "")
            if fc and r.get("name"):
                out[fc] = str(r["name"])
        return out

    def _compute_macro_ema20_regime(self, td: str, start_clean: str) -> dict[str, Any]:
        """计算大盘宽基等权合成指数的 EMA20/EMA60 趋势与两市量能比，输出宏观三态与月内风控线。

        合成与判定逻辑：
        1. 将沪深 300、中证 500、中证 1000 日收益率等权平均并累乘至 1000 基点，
           消除单一权重股（如银行/白酒）失真，均衡反映大中小盘整体水温；
        2. 汇总上证综指 + 深证成指成交额（自动兼容千元 `amount` 与元 `amount_yuan` 字段）折算亿元；
        3. 三态切换：
           - `BULL`：站上 EMA20 + EMA20 三日斜率为正 + (站上 EMA60 或 20 日涨 >= 4%) + (20/60 或 5/60 量比达标)；
           - `RANGE_ABOVE_EMA20`：未触发深度防御态，且价格不低于 `EMA20 * 0.995` 或 EMA20 斜率 >= 0；
           - `BEAR_BELOW_EMA20`：其余破位弱市一律切入水下防御。

        Args:
            td: 清洗后的请求截止日期（YYYYMMDD）。
            start_clean: 历史指数回溯起始日（YYYYMMDD）。

        Returns:
            包含对齐交易日、宏观三态、合成指数/均线比值、两市成交量比及月内破位砍仓/放量上车阈值的字典。

        Raises:
            RuntimeError: 当截至 `td` 缺少 `index_daily` 指数数据时抛出。
        """
        idx_pl = self.reader.load_optional_table_up_to(
            "index_daily",
            as_of_date=td,
            start_date=start_clean,
            symbols=_VPA_MACRO_INDEX_SYMS,
        )
        if idx_pl is None or idx_pl.is_empty():
            raise RuntimeError(f"index_daily not available up to {td}")
        idx_pd = (
            idx_pl.with_columns(pl.col("trade_date").cast(pl.Utf8).str.replace_all("-", "").str.slice(0, 8).alias("td"))
            .sort(["full_code", "td"])
            .to_pandas()
        )
        piv_c = idx_pd.pivot(index="td", columns="full_code", values="close").sort_index()
        # 兼容 Tushare 千元单位(amount / 1e5 = 亿元)与归一化元单位(amount_yuan / 1e8 = 亿元)
        if "amount" in idx_pd.columns:
            piv_a = idx_pd.pivot(index="td", columns="full_code", values="amount").sort_index()
            mkt_amt = (piv_a["000001.SH"] + piv_a["399001.SZ"]) / 1e5  # 亿元 (amount in k-yuan)
        else:
            piv_a = idx_pd.pivot(index="td", columns="full_code", values="amount_yuan").sort_index()
            mkt_amt = (piv_a["000001.SH"] + piv_a["399001.SZ"]) / 1e8  # 亿元
        # 三大宽基（沪深300/中证500/中证1000）日收益率等权累乘合成市场温度指数
        comp = (1.0 + piv_c[["000300.SH", "000905.SH", "000852.SH"]].pct_change().mean(axis=1).fillna(0.0)).cumprod() * 1000.0

        im = pd.DataFrame({"comp": comp, "amt_yi": mkt_amt})
        im["ema20"] = im["comp"].ewm(span=20, adjust=False).mean()
        im["ema60"] = im["comp"].ewm(span=60, adjust=False).mean()
        im["ema20_slope"] = im["ema20"] / im["ema20"].shift(3) - 1.0
        im["r20"] = im["comp"] / im["comp"].shift(20) - 1.0
        im["amt20"] = im["amt_yi"].rolling(20).mean()
        im["amt60"] = im["amt_yi"].rolling(60).mean()
        im["amt5"] = im["amt_yi"].rolling(5).mean()
        im["amt_r20_60"] = im["amt20"] / im["amt60"]
        im["amt_r5_60"] = im["amt5"] / im["amt60"]

        r = im.iloc[-1]
        actual_td = str(im.index[-1])
        p = self.params

        is_bull = bool(
            (r["comp"] >= r["ema20"])
            and (r["ema20_slope"] > 0.0)
            and (r["comp"] >= r["ema60"] or r["r20"] >= p.bull_r20_min)
            and (r["amt_r20_60"] >= p.bull_amt_r20_60_min or r["amt_r5_60"] >= p.bull_amt_r5_60_min)
        )
        is_defensive = bool(
            (not is_bull)
            and (r["comp"] < r["ema20"])
            and (r["ema20_slope"] < 0.0)
            and (r["comp"] < r["ema60"] * 0.97 or r["amt_r20_60"] < 0.95)
        )
        if is_bull:
            macro_state = "BULL"
        elif not is_defensive and (r["comp"] >= r["ema20"] * p.range_above_ema20_tol or r["ema20_slope"] >= 0.0):
            macro_state = "RANGE_ABOVE_EMA20"
        else:
            macro_state = "BEAR_BELOW_EMA20"

        return {
            "trade_date": actual_td,
            "macro_state": macro_state,
            "comp_close": round(float(r["comp"]), 2),
            "comp_ema20": round(float(r["ema20"]), 2),
            "comp_ema60": round(float(r["ema60"]), 2),
            "comp_vs_ema20_ratio": round(float(r["comp"] / r["ema20"]), 4),
            "comp_vs_ema60_ratio": round(float(r["comp"] / r["ema60"]), 4),
            "ema20_slope_3d_pct": round(float(r["ema20_slope"] * 100.0), 2),
            "r20_pct": round(float(r["r20"] * 100.0), 2),
            "mkt_amt_today_yi": round(float(r["amt_yi"]), 0),
            "mkt_amt20_yi": round(float(r["amt20"]), 0),
            "amt_r20_60": round(float(r["amt_r20_60"]), 2),
            "amt_r5_60": round(float(r["amt_r5_60"]), 2),
            "intramonth_gate_cut_level": round(float(r["ema20"] * p.gate_cut_ema20_ratio), 2),
            "intramonth_gate_add_level": round(float(r["ema20"] * p.gate_add_ema20_ratio), 2),
            "intramonth_gate_add_amt_yi": round(float(r["amt20"] * p.gate_add_vol_ratio), 0),
        }

    def _compute_stock_snapshot(
        self,
        actual_td: str,
        start_clean: str,
        elig_syms: list[tuple[str, str]],
        mature_map: dict[str, str],
        st_name_syms: set[str],
        *,
        moneyflow_tier: MoneyflowTier | None = None,
    ) -> pd.DataFrame:
        """分 6 步低内存构建 `actual_td` 单日全市场 VPA 量价、换手收缩与主力资金流截面宽表。

        核心威科夫量价特征说明：
        - `ud_20` / `ud_60`：近 20/60 日上涨日成交额之和 / 下跌日成交额之和（阳阴量比，衡量主力吸筹 vs 派发）；
        - `pos120`：近 120 日高低区间内的价格相对分位（低位弹簧引擎要求 <= 0.30）；
        - `amp_vcp`：近 10 日平均振幅 / 近 60 日平均振幅（VCP 波动率收缩比，越小代表筹码越收敛）；
        - `trf_5_20` / `trf_5_60`：近 5 日均换手 / 近 20、60 日均换手（缩量蓄势程度）；
        - `mf10` / `mf20`：近 10/20 日主力净流入累计额 / 同期总成交额占比。
        """
        empty_cols = [
            "code",
            "exchange",
            "full_code",
            "trade_date",
            "close",
            "vol",
            "amount_yuan",
            "adj_factor",
            "adj_close",
            "bar_idx",
            "ma20",
            "ema10",
            "ema20",
            "ema60",
            "amp60",
            "amt20",
            "trf20",
            "trf60",
            "trf_5_20",
            "trf_5_60",
            "ud_20",
            "ud_60",
            "pos120",
            "amp_vcp",
            "ema20_dist",
            "ema20_slope",
            "circ_mv",
            "total_mv",
            "mv_yi",
            "mf10",
            "mf20",
        ]
        if not elig_syms:
            return pd.DataFrame(columns=empty_cols)

        eff_tier: MoneyflowTier = moneyflow_tier or self.moneyflow_tier
        key_cols = ["code", "exchange"]

        # Step 1: 预先按上市满 min_mature_days 过滤，减少无效行情扫描
        mat_syms = [
            (c, ex)
            for c, ex in elig_syms
            if actual_td >= mature_map.get(f"{c}.{ex}", "19900701")
        ]
        if not mat_syms:
            return pd.DataFrame(columns=empty_cols)

        # Step 2: 仅加载 actual_td 单日 hist_st_flags，预先剔除 ST 标的
        st_raw = self.reader.load_optional_table_up_to(
            "hist_st_flags",
            as_of_date=actual_td,
            start_date=actual_td,
            symbols=mat_syms,
            columns=["code", "exchange", "trade_date", "is_st"],
        )
        st_map: dict[tuple[str, str], bool] = {}
        if st_raw is not None and not st_raw.is_empty():
            for row in st_raw.select(["code", "exchange", "is_st"]).to_dicts():
                if row.get("is_st") is not None:
                    st_map[(str(row["code"]), str(row["exchange"]))] = bool(row["is_st"])
        del st_raw

        clean_syms = [
            (c, ex)
            for c, ex in mat_syms
            if not st_map.get((c, ex), f"{c}.{ex}" in st_name_syms)
        ]
        if not clean_syms:
            return pd.DataFrame(columns=empty_cols)

        # Step 3: 分块扫描 daily_kline 计算全部纯量价特征，仅保留当日快照与 60/20 bar 尾窗键
        chunk_sz = self.symbol_chunk_size if self.symbol_chunk_size > 0 else len(clean_syms)
        today_bar_parts: list[pl.DataFrame] = []
        bar_keys_60_parts: list[pl.DataFrame] = []
        bar_keys_20_parts: list[pl.DataFrame] = []

        for offset in range(0, len(clean_syms), chunk_sz):
            chunk_syms = clean_syms[offset : offset + chunk_sz]
            bars = self.reader.load_bars_up_to(
                as_of_date=actual_td,
                start_date=start_clean,
                symbols=chunk_syms,
                adj="hfq",
                columns=_VPA_BAR_COLS,
            )
            if bars.is_empty():
                del bars
                continue

            has_active_td = ((pl.col("trade_date") == actual_td) & (pl.col("vol") > 0)).any().over(key_cols)
            bars = bars.filter(has_active_td).sort(["code", "exchange", "trade_date"])
            if bars.is_empty():
                del bars
                continue

            bars = (
                bars.with_columns(
                    [
                        (pl.col("adj_close") / pl.col("adj_close").shift(1).over(key_cols) - 1.0).alias("ret1"),
                        ((pl.col("adj_high") - pl.col("adj_low")) / (pl.col("adj_close").shift(1).over(key_cols) + 1e-9)).alias("amp1"),
                        pl.cum_count("trade_date").over(key_cols).alias("bar_idx"),
                    ]
                )
                .with_columns(
                    [
                        pl.when(pl.col("ret1") > 0).then(pl.col("amount_yuan")).otherwise(0.0).alias("up_amt"),
                        pl.when(pl.col("ret1") < 0).then(pl.col("amount_yuan")).otherwise(0.0).alias("dn_amt"),
                    ]
                )
                .with_columns(
                    [
                        pl.col("adj_close").rolling_mean(20, min_samples=15).over(key_cols).alias("ma20"),
                        pl.col("adj_close").ewm_mean(span=10, adjust=False, min_samples=8).over(key_cols).alias("ema10"),
                        pl.col("adj_close").ewm_mean(span=20, adjust=False, min_samples=15).over(key_cols).alias("ema20"),
                        pl.col("adj_close").ewm_mean(span=60, adjust=False, min_samples=45).over(key_cols).alias("ema60"),
                        pl.col("adj_high").rolling_max(120, min_samples=60).over(key_cols).alias("hh120"),
                        pl.col("adj_low").rolling_min(120, min_samples=60).over(key_cols).alias("ll120"),
                        pl.col("amp1").rolling_mean(10, min_samples=8).over(key_cols).alias("amp10"),
                        pl.col("amp1").rolling_mean(60, min_samples=45).over(key_cols).alias("amp60"),
                        pl.col("amount_yuan").rolling_mean(20, min_samples=15).over(key_cols).alias("amt20"),
                        pl.col("amount_yuan").rolling_sum(10, min_samples=5).over(key_cols).alias("amt_sum10"),
                        pl.col("amount_yuan").rolling_sum(20, min_samples=10).over(key_cols).alias("amt_sum20"),
                        pl.col("up_amt").rolling_sum(20, min_samples=15).over(key_cols).alias("up20"),
                        pl.col("dn_amt").rolling_sum(20, min_samples=15).over(key_cols).alias("dn20"),
                        pl.col("up_amt").rolling_sum(60, min_samples=45).over(key_cols).alias("up60"),
                        pl.col("dn_amt").rolling_sum(60, min_samples=45).over(key_cols).alias("dn60"),
                    ]
                )
                .with_columns(
                    [
                        ((pl.col("adj_close") - pl.col("ll120")) / (pl.col("hh120") - pl.col("ll120") + 1e-9)).alias("pos120"),
                        (pl.col("up20") / (pl.col("dn20") + 1.0)).alias("ud_20"),
                        (pl.col("up60") / (pl.col("dn60") + 1.0)).alias("ud_60"),
                        (pl.col("amp10") / (pl.col("amp60") + 1e-9)).alias("amp_vcp"),
                        (pl.col("adj_close") / (pl.col("ema20") + 1e-9) - 1.0).alias("ema20_dist"),
                        (pl.col("ema20") / (pl.col("ema20").shift(3).over(key_cols) + 1e-9) - 1.0).alias("ema20_slope"),
                    ]
                )
            )

            td_part = bars.filter(
                (pl.col("trade_date") == actual_td)
                & (pl.col("bar_idx") >= self.params.min_bars)
                & (pl.col("vol") > 0)
            ).select(
                [
                    "code",
                    "exchange",
                    "full_code",
                    "trade_date",
                    "close",
                    "vol",
                    "amount_yuan",
                    "adj_factor",
                    "adj_close",
                    "bar_idx",
                    "ma20",
                    "ema10",
                    "ema20",
                    "ema60",
                    "amp60",
                    "amt20",
                    "amt_sum10",
                    "amt_sum20",
                    "pos120",
                    "ud_20",
                    "ud_60",
                    "amp_vcp",
                    "ema20_dist",
                    "ema20_slope",
                ]
            )
            if not td_part.is_empty():
                today_bar_parts.append(td_part)
                surviving = td_part.select(key_cols).unique()
                bars_surv = bars.join(surviving, on=key_cols, how="semi")
                tail_pos = pl.len().over(key_cols) - 1 - pl.int_range(0, pl.len()).over(key_cols)
                bar_keys_60_parts.append(bars_surv.filter(tail_pos < 60).select([*key_cols, "trade_date"]))
                bar_keys_20_parts.append(bars_surv.filter(tail_pos < 20).select([*key_cols, "trade_date"]))
                del bars_surv, surviving
            del td_part, bars
            gc.collect()

        if not today_bar_parts:
            return pd.DataFrame(columns=empty_cols)

        bars_today = pl.concat(today_bar_parts, how="vertical")
        bar_keys_60 = pl.concat(bar_keys_60_parts, how="vertical")
        bar_keys_20 = pl.concat(bar_keys_20_parts, how="vertical")
        del today_bar_parts, bar_keys_60_parts, bar_keys_20_parts

        active_syms = list(bars_today.select(key_cols).unique().iter_rows())

        # Step 4: 单独加载 daily_basic（仅 60 bar 尾窗 + 活跃标的 + 7 列裁剪）
        min_db_date = str(bar_keys_60["trade_date"].min())
        db_raw = self.reader.load_daily_basic_up_to(
            as_of_date=actual_td,
            start_date=min_db_date,
            symbols=active_syms,
            columns=["code", "exchange", "trade_date", "turnover_rate_f", "turnover_rate", "circ_mv", "total_mv"],
        )
        if db_raw is not None and not db_raw.is_empty():
            db = db_raw.select(
                [
                    pl.col("code"),
                    pl.col("exchange"),
                    pl.col("trade_date").cast(pl.Utf8).str.replace_all("-", "").str.slice(0, 8).alias("trade_date"),
                    pl.col("turnover_rate_f").cast(pl.Float64),
                    pl.col("turnover_rate").cast(pl.Float64),
                    pl.col("circ_mv").cast(pl.Float64),
                    pl.col("total_mv").cast(pl.Float64),
                ]
            )
        else:
            db = pl.DataFrame(
                schema={
                    "code": pl.Utf8,
                    "exchange": pl.Utf8,
                    "trade_date": pl.Utf8,
                    "turnover_rate_f": pl.Float64,
                    "turnover_rate": pl.Float64,
                    "circ_mv": pl.Float64,
                    "total_mv": pl.Float64,
                }
            )
        del db_raw

        db_today = (
            bar_keys_60.join(db, on=[*key_cols, "trade_date"], how="left")
            .sort([*key_cols, "trade_date"])
            .with_columns(pl.coalesce([pl.col("turnover_rate_f"), pl.col("turnover_rate")]).alias("trf"))
            .with_columns(
                [
                    pl.col("trf").rolling_mean(5, min_samples=4).over(key_cols).alias("trf5"),
                    pl.col("trf").rolling_mean(20, min_samples=15).over(key_cols).alias("trf20"),
                    pl.col("trf").rolling_mean(60, min_samples=45).over(key_cols).alias("trf60"),
                ]
            )
            .with_columns(
                [
                    (pl.col("trf5") / (pl.col("trf20") + 1e-6)).alias("trf_5_20"),
                    (pl.col("trf5") / (pl.col("trf60") + 1e-6)).alias("trf_5_60"),
                    (pl.col("circ_mv") / 1e4).alias("mv_yi"),
                ]
            )
            .filter(pl.col("trade_date") == actual_td)
            .select([*key_cols, "trade_date", "trf20", "trf60", "trf_5_20", "trf_5_60", "circ_mv", "total_mv", "mv_yi"])
        )
        del db, bar_keys_60
        gc.collect()

        # Step 5: 单独加载双源资金流（仅 20 bar 尾窗 + 活跃标的 + 4 列裁剪，pro->moneyflow / free->moneyflow_em）
        min_mf_date = str(bar_keys_20["trade_date"].min())
        mf_raw = self.reader.load_moneyflow_up_to(
            as_of_date=actual_td,
            start_date=min_mf_date,
            symbols=active_syms,
            tier=eff_tier,
            columns=["code", "exchange", "trade_date", "main_net_wan"],
        )
        if mf_raw is not None and not mf_raw.is_empty():
            mf_df = mf_raw.select(
                [
                    pl.col("code"),
                    pl.col("exchange"),
                    pl.col("trade_date").cast(pl.Utf8).str.replace_all("-", "").str.slice(0, 8).alias("trade_date"),
                    pl.col("main_net_wan").cast(pl.Float64),
                ]
            )
        else:
            mf_df = pl.DataFrame(
                schema={"code": pl.Utf8, "exchange": pl.Utf8, "trade_date": pl.Utf8, "main_net_wan": pl.Float64}
            )
        del mf_raw

        mf_today = (
            bar_keys_20.join(mf_df, on=[*key_cols, "trade_date"], how="left")
            .sort([*key_cols, "trade_date"])
            .with_columns(
                [
                    pl.col("main_net_wan").fill_null(0.0).rolling_sum(10, min_samples=5).over(key_cols).alias("main_net_sum10"),
                    pl.col("main_net_wan").fill_null(0.0).rolling_sum(20, min_samples=10).over(key_cols).alias("main_net_sum20"),
                ]
            )
            .filter(pl.col("trade_date") == actual_td)
            .select([*key_cols, "trade_date", "main_net_sum10", "main_net_sum20"])
        )
        del mf_df, bar_keys_20
        gc.collect()

        # Step 6: 合并单日极小宽表并严格按 full_code 排序以保持同分排序 100% 确定性
        snap_pl = (
            bars_today.join(db_today, on=[*key_cols, "trade_date"], how="left")
            .join(mf_today, on=[*key_cols, "trade_date"], how="left")
            .with_columns(
                [
                    (pl.col("main_net_sum10") * 1e4 / (pl.col("amt_sum10") + 1.0)).alias("mf10"),
                    (pl.col("main_net_sum20") * 1e4 / (pl.col("amt_sum20") + 1.0)).alias("mf20"),
                ]
            )
            .drop(["amt_sum10", "amt_sum20", "main_net_sum10", "main_net_sum20"])
            .sort("full_code")
        )
        del bars_today, db_today, mf_today
        return snap_pl.to_pandas()

    def _rank_bull_midcap(self, snap: pd.DataFrame, watchlist_mode: bool = False) -> tuple[pd.DataFrame, str]:
        """牛市引擎：筛选并排序 50~500 亿中盘 EMA20 右侧多头主升标的（支持水下防御观察池模式）。

        选股逻辑与降级策略：
        - 基准底池：流通/总市值均 >= 50 亿（彻底去微盘化）且 20 日均成交额 >= 6000 万元；
        - 相对乖离 `rel_e20`：剔除相对市场中位数过热（> +10%）或过弱（< -5%）的极端偏离标的；
        - 三档自动降级：若核心池不足 20 只依次放宽至 800 亿趋势池乃至全量中盘底池，避免极端月度空池；
        - 5 因子百分位打分：30% 60日阳阴量比(`ud_60`) + 25% EMA20斜率 + 20% 20日换手活跃度
          + 15% 近期缩量蓄势(`1 - trf_5_20`分位，奖励主升前短暂缩量整固) + 10% 20日主力资金流入(`mf20`)。

        Args:
            snap: `actual_td` 全市场单日特征宽表。
            watchlist_mode: 为 True 时切换为水下防御观察池模式（筛选 120 日低位且逆势站上 EMA20 标的）。

        Returns:
            二元组 `(按综合分降序排列的候选 DataFrame, 命中的分档池名称)`。
        """
        p = self.params
        min_mv_w = p.bull_min_mv_yi * 1e4
        sub = snap[
            (snap["circ_mv"] >= min_mv_w)
            & (snap["total_mv"] >= min_mv_w)
            & (snap["amt20"] >= p.bull_min_amt20_yuan)
        ].copy()
        if sub.empty:
            return sub, "无合格标的"
        # 计算相对当日中盘股中位数的 EMA20 乖离度，防止全市场普涨时误杀正常趋势股
        sub["rel_e20"] = sub["ema20_dist"] - sub["ema20_dist"].median()

        if not watchlist_mode:
            cand = sub[
                (sub["adj_close"] >= sub["ema60"])
                & (sub["ema20"] >= sub["ema60"] * 0.99)
                & (sub["ema20_slope"] > 0.0)
                & (sub["adj_close"] >= sub["ema20"] * 0.97)
                & (sub["trf20"] >= p.bull_min_trf20)
                & (sub["trf20"] <= p.bull_max_trf20)
                & (sub["ud_60"] >= p.bull_min_ud60)
                & (sub["rel_e20"] >= p.bull_rel_ema20_min)
                & (sub["rel_e20"] <= p.bull_rel_ema20_max)
                & (sub["mv_yi"] <= p.bull_max_mv_yi)
            ].copy()
            tier = "核心中盘EMA20多头池"
            if len(cand) < 20:
                cand = sub[
                    (sub["adj_close"] >= sub["ema60"])
                    & (sub["ema20_slope"] >= -0.002)
                    & (sub["trf20"] >= 1.2)
                    & (sub["mv_yi"] <= p.bull_fallback_max_mv_yi)
                ].copy()
                tier = "放宽一档中盘趋势池"
            if len(cand) < 20:
                cand = sub.copy()
                tier = "全量中盘底池"
        else:
            # 熊市/防御期观察池：锁定 120 日相对低位且已提前走平/站上 EMA20 的逆势抗跌中盘股
            cand = sub[
                (sub["pos120"] <= 0.40)
                & (sub["adj_close"] >= sub["ema20"] * 0.99)
                & (sub["ema20_slope"] >= -0.002)
                & (sub["mv_yi"] <= p.bull_max_mv_yi)
            ].copy()
            tier = "水下抗跌站上EMA20观察池"
            if len(cand) < 10:
                cand = sub.sort_values("ema20_dist", ascending=False).head(30).copy()

        cand["score"] = (
            cand["ud_60"].rank(pct=True) * 0.30
            + cand["ema20_slope"].rank(pct=True) * 0.25
            + cand["trf20"].rank(pct=True) * 0.20
            + (1.0 - cand["trf_5_20"].rank(pct=True)) * 0.15
            + cand["mf20"].rank(pct=True) * 0.10
        )
        return cand.sort_values("score", ascending=False), tier

    def _rank_range_spring(self, snap: pd.DataFrame) -> tuple[pd.DataFrame, str]:
        """水上震荡引擎：筛选并排序 25~160 亿 120 日低位缩量弹性弹簧标的（威科夫 Spring 结构）。

        选股逻辑与打分结构：
        - 硬过滤：市值 25~160 亿、20 日均额 >= 4000 万、120 日分位 <= 0.30（处于阶段底部箱体）、
          60 日振幅介于 2.4%~5.5%（具备弹性但不失控）、60 日换手有历史股性但近 5 日显著缩量（`trf_5_60 <= 0.88`）；
        - 同样具备三档降级保护（核心弹簧池 -> 放宽一档 220 亿池 -> 全量合格底池）；
        - 5 因子百分位打分：30% 更低 120 日位置 + 25% 更极致 5/60 缩量 + 20% 更轻盈市值
          + 15% 更紧致 VCP 波动收敛(`amp_vcp`) + 10% 近 10 日主力资金吸筹(`mf10`)。

        Args:
            snap: `actual_td` 全市场单日特征宽表。

        Returns:
            二元组 `(按综合分降序排列的候选 DataFrame, 命中的分档池名称)`。
        """
        p = self.params
        min_mv_w = p.range_min_mv_yi * 1e4
        sub = snap[
            (snap["circ_mv"] >= min_mv_w)
            & (snap["total_mv"] >= min_mv_w)
            & (snap["amt20"] >= p.range_min_amt20_yuan)
        ].copy()
        if sub.empty:
            return sub, "无合格标的"

        cand = sub[
            (sub["pos120"] <= p.range_max_pos120)
            & (sub["amp60"] >= p.range_min_amp60)
            & (sub["amp60"] <= p.range_max_amp60)
            & (sub["trf60"] >= p.range_min_trf60)
            & (sub["trf20"] <= p.range_max_trf20)
            & (sub["trf_5_60"] <= p.range_max_trf_5_60)
            & (sub["mv_yi"] <= p.range_max_mv_yi)
        ].copy()
        tier = "核心低位缩量弹簧池"
        if len(cand) < 20:
            cand = sub[
                (sub["pos120"] <= 0.38)
                & (sub["amp60"] >= 0.020)
                & (sub["trf20"] <= 6.5)
                & (sub["mv_yi"] <= p.range_fallback_max_mv_yi)
            ].copy()
            tier = "放宽一档低位弹簧池"
        if len(cand) < 20:
            cand = sub.copy()
            tier = "全量合格底池"

        cand["score"] = (
            (1.0 - cand["pos120"].rank(pct=True)) * 0.30
            + (1.0 - cand["trf_5_60"].rank(pct=True)) * 0.25
            + (1.0 - cand["mv_yi"].rank(pct=True)) * 0.20
            + (1.0 - cand["amp_vcp"].rank(pct=True)) * 0.15
            + cand["mf10"].rank(pct=True) * 0.10
        )
        return cand.sort_values("score", ascending=False), tier

    def _pick_diversified(self, cand_sorted: pd.DataFrame, ind_map: dict[str, str], count: int) -> list[dict[str, Any]]:
        """在保持得分降序的前提下执行单行业上限约束（默认每行业最多 2 只），防范行业单一风险暴露。"""
        if cand_sorted.empty or count <= 0:
            return []
        picked: list[dict[str, Any]] = []
        ind_cnt: dict[str, int] = {}
        for _, row in cand_sorted.iterrows():
            sym = str(row["full_code"])
            ind = ind_map.get(sym, "未知")
            if ind_cnt.get(ind, 0) >= self.params.max_per_industry:
                continue
            picked.append(row.to_dict())
            ind_cnt[ind] = ind_cnt.get(ind, 0) + 1
            if len(picked) >= count:
                break
        return picked


def format_vpa_monthly_report(res: dict[str, Any]) -> str:
    """将 VPAMonthlyScanner 结果格式化为清晰易读的终端/Markdown 卡片报告。

    报告按固定区块组织：大盘 EMA20 量价体检 -> 方案甲/方案乙双方案状态判定 ->
    本期正式持仓清单（含竞价可买区间与逐票止盈止损说明）-> 顺延替补池或水下观察池。

    Args:
        res: `VPAMonthlyScanner.scan_date()` 返回的完整结果字典。

    Returns:
        可直接打印到终端或推送至消息通道的多行文本报告。
    """
    m = res["macro_regime"]
    dm = res["dual_mode_status"]
    ex = res["active_execution"]

    lines = [
        "============================================================",
        f"  VPA+EMA20 大盘自适应月度选股报告 | 信号日: {res['signal_date']} (模式: {res['mode'].upper()})",
        "============================================================",
        "[大盘 EMA20 量价体检]",
        f"  合成指数: {m['comp_close']:.2f} | EMA20: {m['comp_ema20']:.2f} (比值 {m['comp_vs_ema20_ratio']:.3f}, 3日斜率 {m['ema20_slope_3d_pct']:+.2f}%) | EMA60比值: {m['comp_vs_ema60_ratio']:.3f}",
        f"  两市成交: 当日 {m['mkt_amt_today_yi']:.0f}亿 / 20日均 {m['mkt_amt20_yi']:.0f}亿 | 20/60量比={m['amt_r20_60']:.2f} | 5/60量比={m['amt_r5_60']:.2f}",
        f"  月内风控阈值: 破位砍仓线 < {m['intramonth_gate_cut_level']:.2f} (连续2日) | 水下右侧上车线 >= {m['intramonth_gate_add_level']:.2f} 且成交 >= {m['intramonth_gate_add_amt_yi']:.0f}亿",
        "",
        "[双方案同屏状态判定]",
        f"  ★ 方案甲 (BullOnly 纯牛市猎手): {'【已触发!】' if dm['plan_A_bull_only']['triggered'] else '【未触发】'} -> {dm['plan_A_bull_only']['action']}",
        f"  ★ 方案乙 (Hybrid 全天候主推)  : 【{dm['plan_B_hybrid']['state']}】 -> {dm['plan_B_hybrid']['action']}",
        "",
    ]

    if ex["slot_count"] > 0 and res["picks"]:
        lines.append(
            f"[本期正式持仓清单] 引擎={ex['active_engine']} ({ex['pool_tier']}) | 总仓位={ex['target_pos_pct']:.0f}% ({ex['slot_count']}只 × {ex['slot_weight_pct']:.1f}%)"
        )
        lines.append("-" * 60)
        for p in res["picks"]:
            ep = p["exit_plan"]
            lines.append(
                f"  #{p['rank']} {p['full_code']} {p['name']} ({p['board']}/{p['industry']}, {p['mv_yi']}亿) | 现价={p['close']:.2f} | 仓位={p['slot_weight_pct']:.1f}%"
            )
            lines.append(
                f"     量价: EMA10={p['qfq_ema10']:.2f} EMA20={p['qfq_ema20']:.2f} (偏离{p['ema20_dist_pct']:+.1f}%, 斜率{p['ema20_slope_3d_pct']:+.2f}%) | "
                f"120日分位={p['pos120']:.2f} | 20日换手={p['trf20_pct']:.2f}% | 5/60缩量比={p['trf_5_60']:.2f} | 60日阳阴量={p['ud_60']:.2f}"
            )
            lines.append(
                f"     买点: 次日09:25竞价非涨跌停且在 [{ep['entry_price_band'][0]:.2f}, {ep['entry_price_band'][1]:.2f}] 元(±6%)内开盘买入，超限顺延替补"
            )
            lines.append(f"     止损: {ep['sl_rule_desc']}")
            lines.append(f"     止盈: {ep['tp_rule_desc']}")
        if res["backups"]:
            lines.append("")
            lines.append("[顺延替补池 (前排若次日竞价高开>6%或停牌则按序递补)]")
            for bp in res["backups"]:
                ep = bp["exit_plan"]
                lines.append(
                    f"  替补#{bp['rank']} {bp['full_code']} {bp['name']} ({bp['board']}/{bp['industry']}, {bp['mv_yi']}亿) | "
                    f"现价={bp['close']:.2f} | 竞价可买带=[{ep['entry_price_band'][0]:.2f}, {ep['entry_price_band'][1]:.2f}] | 止损参考={ep['sl_ref_price']:.2f} | 移动止盈激活={ep['tp_trail_activate_price']:.2f}"
                )
    else:
        lines.append("[本期正式持仓清单] 建议总仓位 = 0% 空仓避险（不生成买入指令）")
        if res["watchlist"]:
            lines.append("")
            lines.append("[水下逆势站上EMA20观察备选池 (仅供盯盘，严禁大盘未站回EMA20前抢跑)]")
            for wp in res["watchlist"]:
                lines.append(
                    f"  观察#{wp['rank']} {wp['full_code']} {wp['name']} ({wp['board']}/{wp['industry']}, {wp['mv_yi']}亿) | "
                    f"现价={wp['close']:.2f} | EMA20={wp['qfq_ema20']:.2f} (斜率{wp['ema20_slope_3d_pct']:+.2f}%) | 120日分位={wp['pos120']:.2f} | 60日阳阴量={wp['ud_60']:.2f}"
                )

    return "\n".join(lines)
