"""Walk-Forward 样本外按季滚动验证模块。

所属层级：``eval_lab`` 离线事后评测层。
核心职责：
- 将历史信号快照与事后收益记录按自然季度切分，采用扩展窗口（Expanding Window）方式逐季训练与样本外测试；
- 统一在相同测试集上横向对比全量海选池基线（``baseline_all``）与各排序路线插件（白盒规则、打分卡、LightGBM 等）；
- 在训练季与测试季边界强制实施 **Purge 隔离窗**，剔除未来持仓周期跨越至测试季起点的边界训练样本，
  防止前向标签（如 20 日收益）向训练集倒灌未来行情信息。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from statistics import mean, median
from typing import Any

from bigb_stock.core.calendar import TradingCalendar
from bigb_stock.core.contracts import SignalSnapshot
from bigb_stock.ranker.base import RankerPlugin


@dataclass(frozen=True, slots=True)
class MethodBenchmark:
    """单条排序路线在样本外滚动测试集上的综合表现汇总（不可变值对象）。

    字段说明：
    - ``method_name``: 评测路线名称（如 ``baseline_all`` 或 ``ranker.name``）；
    - ``n_opportunities``: 样本外累计入选信号总数；
    - ``n_buyable``: 其中 T+1 实际可买且收益标签完整的有效笔数；
    - ``win_rate_pct``: 有效笔数中的正收益胜率（%）；
    - ``top20_hit_rate_pct``: 命中当期横截面 Top 20% 大涨组的比例（%）；
    - ``mean_return_pct`` / ``median_return_pct``: 有效笔数的算术均值与中位数收益（%）；
    - ``worst_drawdown_pct``: 有效笔数中出现的最大单笔持仓期回撤（%，负值）；
    - ``horizon``: 评测持仓周期标识（如 ``5d`` / ``20d``）。
    """

    method_name: str
    n_opportunities: int
    n_buyable: int
    win_rate_pct: float
    top20_hit_rate_pct: float
    mean_return_pct: float
    median_return_pct: float
    worst_drawdown_pct: float
    horizon: str = "20d"


def _quarter_of(date_str: str) -> str:
    """将日期字符串（``YYYYMMDD`` 或 ``YYYY-MM-DD``）映射为自然季度标签（如 ``2025Q1``）。"""
    s = date_str.replace("-", "")
    y = int(s[:4])
    m = int(s[4:6])
    q = (m - 1) // 3 + 1
    return f"{y}Q{q}"


def compute_purge_cutoff(
    test_start_date: str,
    purge_trading_days: int,
    calendar: TradingCalendar | None = None,
) -> str:
    """计算训练集信号日期的 Purge 隔离截止日，确保训练样本未来持仓窗严格早于测试季起点。

    防泄漏机制：
    - 若某训练样本的持仓标签需要观察未来 ``H`` 个交易日（含 T+1 建仓日共 ``H + 1`` 个交易日），
      只有当 ``signal_date <= purge_cutoff`` 时，其完整标签窗口才不会踏入测试季；
    - 优先使用真实 ``TradingCalendar`` 精确回退；无日历时按 ``1.5x 自然日 + 5 天`` 保守估算，宁多扣不漏扣。
    """
    ts_clean = test_start_date.replace("-", "")[:8]
    if purge_trading_days <= 0:
        return ts_clean
    if calendar is not None:
        # 额外回退 1 个交易日用于覆盖 T+1 建仓偏移，保证 T+1+H 仍严格早于 test_start_date
        cutoff = calendar.offset_trading_day(ts_clean, -(purge_trading_days + 1))
        if cutoff is not None:
            return cutoff
    # 无交易日历时按 ~1.5x 自然日 + 缓冲估算（20 交易日约 35 自然日，5 交易日约 12 自然日）
    dt = datetime.strptime(ts_clean, "%Y%m%d").date()
    return (dt - timedelta(days=int(purge_trading_days * 1.5) + 5)).strftime("%Y%m%d")


def evaluate_rankers_walkforward(
    joined_rows: list[dict[str, Any]],
    rankers: list[RankerPlugin],
    return_col: str | None = None,
    top_k_per_day: int = 5,
    min_train_quarters: int = 2,
    horizon: str | None = None,
    calendar: TradingCalendar | None = None,
    purge_trading_days: int | None = None,
) -> list[MethodBenchmark]:
    """按季度时间滚动样本外评测（Baseline vs 白盒 vs 打分卡 vs LightGBM）。

    防泄露约束：
    - 动态适配 5d / 20d 周期列（ret_*, is_top20_*, max_drawdown_*）；
    - 强制应用 Purge 隔离窗：仅保留 signal_date <= purge_cutoff 的训练样本，防止跨季标签跨界。

    执行流程：
    1. 将全部信号按自然季归桶，前 ``min_train_quarters`` 季作为初始训练冷启动窗口，其余季度进入样本外测试；
    2. 先统计全量测试季海选池作为 ``baseline_all`` 对照基准；
    3. 对每个待测 ``RankerPlugin``，在每个测试季开始前仅用经过 Purge 清洗的历史季样本执行 ``fit``，
       再按交易日逐日截面排序截取前 ``top_k_per_day`` 只股票，汇总全测试季样本外绩效。
    """
    # 依据入参动态解析收益、大涨标签、最大回撤列名及默认 Purge 隔离天数
    resolved_horizon = horizon or (return_col.removeprefix("ret_") if return_col and return_col.startswith("ret_") else "20d")
    resolved_ret_col = return_col or f"ret_{resolved_horizon}"
    resolved_target_col = f"is_top20_{resolved_horizon}"
    resolved_dd_col = f"max_drawdown_{resolved_horizon}"
    default_purge = 5 if resolved_horizon == "5d" else 20
    purge_days = default_purge if purge_trading_days is None else purge_trading_days

    by_quarter: dict[str, list[dict[str, Any]]] = {}
    for row in joined_rows:
        sd = str(row["signal_date"]).replace("-", "")
        by_quarter.setdefault(_quarter_of(sd), []).append(row)

    quarters = sorted(by_quarter.keys())
    # 若总季度数不足以留出初始训练窗口，则退化为在全部季度上评估（兼容短区间单测）
    if len(quarters) <= min_train_quarters:
        test_quarters = quarters
    else:
        test_quarters = quarters[min_train_quarters:]

    def _summarize(name: str, selected: list[dict[str, Any]]) -> MethodBenchmark:
        """汇总某路线在测试集上选中记录的样本外收益、胜率、命中率与最差回撤指标。"""
        buyable = [r for r in selected if r.get("t1_buyable") is True and r.get(resolved_ret_col) is not None]
        if not buyable:
            return MethodBenchmark(name, len(selected), 0, 0.0, 0.0, 0.0, 0.0, 0.0, horizon=resolved_horizon)
        rets = [float(r[resolved_ret_col]) for r in buyable]
        wins = sum(1 for v in rets if v > 0)
        hits = sum(1 for r in buyable if r.get(resolved_target_col) is True)
        dds = [float(r.get(resolved_dd_col) or 0.0) for r in buyable]
        return MethodBenchmark(
            method_name=name,
            n_opportunities=len(selected),
            n_buyable=len(buyable),
            win_rate_pct=round(wins / len(buyable) * 100.0, 2),
            top20_hit_rate_pct=round(hits / len(buyable) * 100.0, 2),
            mean_return_pct=round(mean(rets), 2),
            median_return_pct=round(median(rets), 2),
            worst_drawdown_pct=round(min(dds), 2) if dds else 0.0,
            horizon=resolved_horizon,
        )

    # 1. Baseline：全部海选池（不做二次排序过滤）
    test_rows = [r for q in test_quarters for r in by_quarter[q]]
    benchmarks = [_summarize("baseline_all", test_rows)]

    # 2. 各路线排序模型逐日截断 top_k_per_day（严格应用 Purge 隔离窗）
    for ranker in rankers:
        picked_rows: list[dict[str, Any]] = []
        for q in test_quarters:
            q_dates = [str(r["signal_date"]).replace("-", "") for r in by_quarter[q]]
            test_start = min(q_dates)
            purge_cutoff = compute_purge_cutoff(test_start, purge_days, calendar=calendar)
            # 仅允许严格早于当前测试季且信号日 <= purge_cutoff 的样本参与拟合，杜绝跨季标签泄露
            train_rows = [
                r
                for pq in quarters
                if pq < q
                for r in by_quarter[pq]
                if str(r["signal_date"]).replace("-", "") <= purge_cutoff
            ]
            # 对有监督学习类排序器（如 LightGBM / 打分卡拟合）执行当季重训练；纯规则排序器跳过
            if hasattr(ranker, "fit") and train_rows:
                ranker.fit(train_rows, target_col=resolved_target_col)  # type: ignore[attr-defined]

            # 在测试季内按单交易日横截面独立排序并截断 Top-K，模拟实盘每日盘后选股
            by_day: dict[str, list[dict[str, Any]]] = {}
            for r in by_quarter[q]:
                by_day.setdefault(str(r["signal_date"]), []).append(r)
            for _td, day_rows in sorted(by_day.items()):
                snaps = [SignalSnapshot.from_dict(r) for r in day_rows]
                picks = ranker.rank(snaps, max_picks=top_k_per_day)
                picked_syms = {p.symbol for p in picks}
                picked_rows.extend([r for r in day_rows if r["symbol"] in picked_syms])
        benchmarks.append(_summarize(ranker.name, picked_rows))

    return benchmarks


def format_walkforward_markdown(benchmarks: list[MethodBenchmark]) -> str:
    """将多路线样本外滚动评测结果渲染为 Markdown 对比报告表格。"""
    h = benchmarks[0].horizon if benchmarks else "20d"
    lines = [
        f"## 四路样本外滚动对比报告 ({h})",
        "",
        "| 路线 | 入选数 | 可买完成数 | 胜率 | Top20%命中率 | 均值收益 | 中位收益 | 最差回撤 |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for b in benchmarks:
        lines.append(
            f"| `{b.method_name}` | {b.n_opportunities} | {b.n_buyable} | "
            f"{b.win_rate_pct:.1f}% | {b.top20_hit_rate_pct:.1f}% | "
            f"{b.mean_return_pct:+.2f}% | {b.median_return_pct:+.2f}% | {b.worst_drawdown_pct:+.2f}% |"
        )
    return "\n".join(lines)
