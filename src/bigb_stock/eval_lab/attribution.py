"""白盒因子归因与分布分离度评测模块。

所属层级：``eval_lab`` 离线事后评测层。
核心职责：
- 对比「大涨组（正样本，如 Top 20%）」与「一般组（负样本，后 80%）」在各候选因子上的分布特征（均值、中位数、四分位距 IQR）；
- 通过非参数指标 Cliff's Delta 衡量组间分布分离度，结合 Spearman Rank-IC 衡量因子与未来收益的单调相关性；
- 自动按综合区分度排序，并生成面向人工复盘与报告展示的 Markdown 归因对照表。

设计原则：仅纳入 ``t1_buyable=True`` 且收益/标签完整的有效样本，避免一字涨停等不可成交信号污染因子有效性评估。
"""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from statistics import mean, median
from typing import Any


def _quantile(sorted_vals: list[float], q: float) -> float:
    """对已升序排列的数值列表执行线性插值，返回分位点 ``q``（0.0~1.0）对应的值。"""
    if not sorted_vals:
        return 0.0
    pos = q * (len(sorted_vals) - 1)
    lo = int(pos)
    hi = min(lo + 1, len(sorted_vals) - 1)
    frac = pos - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


def _ranks(vals: list[float]) -> list[float]:
    """将数值序列转换为 1-based 排序秩；遇到并列相等值（tie）时统一赋平均秩（mid-rank）。"""
    indexed = sorted(enumerate(vals), key=lambda x: x[1])
    out = [0.0] * len(vals)
    i = 0
    while i < len(indexed):
        # 向前扫描连续相等区间 [i, j]，为所有并列元素分配相同平均秩
        j = i
        while j + 1 < len(indexed) and indexed[j + 1][1] == indexed[i][1]:
            j += 1
        avg_rank = (i + j) / 2.0 + 1.0
        for k in range(i, j + 1):
            out[indexed[k][0]] = avg_rank
        i = j + 1
    return out


def spearman_rank_ic(xs: list[float], ys: list[float]) -> float:
    """计算因子值序列 ``xs`` 与未来收益序列 ``ys`` 的 Spearman 秩相关系数（Rank-IC）。

    通过先将两序列转化为排序秩再计算 Pearson 相关系数实现，对异常极值不敏感。
    样本数不足 3 或任一序列为常数（零方差）时返回 ``0.0``。
    """
    if len(xs) != len(ys) or len(xs) < 3:
        return 0.0
    rx = _ranks(xs)
    ry = _ranks(ys)
    mx = mean(rx)
    my = mean(ry)
    num = sum((a - mx) * (b - my) for a, b in zip(rx, ry, strict=True))
    den_x = sum((a - mx) ** 2 for a in rx) ** 0.5
    den_y = sum((b - my) ** 2 for b in ry) ** 0.5
    if den_x == 0 or den_y == 0:
        return 0.0
    return round(num / (den_x * den_y), 4)


def cliffs_delta(pos_vals: list[float], neg_vals: list[float]) -> float:
    """非参数效应量（Cliff's delta），评估大涨组与一般组分布分离度（O(N log N) 精确实现）。

    定义：``delta = ( #(p > n) - #(p < n) ) / (N_pos * N_neg)``，取值范围为 ``[-1.0, 1.0]``。
    - 绝对值越大表示两组分布分离越显著（通常 ``|delta| >= 0.147`` 弱效应，``>= 0.33`` 中等，``>= 0.474`` 强效应）；
    - 正值表示正样本（大涨组）该因子整体高于负样本，负值表示正样本整体偏低。
    """
    if not pos_vals or not neg_vals:
        return 0.0
    # 预先对负样本排序，通过二分查找直接统计严格小于/大于当前正样本的数量，将复杂度由 O(N^2) 降至 O(N log N)
    sorted_neg = sorted(neg_vals)
    n_neg = len(sorted_neg)
    gt = 0
    lt = 0
    for p in pos_vals:
        lo = bisect_left(sorted_neg, p)
        hi = bisect_right(sorted_neg, p)
        gt += lo
        lt += n_neg - hi
    return round((gt - lt) / (len(pos_vals) * n_neg), 4)


@dataclass(frozen=True, slots=True)
class FactorStats:
    """单个候选因子的分组分布归因统计结果（不可变值对象）。

    字段说明：
    - ``factor``: 因子列名；
    - ``n_pos`` / ``n_neg``: 大涨组（正样本）与一般组（负样本）的非空样本数；
    - ``pos_mean`` / ``neg_mean``: 正负组因子均值；
    - ``pos_median`` / ``neg_median``: 正负组因子中位数（抗极端值）；
    - ``pos_iqr`` / ``neg_iqr``: 正负组四分位距（Q75 - Q25），衡量组内离散度；
    - ``cliffs_delta``: 两组分布分离效应量；
    - ``rank_ic``: 全有效样本上该因子与未来收益的 Spearman 秩相关系数。
    """

    factor: str
    n_pos: int
    n_neg: int
    pos_mean: float
    neg_mean: float
    pos_median: float
    neg_median: float
    pos_iqr: float
    neg_iqr: float
    cliffs_delta: float
    rank_ic: float


def compute_factor_attribution(
    joined_rows: list[dict[str, Any]],
    factors: list[str],
    target_flag: str = "is_top20_20d",
    return_col: str = "ret_20d",
) -> list[FactorStats]:
    """路线一（白盒对照归因）：对比大涨组（Top 20%）与一般组（后 80%）因子分布差异。

    参数：
    - ``joined_rows``: 信号快照与事后收益拼接后的明细记录列表；
    - ``factors``: 待评测的候选因子字段名列表；
    - ``target_flag``: 区分正负样本的布尔标签列（默认 20 日 Top 20% 大涨标记）；
    - ``return_col``: 用于计算 Rank-IC 的未来收益列（默认 ``ret_20d``）。

    返回：按 ``|cliffs_delta| + |rank_ic|`` 综合区分度降序排列的 ``FactorStats`` 列表。
    """
    # 仅保留 T+1 实际可买入且目标标签与未来收益均完备的样本，防止不可成交样本引入偏差
    valid = [
        r
        for r in joined_rows
        if r.get("t1_buyable") is True
        and r.get(target_flag) is not None
        and r.get(return_col) is not None
    ]
    pos_rows = [r for r in valid if r[target_flag] is True]
    neg_rows = [r for r in valid if r[target_flag] is False]

    stats_list: list[FactorStats] = []
    for fac in factors:
        # 分别提取正负组该因子的非空数值并排序，用于中位数、IQR 与 Cliff's Delta 计算
        pos_v = sorted(float(r[fac]) for r in pos_rows if r.get(fac) is not None)
        neg_v = sorted(float(r[fac]) for r in neg_rows if r.get(fac) is not None)
        xs = [float(r[fac]) for r in valid if r.get(fac) is not None]
        ys = [float(r[return_col]) for r in valid if r.get(fac) is not None]

        # 若任一组缺少有效观测值，无法形成对照，跳过该因子
        if not pos_v or not neg_v:
            continue

        stats_list.append(
            FactorStats(
                factor=fac,
                n_pos=len(pos_v),
                n_neg=len(neg_v),
                pos_mean=round(mean(pos_v), 4),
                neg_mean=round(mean(neg_v), 4),
                pos_median=round(median(pos_v), 4),
                neg_median=round(median(neg_v), 4),
                pos_iqr=round(_quantile(pos_v, 0.75) - _quantile(pos_v, 0.25), 4),
                neg_iqr=round(_quantile(neg_v, 0.75) - _quantile(neg_v, 0.25), 4),
                cliffs_delta=cliffs_delta(pos_v, neg_v),
                rank_ic=spearman_rank_ic(xs, ys),
            )
        )

    # 按组间分离度（|Cliff's Delta|）与单调相关性（|Rank-IC|）之和降序排列，将强信号因子置顶
    stats_list.sort(key=lambda s: abs(s.cliffs_delta) + abs(s.rank_ic), reverse=True)
    return stats_list


def format_attribution_markdown(stats: list[FactorStats], title: str = "因子归因对照表") -> str:
    """将因子归因统计列表渲染为 Markdown 对照表格字符串，便于复盘报告与终端展示。"""
    lines = [
        f"## {title}",
        "",
        "| 因子 | 大涨组中位(均值) | 一般组中位(均值) | Cliff's Δ | Rank-IC | 样本(正/负) |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for s in stats:
        lines.append(
            f"| `{s.factor}` | {s.pos_median:.2f} ({s.pos_mean:.2f}) | "
            f"{s.neg_median:.2f} ({s.neg_mean:.2f}) | {s.cliffs_delta:+.3f} | "
            f"{s.rank_ic:+.3f} | {s.n_pos}/{s.n_neg} |"
        )
    return "\n".join(lines)
