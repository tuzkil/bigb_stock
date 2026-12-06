"""严格因果裸 K 形态识别与客观供需区（支撑/阻力）特征模块。

所属层级：signal 特征计算基础组件。
设计原则：
- 所有 K 线比例、形态信号、20 日突破与 250 日区间位置均仅依赖截至当前交易日 t 的序列；
- 波段高低点（Swing Pivot）强制采用右侧 `pivot_confirm_bars` 根 K 线滞后确认，
  即在 t 日仅承认索引 `i <= t - k` 的历史结构极值点，杜绝回测中的未来确认泄漏。
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class BarPatternMetrics:
    """严格因果（仅使用 <= t 日 K 线）的裸 K 与供需区客观代理特征。

    Attributes:
        body_ratio: 当日实体占全天振幅的比例（0~1），衡量多空决断力度。
        close_pos: 当日收盘价在当日振幅中的相对位置（0=收在最低，1=收在最高）。
        upper_shadow_ratio: 上影线占全天振幅的比例（0~1），刻画上方抛压。
        lower_shadow_ratio: 下影线占全天振幅的比例（0~1），刻画下方承接。
        is_bullish_pinbar: 是否满足看涨长下影针形线形态（探底回升）。
        is_bullish_engulfing: 是否满足看涨吞没形态（阳包阴）。
        breakout_20d: 当日收盘价是否突破前 20 根历史 K 线的最高价（不含当日高点）。
        range_pos_250d: 收盘价在近 250 根 K 线高低区间内的相对分位（0~1）。
        nearest_demand: 收盘价下方最近的已确认波段低点（需求/支撑位），无则为 None。
        nearest_supply: 收盘价上方最近的已确认波段高点（供给/阻力位），无则为 None。
        dist_to_demand_pct: 收盘价距离下方最近需求位的百分比幅度（无支撑时为 0.0）。
        dist_to_supply_pct: 收盘价距离上方最近供给位的空间百分比（上方无阻力时返回 99.0）。
    """

    body_ratio: float
    close_pos: float
    upper_shadow_ratio: float
    lower_shadow_ratio: float
    is_bullish_pinbar: bool
    is_bullish_engulfing: bool
    breakout_20d: bool
    range_pos_250d: float
    nearest_demand: float | None
    nearest_supply: float | None
    dist_to_demand_pct: float
    dist_to_supply_pct: float


def compute_causal_bar_patterns(
    opens: Sequence[float],
    highs: Sequence[float],
    lows: Sequence[float],
    closes: Sequence[float],
    pivot_confirm_bars: int = 2,
) -> BarPatternMetrics:
    """基于截止当日 t 的序列（末尾索引即为 t）计算严格因果价格行为特征。

    注意：波段高低点采用右侧 k 根确认（pivot_confirm_bars=2），
    即在 t 日仅承认 i <= t - k 的结构点，绝不引入未来确认泄漏。

    Args:
        opens: 按时间升序排列的复权开盘价序列（末尾为当日 t）。
        highs: 按时间升序排列的复权最高价序列。
        lows: 按时间升序排列的复权最低价序列。
        closes: 按时间升序排列的复权收盘价序列。
        pivot_confirm_bars: 波段拐点左右确认所需的 K 线根数（最小钳制为 1，默认 2）。

    Returns:
        BarPatternMetrics 不可变特征对象。

    Raises:
        ValueError: 当 OHLC 序列为空或四条序列长度不一致时抛出。
    """
    n = len(closes)
    if n == 0 or not (len(opens) == len(highs) == len(lows) == n):
        raise ValueError("OHLC sequences must be non-empty and equal length")

    o = float(opens[-1])
    h = float(highs[-1])
    lo = float(lows[-1])
    c = float(closes[-1])
    rng = h - lo

    # 1. 计算当日单根 K 线几何结构比例；一字板或无波动（rng <= 0）时返回中性默认值
    if rng <= 0:
        body_ratio = 0.0
        close_pos = 0.5
        upper_shadow_ratio = 0.0
        lower_shadow_ratio = 0.0
    else:
        body = abs(c - o)
        upper_shadow = h - max(o, c)
        lower_shadow = min(o, c) - lo
        body_ratio = round(max(0.0, min(1.0, body / rng)), 4)
        close_pos = round(max(0.0, min(1.0, (c - lo) / rng)), 4)
        upper_shadow_ratio = round(max(0.0, min(1.0, upper_shadow / rng)), 4)
        lower_shadow_ratio = round(max(0.0, min(1.0, lower_shadow / rng)), 4)

    # 2. 经典裸 K 反转形态判定：
    #    - 看涨 Pinbar：长下影（>=55%）+ 强收盘（>=60%）+ 紧凑小实体（<=35%）
    is_bullish_pinbar = (
        lower_shadow_ratio >= 0.55 and close_pos >= 0.60 and body_ratio <= 0.35
    )

    #    - 看涨吞没（阳包阴）：前一日收阴，当日收阳且实体上下界完全覆盖前一日实体
    is_bullish_engulfing = False
    if n >= 2:
        po, pc = float(opens[-2]), float(closes[-2])
        is_bullish_engulfing = (pc < po) and (c > o) and (c >= po) and (o <= pc)

    # 3. 20 日收盘突破：严格排除今日高点自身，仅与前 20 根历史高点比较
    if n >= 2:
        prev_20_high = max(float(x) for x in highs[max(0, n - 21) : n - 1])
        breakout_20d = c > prev_20_high
    else:
        breakout_20d = False

    # 4. 近 250 根 K 线（约 1 个交易年）内的价格相对位置，用于衡量高位拥挤风险
    win_lows = [float(x) for x in lows[max(0, n - 250) :]]
    win_highs = [float(x) for x in highs[max(0, n - 250) :]]
    lo_250 = min(win_lows)
    hi_250 = max(win_highs)
    range_pos_250d = (
        round((c - lo_250) / (hi_250 - lo_250), 4) if hi_250 > lo_250 else 0.5
    )

    # 5. 客观已确认波段点构成的近端需求区与供给区：
    #    索引范围 [k, n - k - 1] 保证每个候选拐点右侧均有 k 根已完成 K 线确认（严格因果）；
    #    左侧用非严格比较（<= / >=）、右侧用严格比较（< / >），防止平底/平顶平台被漏记或重复记录。
    k = max(1, pivot_confirm_bars)
    demand_levels: list[float] = []
    supply_levels: list[float] = []
    for i in range(k, n - k):
        l_i = float(lows[i])
        h_i = float(highs[i])
        left_lows = [float(lows[j]) for j in range(i - k, i)]
        right_lows = [float(lows[j]) for j in range(i + 1, i + k + 1)]
        if all(l_i <= x for x in left_lows) and all(l_i < x for x in right_lows):
            demand_levels.append(l_i)

        left_highs = [float(highs[j]) for j in range(i - k, i)]
        right_highs = [float(highs[j]) for j in range(i + 1, i + k + 1)]
        if all(h_i >= x for x in left_highs) and all(h_i > x for x in right_highs):
            supply_levels.append(h_i)

    # 选取收盘价下方最高的需求位作为最近支撑，上方最低的供给位作为最近压力
    below_demands = [lvl for lvl in demand_levels if lvl <= c]
    above_supplies = [lvl for lvl in supply_levels if lvl > c]
    nearest_demand = max(below_demands) if below_demands else None
    nearest_supply = min(above_supplies) if above_supplies else None

    # 计算距支撑/压力的百分比距离；若创出区间新高（上方无供给位），赋予 99.0% 哨兵值表示无明显套牢阻力
    dist_to_demand_pct = (
        round((c - nearest_demand) / c * 100.0, 2) if (nearest_demand and c > 0) else 0.0
    )
    dist_to_supply_pct = (
        round((nearest_supply - c) / c * 100.0, 2) if (nearest_supply and c > 0) else 99.0
    )

    return BarPatternMetrics(
        body_ratio=body_ratio,
        close_pos=close_pos,
        upper_shadow_ratio=upper_shadow_ratio,
        lower_shadow_ratio=lower_shadow_ratio,
        is_bullish_pinbar=is_bullish_pinbar,
        is_bullish_engulfing=is_bullish_engulfing,
        breakout_20d=breakout_20d,
        range_pos_250d=range_pos_250d,
        nearest_demand=nearest_demand,
        nearest_supply=nearest_supply,
        dist_to_demand_pct=dist_to_demand_pct,
        dist_to_supply_pct=dist_to_supply_pct,
    )
