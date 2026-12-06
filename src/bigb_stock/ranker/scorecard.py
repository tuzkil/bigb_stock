"""路线二：多因子线性打分卡（Scorecard）排序器。

所属层级：ranker 排序插件层（默认排序器，实现 RankerPlugin 协议）。
设计意图：
- 相较硬阈值白盒筛选，线性打分卡通过连续加权方式综合个股动量、板块强度、
  裸 K 结构、乖离风险、上方供给空间与信号活跃度，避免单因子边界一刀切；
- 默认权重提供稳健基线，同时支持由外部归因分析校准后的自定义权重覆盖。
"""

from __future__ import annotations

from bigb_stock.core.contracts import DailyPick, SignalSnapshot

# 默认多因子打分权重：正权奖励强动量/强板块/饱满阳线/上方空间/信号聚集；
# 负权惩罚长上影抛压、远离 MA20 的追高乖离与极端爆量。
DEFAULT_WEIGHTS: dict[str, float] = {
    "rps_20": 0.30,
    "rps_60": 0.20,
    "sector_rps": 0.15,
    "close_pos": 15.0,
    "body_ratio": 10.0,
    "upper_shadow_ratio": -12.0,
    "ma20_dist_pct": -0.4,
    "dist_to_supply_pct": 0.4,
    "vol_ratio": -1.5,
    "signal_count_10": 1.8,
}


class ScorecardRanker:
    """路线二：多因子线性打分卡排序器（权重可由阶段 B 归因结果校准覆盖）。"""

    name = "scorecard"

    def __init__(self, weights: dict[str, float] | None = None) -> None:
        """初始化打分卡权重表。

        Args:
            weights: 可选自定义因子权重字典；为 None 时使用 DEFAULT_WEIGHTS 副本。
        """
        self.weights = dict(weights or DEFAULT_WEIGHTS)

    def score_snapshot(self, s: SignalSnapshot) -> float:
        """计算单条信号快照的综合线性打分。

        针对易出现极端离群值的特征进行非线性截断/平移（Winsorization），
        防止单只标的因无历史阻力位（dist_to_supply_pct=99）或异动巨量主导总分。

        Args:
            s: 单只标的的信号快照。

        Returns:
            保留 3 位小数的综合评分。
        """
        total = 0.0
        for feat, w in self.weights.items():
            val = float(getattr(s, feat, 0.0) or 0.0)
            if feat == "dist_to_supply_pct":
                # 空间封顶 25%，避免创历史新高（默认值 99.0%）获得不成比例的超高加分
                val = min(val, 25.0)
            elif feat == "vol_ratio":
                # 量比封顶 8.0，限制极端放量扣分的无界放大
                val = min(val, 8.0)
            elif feat == "ma20_dist_pct":
                # 均线乖离宽容带：距 MA20 在 8% 以内视为健康启动不扣分，仅对超出部分惩罚
                val = max(0.0, val - 8.0)
            total += w * val
        # 量价放量与 EMA20 突破双引擎共振时给予固定奖励分
        if s.entry_source == "hybrid":
            total += 5.0
        return round(total, 3)

    def rank(self, snapshots: list[SignalSnapshot], max_picks: int = 5) -> list[DailyPick]:
        """对当日候选快照逐一打分并截取前 max_picks 只精选标的。

        Args:
            snapshots: 当日候选信号快照列表。
            max_picks: 允许输出的最大精选数。

        Returns:
            按得分降序、同分按代码升序排列的 DailyPick 列表。
        """
        if max_picks <= 0 or not snapshots:
            return []
        scored = [(self.score_snapshot(s), s) for s in snapshots]
        scored.sort(key=lambda x: (-x[0], x[1].symbol))
        picks: list[DailyPick] = []
        for idx, (sc, s) in enumerate(scored[:max_picks], start=1):
            picks.append(
                DailyPick(
                    market=s.market,
                    symbol=s.symbol,
                    name=s.name,
                    signal_date=s.signal_date,
                    rank=idx,
                    score=sc,
                    ranker_name=self.name,
                    entry_source=s.entry_source,
                    close=s.close,
                    reasons=[f"综合分={sc:.2f}", f"RPS20={s.rps_20:.0f}", f"板块RPS={s.sector_rps:.0f}"],
                )
            )
        return picks
