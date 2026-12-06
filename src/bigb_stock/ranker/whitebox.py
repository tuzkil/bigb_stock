"""路线一：白盒可解释规则筛选与打分排序器。

所属层级：ranker 排序插件层（实现 RankerPlugin 协议）。
设计意图：
- 在缺乏大规模样本外训练数据或需要高度可解释复盘时，通过透明的四重硬门槛
  （动量强度、量比上限、收盘位置、上方阻力空间）过滤低质量假突破；
- 再利用显式线性公式奖励中短期动量、有力收盘与双信号共振，同时对极端爆量
  和近一年高位拥挤标的施加惩罚，输出附带可读理由的精选列表。
"""

from __future__ import annotations

from bigb_stock.core.contracts import DailyPick, SignalSnapshot


class WhiteboxRanker:
    """路线一：白盒可解释规则筛选与排序（基于动量/非极端量比/收盘结构/空间过滤）。"""

    name = "whitebox"

    def __init__(
        self,
        min_rps_20: float = 40.0,
        max_vol_ratio: float = 6.0,
        min_close_pos: float = 0.50,
        min_supply_space_pct: float = 2.0,
    ) -> None:
        """初始化白盒四重硬过滤阈值。

        Args:
            min_rps_20: 最低 20 日横截面 RPS 分位（默认 40.0，剔除弱势股）。
            max_vol_ratio: 最大允许量比上限（默认 6.0，防范天量出货或情绪过热）。
            min_close_pos: 最低日内收盘位置（默认 0.50，要求收盘站在当日振幅上半区）。
            min_supply_space_pct: 距离上方最近已确认供给/阻力位的最小空间百分比（默认 2.0%）。
        """
        self.min_rps_20 = min_rps_20
        self.max_vol_ratio = max_vol_ratio
        self.min_close_pos = min_close_pos
        self.min_supply_space_pct = min_supply_space_pct

    def rank(self, snapshots: list[SignalSnapshot], max_picks: int = 5) -> list[DailyPick]:
        """按白盒硬规则过滤并对通过标的进行可解释加权排序。

        Args:
            snapshots: 当日候选信号快照列表。
            max_picks: 最多保留的精选标的数量。

        Returns:
            按综合分降序、代码字典序升序（同分确定性破平）排列的 DailyPick 列表。
        """
        if max_picks <= 0 or not snapshots:
            return []

        passed: list[tuple[float, SignalSnapshot, list[str]]] = []
        for s in snapshots:
            reasons: list[str] = []
            # 四重硬门槛过滤：剔除弱动量、极端爆量、收在下半区及头顶贴近压力位的标的
            if s.rps_20 < self.min_rps_20:
                continue
            if s.vol_ratio > self.max_vol_ratio:
                continue
            if s.close_pos < self.min_close_pos:
                continue
            if s.dist_to_supply_pct < self.min_supply_space_pct:
                continue

            # 温和放量 + 强动量 + 收盘有力 + 位置不极端过高
            # - 动量项：rps_20 与 rps_60 联合衡量中短期相对强度
            # - 结构项：close_pos 奖励光头强收，hybrid（量价+EMA20双触发）额外加权
            # - 惩罚项：量比超过 3.2x 的过热放量与 250 日区间 85% 以上高位按超出量扣分
            score = (
                0.35 * s.rps_20
                + 0.25 * s.rps_60
                + 20.0 * s.close_pos
                + (10.0 if s.entry_source == "hybrid" else 4.0)
                - 3.0 * max(0.0, s.vol_ratio - 3.2)
                - 15.0 * max(0.0, s.range_pos_250d - 0.85)
            )
            reasons.append(f"RPS20={s.rps_20:.0f}")
            reasons.append(f"量比={s.vol_ratio:.1f}x")
            reasons.append(f"收盘位置={s.close_pos:.0%}")
            if s.entry_source == "hybrid":
                reasons.append("量价+EMA20共振")
            passed.append((score, s, reasons))

        # 按得分降序排列，同分时按 symbol 升序保证跨运行结果 100% 确定性
        passed.sort(key=lambda x: (-x[0], x[1].symbol))
        picks: list[DailyPick] = []
        for idx, (score, s, reasons) in enumerate(passed[:max_picks], start=1):
            picks.append(
                DailyPick(
                    market=s.market,
                    symbol=s.symbol,
                    name=s.name,
                    signal_date=s.signal_date,
                    rank=idx,
                    score=round(score, 2),
                    ranker_name=self.name,
                    entry_source=s.entry_source,
                    close=s.close,
                    reasons=reasons,
                )
            )
        return picks
