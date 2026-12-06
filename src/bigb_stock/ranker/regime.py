"""大盘市场环境（Regime）判定与弱市风控闸门模块。

所属层级：ranker 排序风控层。
核心职责：
1. 基于基准大盘指数（默认沪深300）收盘价与 20 日均线的相对位置判定趋势强弱；
2. 结合海选快照记录的全市场 20 日宽度（market_breadth20）评估系统性风险；
3. 按三档环境动态裁决当日精选额度：正常环境全额推送、谨慎环境收窄上限、
   极弱市环境直接熔断（允许当日 0 推送空仓兜底），避免在下跌趋势中强行凑票。
"""

from __future__ import annotations

from dataclasses import dataclass

from bigb_stock.core.contracts import SignalSnapshot


def is_index_above_ma(closes: list[float], ma_days: int = 20) -> bool:
    """判断截止 T 日基准大盘收盘价是否站上 MA(ma_days)。

    Args:
        closes: 按时间升序排列的基准指数收盘价序列（严格 <= T 日）。
        ma_days: 均线窗口天数，默认 20 个交易日。

    Returns:
        最新收盘价 >= 窗口简单移动均值时返回 True；
        若序列为空或无有效正值价格，返回 True 保底，避免因指数数据暂缺误伤全市场熔断。
    """
    # 过滤 0 或无效值，防止脏数据拉低均值导致误判
    valid = [float(c) for c in closes if c and float(c) > 0]
    if not valid:
        return True
    # 历史长度不足 ma_days 时使用全部可用样本计算均值
    window = valid[-ma_days:] if len(valid) >= ma_days else valid
    ma = sum(window) / len(window)
    return valid[-1] >= ma


@dataclass(frozen=True, slots=True)
class RegimeDecision:
    """单日市场环境风控裁决结果（不可变值对象）。

    Attributes:
        allow_picks: 是否允许输出精选标的；False 表示触发空仓/熔断兜底。
        max_picks_allowed: 当日允许输出的最大标的数（0 ~ default_max_picks）。
        reason: 可读的中文风控裁决原因，写入每日精选 JSON 与运行日志。
    """

    allow_picks: bool
    max_picks_allowed: int
    reason: str


class RegimeSwitch:
    """大盘环境与市场宽度开关：弱市时自动降仓甚至允许当日 0 推送。

    风控分级规则：
    1. 极弱市熔断：市场宽度 < breadth_floor 且大盘跌破 MA20
       -> 若 allow_zero_picks=True 则直接 0 推送空仓；否则仅保留第 1 名观察。
    2. 谨慎模式：市场宽度 < caution_breadth 或大盘跌破 MA20（满足其一）
       -> 将最大精选数收窄至 min(3, default_max_picks)（至少 1 只）。
    3. 正常环境：大盘站上 MA20 且市场宽度达标 -> 放行 default_max_picks 全额精选。
    """

    def __init__(
        self,
        breadth_floor: float = 0.35,
        caution_breadth: float = 0.45,
        default_max_picks: int = 5,
        allow_zero_picks: bool = True,
    ) -> None:
        """初始化市场环境风控参数。

        Args:
            breadth_floor: 弱市熔断的市场宽度下限阈值（如 0.35 表示 35% 股票上涨均值）。
            caution_breadth: 谨慎降仓的市场宽度警戒线（默认 0.45）。
            default_max_picks: 正常市场环境下的默认最大推送只数。
            allow_zero_picks: 触发弱市熔断时是否允许彻底 0 推送（空仓兜底）。
        """
        self.breadth_floor = breadth_floor
        self.caution_breadth = caution_breadth
        self.default_max_picks = default_max_picks
        self.allow_zero_picks = allow_zero_picks

    def evaluate(
        self,
        snapshots: list[SignalSnapshot],
        index_above_ma20: bool = True,
    ) -> RegimeDecision:
        """根据当日海选池与基准指数趋势状态，输出风控裁决结果。

        Args:
            snapshots: 当日候选信号快照列表（内置当日截面的 market_breadth20）。
            index_above_ma20: 基准指数收盘是否位于 MA20 之上。

        Returns:
            RegimeDecision 实例，指导下游排序器是否执行及最多截取多少只标的。
        """
        # 边界保护：海选池为空时无需排序，直接返回空仓裁决
        if not snapshots:
            return RegimeDecision(False, 0, "当日海选池为空")

        # 汇总候选池记录的市场 20 日宽度均值（同一交易日各快照值一致，取均值兼容异构输入）
        avg_breadth = sum(s.market_breadth20 for s in snapshots) / len(snapshots)

        # 一级熔断：量价宽度失守底线 + 指数破位双杀，强行做多胜率极低
        if avg_breadth < self.breadth_floor and not index_above_ma20:
            if self.allow_zero_picks:
                return RegimeDecision(
                    False,
                    0,
                    f"弱市熔断：市场宽度 {avg_breadth:.2%} < {self.breadth_floor:.2%} 且大盘弱于MA20，今日 0 推送",
                )
            return RegimeDecision(True, 1, "极弱市仅保留第 1 名观察")

        # 二级降档：仅出现单一走弱信号（宽度偏低或指数承压），主动压缩持仓上限控回撤
        if avg_breadth < self.caution_breadth or not index_above_ma20:
            reduced = max(1, min(3, self.default_max_picks))
            return RegimeDecision(
                True,
                reduced,
                f"谨慎模式（宽度 {avg_breadth:.2%}，index_above_ma20={index_above_ma20}）：收窄上限至 {reduced} 只",
            )

        # 三级正常态：大盘多头且市场赚钱效应健康，按默认满额放行
        return RegimeDecision(True, self.default_max_picks, f"正常市场环境（宽度 {avg_breadth:.2%}）")
