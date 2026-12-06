"""信号海选与因果特征工程模块（Signal Layer）统一导出入口。

本包位于数据读取层（core.pit_reader）与排序精选层（ranker）之间，负责：
1. 裸 K 形态与已确认波段供需区客观代理特征（bar_patterns）；
2. 单股严格因果量价/动量/波动特征、横截面 RPS 与板块强弱计算（features）；
3. 通用海选快照生成与高速因果批量回跑引擎（SignalEngine）；
4. 两大主力实盘策略扫描器：V2-B 双引擎策略（DualV2Scanner）与
   VPA+EMA20 大盘自适应月度策略（VPAMonthlyScanner）。

架构隔离约束：本包仅允许通过 PointInTimeReader 读取 <= T 日历史数据，
严禁导入 eval_lab / review / monitor / OutcomeReader，杜绝任何未来函数泄漏。
"""

from bigb_stock.signal.bar_patterns import BarPatternMetrics, compute_causal_bar_patterns
from bigb_stock.signal.dual_v2 import DualV2Params, DualV2Scanner, build_exit_plan
from bigb_stock.signal.engine import SignalEngine
from bigb_stock.signal.features import (
    assign_cross_sectional_rps,
    compute_atr14,
    compute_ema_series,
    compute_sector_strength_for_date,
    compute_single_stock_features,
    count_limit_up_streak,
)
from bigb_stock.signal.vpa_monthly import (
    VPAMonthlyParams,
    VPAMonthlyScanner,
    build_vpa_stock_exit_plan,
    format_vpa_monthly_report,
)

__all__ = [
    "BarPatternMetrics",
    "DualV2Params",
    "DualV2Scanner",
    "SignalEngine",
    "VPAMonthlyParams",
    "VPAMonthlyScanner",
    "assign_cross_sectional_rps",
    "build_exit_plan",
    "build_vpa_stock_exit_plan",
    "compute_atr14",
    "compute_causal_bar_patterns",
    "compute_ema_series",
    "compute_sector_strength_for_date",
    "compute_single_stock_features",
    "count_limit_up_streak",
    "format_vpa_monthly_report",
]
