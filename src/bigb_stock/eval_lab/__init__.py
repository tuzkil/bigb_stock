"""事后评测实验室（eval_lab）模块入口。

本包承担量化系统的离线事后评测与策略迭代职责，涵盖三大核心能力：
1. 事后收益追踪（outcomes）：基于 T+1 开盘价回填多周期收益、回撤、超额收益与 Top 20% 标签；
2. 因子归因分析（attribution）：利用 Cliff's Delta 与 Spearman Rank-IC 量化大涨组与一般组的因子分布差异；
3. 样本外滚动验证（walkforward）：带 Purge 隔离窗的按季 Walk-Forward 排序器横向对比评测。

架构隔离约束：
- 本包是代码仓中唯一允许导入和使用 ``OutcomeReader`` 读取未来行情数据的层级；
- ``signal/``、``ranker/`` 与 ``monitor/`` 严禁反向导入本包，从物理依赖层面杜绝未来信息泄漏。
"""

# 因子分布归因与非参数效应量工具
from bigb_stock.eval_lab.attribution import (
    FactorStats,
    cliffs_delta,
    compute_factor_attribution,
    format_attribution_markdown,
    spearman_rank_ic,
)

# 事后收益回填与横截面标签生成工具（依赖 OutcomeReader）
from bigb_stock.eval_lab.outcomes import (
    OutcomeBackfiller,
    backfill_outcomes_in_memory,
    compute_signal_outcome_from_forward_bars,
    tag_top20_labels,
)

# 带 Purge 隔离窗的 Walk-Forward 样本外滚动评测工具
from bigb_stock.eval_lab.walkforward import (
    MethodBenchmark,
    compute_purge_cutoff,
    evaluate_rankers_walkforward,
    format_walkforward_markdown,
)

__all__ = [
    "FactorStats",
    "MethodBenchmark",
    "OutcomeBackfiller",
    "backfill_outcomes_in_memory",
    "cliffs_delta",
    "compute_factor_attribution",
    "compute_purge_cutoff",
    "compute_signal_outcome_from_forward_bars",
    "evaluate_rankers_walkforward",
    "format_attribution_markdown",
    "format_walkforward_markdown",
    "spearman_rank_ic",
    "tag_top20_labels",
]
