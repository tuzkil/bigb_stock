"""排序精选与市场环境风控模块（Ranker Layer）统一导出入口。

本包位于信号海选层（signal）之后、业务展示与评估层之前，负责：
1. 统一排序插件协议（RankerPlugin）及工厂构建（build_ranker）；
2. 大盘强弱与市场宽度环境开关（RegimeSwitch），支持弱市减仓乃至 0 推送熔断；
3. 三条演进排序路线：白盒规则（WhiteboxRanker）、线性打分卡（ScorecardRanker）、
   以及滚动训练的概率排序模型（LGBMRanker）；
4. 端到端精选流水线（RankerPipeline），读取信号快照并输出每日精选 JSON。

架构隔离约束：本包严禁导入 eval_lab / review / monitor / OutcomeReader，
确保排序决策严格因果、无未来信息泄漏。
"""

from bigb_stock.ranker.base import RankerPlugin
from bigb_stock.ranker.lgbm_ranker import LGBMRanker
from bigb_stock.ranker.pipeline import RankerPipeline, build_ranker
from bigb_stock.ranker.regime import RegimeDecision, RegimeSwitch, is_index_above_ma
from bigb_stock.ranker.scorecard import DEFAULT_WEIGHTS, ScorecardRanker
from bigb_stock.ranker.whitebox import WhiteboxRanker

__all__ = [
    "DEFAULT_WEIGHTS",
    "LGBMRanker",
    "RankerPipeline",
    "RankerPlugin",
    "RegimeDecision",
    "RegimeSwitch",
    "ScorecardRanker",
    "WhiteboxRanker",
    "build_ranker",
    "is_index_above_ma",
]
