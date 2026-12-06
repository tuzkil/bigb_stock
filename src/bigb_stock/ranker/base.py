"""排序器插件抽象协议定义。

定义所有排序路线（白盒规则、打分卡、LightGBM 等）必须实现的统一接口，
便于 RankerPipeline 在运行时按配置无缝切换不同排序策略。
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from bigb_stock.core.contracts import DailyPick, SignalSnapshot


@runtime_checkable
class RankerPlugin(Protocol):
    """排序插件结构化协议（支持运行时 isinstance 检查）。

    Attributes:
        name: 排序器唯一标识名，用于记录在输出 DailyPick.ranker_name 与结果 JSON 中。
    """

    name: str

    def rank(
        self,
        snapshots: list[SignalSnapshot],
        max_picks: int = 5,
    ) -> list[DailyPick]:
        """对当日海选信号快照进行筛选、打分与排序，输出精选列表。

        Args:
            snapshots: 截止信号日 T 的严格因果信号快照集合。
            max_picks: 本次允许输出的最大精选标的数（由市场环境风控开关动态约束）。

        Returns:
            按得分降序排列的 DailyPick 列表，长度不超过 max_picks。
        """
        ...
