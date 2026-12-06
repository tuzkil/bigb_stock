"""路线三：基于梯度提升树（LightGBM / HistGradientBoosting）的概率排序器。

所属层级：ranker 排序插件层（实现 RankerPlugin 协议）。
核心职责：
1. 使用严格因果的 21 维量价、形态、板块与市场宽度特征进行二分类概率建模
   （预测信号在未来窗口进入截面 Top 20% 的概率）；
2. 具备双层优雅降级能力：
   - 当宿主机缺少 libomp / lightgbm 不可用时，自动无缝回退至 scikit-learn
     的 HistGradientBoostingClassifier；
   - 当历史训练样本不足（< 30 条）或标签全单一类别导致模型未拟合时，
     推理阶段平滑降级为基础动量 + 收盘结构排序，确保每日流水线零中断。
"""

from __future__ import annotations

from typing import Any

from loguru import logger

from bigb_stock.core.contracts import DailyPick, SignalSnapshot

# 排序模型默认使用的 21 维严格因果数值特征：
# 涵盖量价异动、多周期动量/RPS、换手波动与乖离、裸K结构与供需距离、板块与市场环境及信号活跃度。
LGBM_FEATURES = [
    "vol_ratio",
    "price_chg_2d",
    "ret_20d",
    "ret_60d",
    "rps_20",
    "rps_60",
    "turnover_rate",
    "atr14_pct",
    "ma20_dist_pct",
    "body_ratio",
    "close_pos",
    "upper_shadow_ratio",
    "lower_shadow_ratio",
    "dist_to_demand_pct",
    "dist_to_supply_pct",
    "range_pos_250d",
    "sector_ret_5d",
    "sector_rps",
    "market_breadth20",
    "signal_count_10",
    "up_streak",
]


class LGBMRanker:
    """路线三：LightGBM 进入 Top 20% 概率排序插件（按时间滚动训练）。"""

    name = "lgbm"

    def __init__(self, feature_cols: list[str] | None = None) -> None:
        """初始化概率排序器实例（初始为未训练态，需调用 fit() 拟合或走降级排序）。

        Args:
            feature_cols: 自定义特征列名列表；为 None 时默认采用 LGBM_FEATURES。
        """
        self.feature_cols = list(feature_cols or LGBM_FEATURES)
        self.backend: str = "lightgbm"
        self._model = None

    def fit(self, rows: list[dict[str, Any]], target_col: str = "is_top20_20d") -> None:
        """基于历史已完结标签样本拟合梯度提升分类模型。

        注意：调用方必须保证传入 rows 的标签结算日严格早于当前评估/预测日，避免未来泄漏。

        Args:
            rows: 包含特征列与二分类目标列的样本字典列表。
            target_col: 二分类目标字段名（默认 "is_top20_20d" 表示 20 日收益居前 20%）。
        """
        import numpy as np

        # 过滤掉标签尚未成熟（None）的样本；样本量低于 30 条不足以支撑树分裂，保持未拟合态
        train = [r for r in rows if r.get(target_col) is not None]
        if len(train) < 30:
            self._model = None
            return
        X = np.array([[float(r.get(c, 0.0) or 0.0) for c in self.feature_cols] for r in train], dtype=float)
        y = np.array([1 if r[target_col] else 0 for r in train], dtype=int)
        # 仅含单一类别（全正或全负）无法训练二分类概率模型，安全退出并置空模型
        if len(set(y.tolist())) < 2:
            self._model = None
            return

        # 优先使用轻量浅树 LightGBM（num_leaves=15 / min_child_samples=20 抑制小样本过拟合）；
        # 若容器或系统缺少动态库（如 macOS 缺 libomp 抛出 OSError）则自动降级至 sklearn HGB。
        try:
            import lightgbm as lgb

            self.backend = "lightgbm"
            model: Any = lgb.LGBMClassifier(
                n_estimators=80,
                learning_rate=0.05,
                num_leaves=15,
                min_child_samples=20,
                subsample=0.8,
                colsample_bytree=0.8,
                random_state=20261124,
                verbose=-1,
            )
        except (ImportError, OSError) as exc:
            from sklearn.ensemble import HistGradientBoostingClassifier

            if self.backend != "sklearn_hgb":
                logger.warning(f"LightGBM 不可用，降级使用 HistGradientBoostingClassifier: {exc}")
            self.backend = "sklearn_hgb"
            model = HistGradientBoostingClassifier(
                max_iter=80,
                learning_rate=0.05,
                max_leaf_nodes=15,
                min_samples_leaf=20,
                random_state=20261124,
            )

        model.fit(X, y)
        self._model = model

    def rank(self, snapshots: list[SignalSnapshot], max_picks: int = 5) -> list[DailyPick]:
        """对当日候选快照预测 Top 20% 概率并排序输出精选列表。

        Args:
            snapshots: 当日候选信号快照列表。
            max_picks: 允许输出的最大精选数。

        Returns:
            按预测概率降序（百分制得分）、同分按 symbol 升序排列的 DailyPick 列表。
        """
        if max_picks <= 0 or not snapshots:
            return []
        if self._model is None:
            # 未训练或样本不足时平滑降级为特征平均分序，通过 ranker_name 明确标注降级来源
            scored = sorted(
                [(s.rps_20 * 0.5 + s.close_pos * 20.0, s) for s in snapshots],
                key=lambda x: (-x[0], x[1].symbol),
            )
            return [
                DailyPick(
                    market=s.market,
                    symbol=s.symbol,
                    name=s.name,
                    signal_date=s.signal_date,
                    rank=idx,
                    score=round(sc, 3),
                    ranker_name=f"{self.name}_unfitted_fallback",
                    entry_source=s.entry_source,
                    close=s.close,
                    reasons=["模型样本不足，临时按基础动量排序"],
                )
                for idx, (sc, s) in enumerate(scored[:max_picks], start=1)
            ]

        import numpy as np

        # 按训练时的 feature_cols 严格对齐构造特征矩阵并提取正类概率 P(y=1)
        X = np.array([[float(getattr(s, c, 0.0) or 0.0) for c in self.feature_cols] for s in snapshots], dtype=float)
        probs = self._model.predict_proba(X)[:, 1]
        paired = sorted(zip(probs.tolist(), snapshots, strict=True), key=lambda x: (-x[0], x[1].symbol))
        return [
            DailyPick(
                market=s.market,
                symbol=s.symbol,
                name=s.name,
                signal_date=s.signal_date,
                rank=idx,
                score=round(float(prob) * 100.0, 2),
                ranker_name=self.name,
                entry_source=s.entry_source,
                close=s.close,
                reasons=[f"Top20%概率={prob:.1%}"],
            )
            for idx, (prob, s) in enumerate(paired[:max_picks], start=1)
        ]
