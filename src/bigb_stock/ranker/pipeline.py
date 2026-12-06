"""每日精选排序流水线（Ranker Pipeline）编排模块。

所属层级：ranker 流水线调度层。
核心数据流：
1. 从 `artifacts/signals_snapshot/date=YYYYMMDD/data.parquet` 读取当日严格因果信号快照
   （也支持由调用方直接传入内存快照列表）；
2. 通过 PointInTimeReader 读取截止当日的基准大盘指数，判定是否站上 MA20；
3. 调用 RegimeSwitch 进行市场环境风控评估，确定当日是否空仓熔断及最大推送只数；
4. 若放行，交由可插拔排序器（Whitebox / Scorecard / LGBM）产出 0~N 只精选标的；
5. 将结果（含 schema_version、风控决策详情与精选列表）落盘至 `workspace/daily_picks/YYYYMMDD.json`。
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path

from loguru import logger

from bigb_stock.core.config import AppConfig
from bigb_stock.core.contracts import SCHEMA_VERSION, DailyPick, SignalSnapshot
from bigb_stock.ranker.base import RankerPlugin
from bigb_stock.ranker.lgbm_ranker import LGBMRanker
from bigb_stock.ranker.regime import RegimeDecision, RegimeSwitch, is_index_above_ma
from bigb_stock.ranker.scorecard import ScorecardRanker
from bigb_stock.ranker.whitebox import WhiteboxRanker


def build_ranker(name: str) -> RankerPlugin:
    """排序插件工厂函数：按名称实例化对应的 RankerPlugin 实现。

    Args:
        name: 排序器名称，支持 "whitebox" / "scorecard" / "lgbm"。

    Returns:
        实现 RankerPlugin 协议的排序器实例。

    Raises:
        ValueError: 当传入未知的排序器名称时抛出。
    """
    mapping: dict[str, RankerPlugin] = {
        "whitebox": WhiteboxRanker(),
        "scorecard": ScorecardRanker(),
        "lgbm": LGBMRanker(),
    }
    if name not in mapping:
        raise ValueError(f"unknown ranker: {name}; available={sorted(mapping.keys())}")
    return mapping[name]


class RankerPipeline:
    """读取 signals_snapshot → 弱市开关评估 → 精选 0~5 只写入 workspace/daily_picks/YYYYMMDD.json。"""

    def __init__(self, cfg: AppConfig, ranker: RankerPlugin | None = None) -> None:
        """初始化排序流水线与内置市场环境风控开关。

        Args:
            cfg: 应用运行配置（提供目录路径与弱市风控参数）。
            ranker: 可选排序器插件；未指定时默认采用 ScorecardRanker。
        """
        self.cfg = cfg
        self.ranker = ranker or ScorecardRanker()
        self.regime = RegimeSwitch(
            breadth_floor=cfg.weak_market_breadth_floor,
            default_max_picks=cfg.max_daily_picks,
            allow_zero_picks=cfg.allow_zero_picks_on_weak_market,
        )

    def _resolve_index_above_ma(
        self,
        td: str,
        benchmark_index: str = "000300.SH",
        ma_days: int = 20,
    ) -> bool:
        """通过 PointInTimeReader 严格因果读取基准指数历史并判定是否站上 MA(ma_days)。

        读取窗口向前回溯 `ma_days * 3` 个自然日，以覆盖节假日并保证取足至少 ma_days 根交易日 K 线；
        若指数表缺失或读取异常，记录 debug 日志并安全回退返回 True，避免因行情源缺失阻塞主流程。

        Args:
            td: 清洗后的 8 位交易日（YYYYMMDD）。
            benchmark_index: 基准指数完整代码，默认沪深 300（000300.SH）。
            ma_days: 均线周期天数，默认 20 日。

        Returns:
            基准指数最新收盘价是否大于等于 MA(ma_days)。
        """
        try:
            from bigb_stock.core.pit_reader import PointInTimeReader

            reader = PointInTimeReader(self.cfg.raw_dir)
            # 按自然日 3 倍窗口回溯，覆盖春节/国庆等长假确保包含足够交易日
            start_s = (datetime.strptime(td, "%Y%m%d") - timedelta(days=ma_days * 3)).strftime("%Y%m%d")
            idx_pl = reader.load_optional_table_up_to(
                "index_daily",
                as_of_date=td,
                start_date=start_s,
                symbols=[benchmark_index],
            )
            if idx_pl is None or idx_pl.is_empty():
                return True
            rows = sorted(
                [r for r in idx_pl.to_dicts() if str(r.get("full_code")) == benchmark_index],
                key=lambda r: str(r.get("trade_date", "")).replace("-", ""),
            )
            closes = [float(r.get("close") or 0.0) for r in rows]
            return is_index_above_ma(closes, ma_days=ma_days)
        except Exception as exc:
            logger.debug(f"读取大盘指数 {benchmark_index} 跳过，默认 index_above_ma20=True: {exc}")
            return True

    def run_for_date(
        self,
        trade_date: str,
        snapshots: list[SignalSnapshot] | None = None,
        index_above_ma20: bool | None = None,
        benchmark_index: str = "000300.SH",
    ) -> tuple[RegimeDecision, list[DailyPick], Path]:
        """执行指定交易日的端到端风控与排序精选流程并落盘 JSON 产物。

        Args:
            trade_date: 目标交易日（支持 YYYYMMDD 或 YYYY-MM-DD）。
            snapshots: 可选内存快照列表；为 None 时从 artifacts/signals_snapshot 自动加载。
            index_above_ma20: 可选外部覆盖的大盘趋势标记；为 None 时自动读取基准指数计算。
            benchmark_index: 自动计算大盘趋势时使用的基准指数代码，默认 "000300.SH"。

        Returns:
            三元组 (风控裁决 RegimeDecision, 精选列表 list[DailyPick], 输出 JSON 文件路径 Path)。
        """
        td = trade_date.replace("-", "")
        # 1. 加载当日信号快照（优先使用调用方传入的内存对象，否则按分区路径读取 Parquet）
        if snapshots is None:
            import polars as pl

            snap_path = self.cfg.artifacts_dir / "signals_snapshot" / f"date={td}" / "data.parquet"
            if not snap_path.exists():
                snapshots = []
            else:
                df = pl.read_parquet(snap_path)
                snapshots = [SignalSnapshot.from_dict(r) for r in df.to_dicts()]

        # 2. 评估大盘趋势与市场宽度风控闸门
        resolved_above_ma20 = (
            self._resolve_index_above_ma(td, benchmark_index=benchmark_index)
            if index_above_ma20 is None
            else index_above_ma20
        )
        decision = self.regime.evaluate(snapshots, index_above_ma20=resolved_above_ma20)

        # 3. 弱市熔断时直接产出空精选列表，否则在风控额度内调用排序器插件
        if not decision.allow_picks or decision.max_picks_allowed <= 0:
            picks: list[DailyPick] = []
        else:
            picks = self.ranker.rank(snapshots, max_picks=decision.max_picks_allowed)

        # 4. 组装带 schema 版本与风控审计信息的输出载荷并写入 workspace/daily_picks/
        out_dir = self.cfg.workspace_dir / "daily_picks"
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / f"{td}.json"
        payload = {
            "schema_version": SCHEMA_VERSION,
            "signal_date": td,
            "ranker": self.ranker.name,
            "regime": {
                "allow_picks": decision.allow_picks,
                "max_picks_allowed": decision.max_picks_allowed,
                "index_above_ma20": resolved_above_ma20,
                "reason": decision.reason,
            },
            "picks": [p.to_dict() for p in picks],
        }
        out_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        logger.info(f"[{td}] 精选输出 {len(picks)} 只 ({decision.reason}) → {out_path}")
        return decision, picks, out_path
