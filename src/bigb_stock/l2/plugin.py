"""Level-2 日频微结构特征标准数据集插件（``DatasetPlugin`` 协议实现）。

所属层级：``bigb_stock.l2`` 与 ``plugins`` 集成桥接层。
用途：
- 允许通过 ``PluginRunner`` 统一调度单日逐笔归档特征抽取，自动享有 ``(code, exchange)`` 对齐、
  日期一致性校验、主键去重、核心表写保护与 ``GET /api/v1/datasets/l2_daily_micro`` 自动暴露；
- 如需免改源码热插拔启用，可在 ``$BIGB_HOME/plugins/l2_micro/plugin.py`` 中一行转发导出本类，
  并在 ``sources.toml`` 下配置 ``[plugins.l2_micro]`` 指定 ``source_dir``。
"""

from __future__ import annotations

import shutil
import tempfile
from pathlib import Path
from typing import Any

from bigb_stock.l2.aggregator import (
    DEFAULT_LARGE_ORDER_YUAN,
    DEFAULT_SUPER_ORDER_YUAN,
    aggregate_stock_day_micro,
)
from bigb_stock.l2.etl import (
    _extract_archive_to_dir,
    _list_stock_csvs,
    discover_daily_archives,
    find_7z_binary,
)
from bigb_stock.l2.parser import parse_l2_csv_file
from bigb_stock.plugins.contracts import DatasetSpec


class L2MicroDatasetPlugin:
    """将单日逐笔归档（.7z / .zip / .tar.gz / 日期目录）转为 ``l2_daily_micro`` 的标准数据集插件。"""

    plugin_id: str = "l2_micro"
    version: str = "1.0.0"
    datasets: tuple[DatasetSpec, ...] = (
        DatasetSpec(
            name="l2_daily_micro",
            partition_by="date",
            scope="stock",
            primary_keys=("code", "exchange", "trade_date"),
            schedule="post_market",
            allow_backfill=True,
            earliest_date="20180101",
            optional=True,
            description="基于 Level-2 逐笔成交（含母单还原与盘口激进度）聚合的全市场日频微结构特征表",
        ),
    )

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        """初始化源归档目录及大单/特大单阈值配置。"""
        cfg = dict(config or {})
        raw_src = str(cfg.get("source_dir") or "").strip()
        self.source_dir = Path(raw_src).expanduser() if raw_src else None
        self.large_order_yuan = float(cfg.get("large_order_yuan", DEFAULT_LARGE_ORDER_YUAN))
        self.super_order_yuan = float(cfg.get("super_order_yuan", DEFAULT_SUPER_ORDER_YUAN))

    def health_check(self) -> dict[str, Any]:
        """检查归档根目录可达性与本机 7z 解压工具状态。"""
        exists = bool(self.source_dir and self.source_dir.exists())
        return {
            "ok": exists,
            "source_dir": str(self.source_dir) if self.source_dir else "",
            "sevenzip_binary": find_7z_binary() or "",
            "datasets": [d.name for d in self.datasets],
        }

    def fetch(
        self,
        dataset: str,
        *,
        trade_date: str | None = None,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        """抽取指定交易日的全市场 ``l2_daily_micro`` 原始字典行列表，交由 ``PluginRunner`` 落盘。"""
        if dataset != "l2_daily_micro":
            raise ValueError(f"unsupported dataset for l2_micro plugin: {dataset}")
        if not trade_date:
            raise ValueError("l2_micro plugin requires explicit trade_date (YYYYMMDD)")
        if self.source_dir is None or not self.source_dir.exists():
            return []

        td = trade_date.replace("-", "").strip()[:8]
        found = discover_daily_archives(self.source_dir, start_date=td, end_date=td)
        if not found:
            return []
        src = found[0]
        scratch_dir = Path(tempfile.mkdtemp(prefix=f"bigb_l2_plg_{td}_")) if src.kind != "dir" else None
        try:
            day_dir = _extract_archive_to_dir(src, scratch_dir) if scratch_dir is not None else src.path
            rows: list[dict[str, Any]] = []
            for csv_path in _list_stock_csvs(day_dir):
                parsed = parse_l2_csv_file(csv_path, trade_date=td)
                rows.append(
                    aggregate_stock_day_micro(
                        parsed,
                        large_order_yuan=self.large_order_yuan,
                        super_order_yuan=self.super_order_yuan,
                    )
                )
            return rows
        finally:
            if scratch_dir is not None and scratch_dir.exists():
                shutil.rmtree(scratch_dir, ignore_errors=True)
