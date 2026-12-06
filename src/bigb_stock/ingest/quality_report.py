"""盘后数据质量巡检报告与批处理死信开关（Deadman Switch）状态写入。

所属层级：Tier 1 行情湖治理与可观测层（``ingest``）。
核心职责：
1. 按 Pro/Free 档位巡检各核心行情表：校验最新分区日期、行数日环比波动（默认阈值 ±3%）、
   关键列缺失与空值率；
2. 执行 ``adj_factor`` 与 ``daily_kline`` 的日期对齐校验及个股主键覆盖率校验（阈值 >= 99%）；
3. 汇总短线不可回补日频表（``shortline_daily_*``）当日落盘情况；
4. 原子写入 ``$BIGB_HOME/workspace/batch_status.json`` 供 18:40 死信开关检查，并可通过
   ``NotificationRouter`` 推送盘后质检日报。
"""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import polars as pl

from bigb_stock.core.config import AppConfig, SourcesConfig
from bigb_stock.core.contracts import AlertMessage
from bigb_stock.core.notifier import NotificationRouter
from bigb_stock.ingest.storage import list_partition_dates, partition_path

# 各行情表必须存在且非空的核心质量校验列清单
_CRITICAL_COLUMNS: dict[str, tuple[str, ...]] = {
    "daily_kline": ("code", "exchange", "trade_date", "open", "high", "low", "close", "vol", "amount_yuan", "amplitude_pct"),
    "adj_factor": ("code", "exchange", "trade_date", "adj_factor"),
    "daily_basic": ("code", "exchange", "trade_date", "turnover_rate", "turnover_rate_f", "circ_mv"),
    "stk_limit": ("code", "exchange", "trade_date", "up_limit", "down_limit"),
    "index_daily": ("code", "exchange", "trade_date", "close"),
    "hist_st_flags": ("code", "exchange", "trade_date", "is_st"),
    "moneyflow": ("code", "exchange", "trade_date", "buy_lg_amount", "sell_lg_amount"),
    "moneyflow_em": ("code", "exchange", "trade_date", "main_net_wan"),
}

# 每日盘后短线不可回补快照表清单
SHORTLINE_DAILY_TABLES: tuple[str, ...] = (
    "shortline_daily_market",
    "shortline_daily_etf",
    "shortline_daily_theme",
)


@dataclass(frozen=True, slots=True)
class TableQualityItem:
    """单张行情表的盘后质量巡检快照。

    字段说明：
    - ``table``：逻辑表名；
    - ``latest_date`` / ``prev_date``：不晚于目标日的最新及前一可用分区日期；
    - ``row_count`` / ``prev_row_count``：最新及前一分区的行数；
    - ``dod_change_pct``：行数日环比变化百分比（正数为增，负数为减）；
    - ``null_rates``：各关键列的空值比例字典（列缺失时记为 ``1.0``）；
    - ``warnings``：该表触发的质检告警清单；
    - ``optional``：是否为可选表（如 Free 档资金流或 ``hist_st_flags``，异常不阻断主状态）。
    """

    table: str
    latest_date: str | None
    prev_date: str | None
    row_count: int
    prev_row_count: int | None
    dod_change_pct: float | None
    null_rates: dict[str, float]
    warnings: list[str]
    optional: bool = False

    def to_dict(self) -> dict[str, Any]:
        """序列化为可 JSON 化的标准字典。"""
        return {
            "table": self.table,
            "latest_date": self.latest_date,
            "prev_date": self.prev_date,
            "row_count": self.row_count,
            "prev_row_count": self.prev_row_count,
            "dod_change_pct": self.dod_change_pct,
            "null_rates": self.null_rates,
            "warnings": list(self.warnings),
            "optional": self.optional,
        }


@dataclass(frozen=True, slots=True)
class DailyQualityReport:
    """盘后全表数据质量日报汇总对象。

    字段说明：
    - ``report_date``：巡检目标交易日（``YYYYMMDD``）；
    - ``tier``：当前采集档位（``"pro"`` / ``"free"``）；
    - ``tables``：各核心表的巡检明细列表；
    - ``adj_factor_aligned``：``adj_factor`` 是否已追平 ``daily_kline`` 最新日期；
    - ``adj_factor_coverage``：同交易日 ``adj_factor`` 对 ``daily_kline`` 股票的覆盖率（0~1）；
    - ``warnings``：所有必检表及复权对齐触发的告警汇总（为空时 ``ok=True``）；
    - ``shortline_status``：三张短线快照表的当日落盘状态。
    """

    report_date: str | None
    tier: str
    tables: list[TableQualityItem]
    adj_factor_aligned: bool
    adj_factor_coverage: float | None
    warnings: list[str] = field(default_factory=list)
    shortline_status: dict[str, dict[str, Any]] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        """无任何必检告警时返回 ``True``。"""
        return not self.warnings

    def to_dict(self) -> dict[str, Any]:
        """序列化为结构化日报字典，供接口返回或落盘审计。"""
        return {
            "report_date": self.report_date,
            "tier": self.tier,
            "ok": self.ok,
            "adj_factor_aligned": self.adj_factor_aligned,
            "adj_factor_coverage": self.adj_factor_coverage,
            "warnings": list(self.warnings),
            "tables": [t.to_dict() for t in self.tables],
            "shortline_status": dict(self.shortline_status),
        }

    def format_text(self) -> str:
        """渲染适配手机端阅读的纯文本质检摘要，用于微信/通知推送。"""
        header = f"bigb_stock 数据质量日报 ({self.report_date or 'N/A'} | tier={self.tier})"
        lines = [header]
        cov_str = f"{self.adj_factor_coverage * 100:.2f}%" if self.adj_factor_coverage is not None else "N/A"
        lines.append(f"复权对齐: {'OK' if self.adj_factor_aligned else 'UNALIGNED'} | adj覆盖率: {cov_str}")
        for t in self.tables:
            dod = f"{t.dod_change_pct:+.2f}%" if t.dod_change_pct is not None else "N/A"
            lines.append(f"- {t.table}: date={t.latest_date or 'MISSING'} rows={t.row_count} dod={dod}")
        if self.shortline_status:
            sl_parts = [
                f"{name}={'OK' if info.get('landed') else 'MISS'}({info.get('rows', 0)})"
                for name, info in self.shortline_status.items()
            ]
            lines.append("短线日落盘: " + ", ".join(sl_parts))
        if self.warnings:
            lines.append("告警:")
            for w in self.warnings:
                lines.append(f"  * {w}")
        else:
            lines.append("状态: 全部核心质检通过")
        return "\n".join(lines)


def _inspect_table(
    raw_dir: Path,
    table: str,
    *,
    target_date: str | None,
    row_swing_threshold: float,
    optional: bool = False,
) -> TableQualityItem:
    """对单张行情表执行分区完整性、日环比行数波动及关键列空值率巡检。

    参数：
    - ``raw_dir``：行情湖根目录（``$BIGB_HOME/data/raw``）；
    - ``table``：目标逻辑表名；
    - ``target_date``：目标巡检交易日（只考虑 ``<= target_date`` 的分区，支持历史回溯巡检）；
    - ``row_swing_threshold``：允许的行数日环比波动比例阈值（如 ``0.03`` 表示 ±3%）；
    - ``optional``：为 ``True`` 时仅统计指标而不产生阻断告警。
    """
    dates = list_partition_dates(raw_dir, table)
    if target_date is not None:
        dates = [d for d in dates if d <= target_date]
    if not dates:
        warns = [] if optional else [f"{table}: 无可用分区"]
        return TableQualityItem(
            table=table,
            latest_date=None,
            prev_date=None,
            row_count=0,
            prev_row_count=None,
            dod_change_pct=None,
            null_rates={},
            warnings=warns,
            optional=optional,
        )

    latest = dates[-1]
    prev = dates[-2] if len(dates) >= 2 else None
    latest_path = partition_path(raw_dir, table, latest)
    df = pl.read_parquet(latest_path)
    row_count = df.height

    prev_count: int | None = None
    dod_pct: float | None = None
    warnings: list[str] = []

    if target_date is not None and latest < target_date and not optional:
        warnings.append(f"{table}: 最新日期 {latest} 落后于目标日 {target_date}")

    if row_count == 0 and not optional:
        warnings.append(f"{table}: {latest} 分区为空表")

    # 仅读取前一分区首列统计行数，避免全列 I/O 开销，检测接口截断或全市场缺行
    if prev is not None:
        prev_df = pl.read_parquet(partition_path(raw_dir, table, prev), columns=[df.columns[0]] if df.columns else None)
        prev_count = prev_df.height
        if prev_count > 0:
            dod_pct = round((row_count - prev_count) / prev_count * 100.0, 2)
            if not optional and abs(dod_pct) > row_swing_threshold * 100.0:
                warnings.append(
                    f"{table}: 行数环比异常 {dod_pct:+.2f}% ({prev_count} -> {row_count}, 阈值 ±{row_swing_threshold * 100:.1f}%)"
                )

    # 逐列核验核心字段存在性与空值率
    null_rates: dict[str, float] = {}
    crit_cols = _CRITICAL_COLUMNS.get(table, ())
    if row_count > 0:
        for col in crit_cols:
            if col not in df.columns:
                null_rates[col] = 1.0
                if not optional:
                    warnings.append(f"{table}: 缺失关键列 {col}")
                continue
            n_null = int(df[col].null_count())
            rate = round(n_null / row_count, 6)
            null_rates[col] = rate
            if rate > 0.0 and not optional:
                warnings.append(f"{table}: 关键列 {col} 空值率 {rate:.2%} ({n_null}/{row_count})")

    return TableQualityItem(
        table=table,
        latest_date=latest,
        prev_date=prev,
        row_count=row_count,
        prev_row_count=prev_count,
        dod_change_pct=dod_pct,
        null_rates=null_rates,
        warnings=warnings,
        optional=optional,
    )


def generate_quality_report(
    raw_dir: str | Path,
    *,
    trade_date: str | None = None,
    tier: str = "pro",
    row_swing_threshold: float = 0.03,
    include_shortline: bool = True,
) -> DailyQualityReport:
    """生成每日数据质量报告：最新日期、行数环比(±3%告警)、关键列空值率、复权对齐与覆盖率、短线落盘状态。"""
    root = Path(raw_dir)
    tier_norm = str(tier).strip().lower() or "pro"
    target = trade_date.replace("-", "")[:8] if trade_date else None

    kline_dates = list_partition_dates(root, "daily_kline")
    # 未指定目标日时默认以日线行情湖最新落地日期作为巡检基准日
    if target is None and kline_dates:
        target = kline_dates[-1]

    # 按 Pro/Free 档位选择对应物理隔离的资金流表（Free 档 moneyflow_em 与 hist_st_flags 标记为可选）
    mf_table = "moneyflow_em" if tier_norm == "free" else "moneyflow"
    core_tables: tuple[tuple[str, bool], ...] = (
        ("daily_kline", False),
        ("adj_factor", False),
        ("daily_basic", False),
        ("stk_limit", False),
        ("index_daily", False),
        (mf_table, tier_norm == "free"),
        ("hist_st_flags", True),
    )

    items: list[TableQualityItem] = []
    warnings: list[str] = []
    for tbl, is_opt in core_tables:
        item = _inspect_table(
            root,
            tbl,
            target_date=target,
            row_swing_threshold=row_swing_threshold,
            optional=is_opt,
        )
        items.append(item)
        warnings.extend(item.warnings)

    # 校验 adj_factor 与 daily_kline 日期对齐与股票覆盖率
    by_name = {t.table: t for t in items}
    k_item = by_name["daily_kline"]
    a_item = by_name["adj_factor"]
    adj_aligned = bool(
        k_item.latest_date is not None
        and a_item.latest_date is not None
        and a_item.latest_date >= k_item.latest_date
    )
    if not adj_aligned:
        warnings.append(
            f"adj_factor 未与 daily_kline 对齐 (daily_kline={k_item.latest_date}, adj_factor={a_item.latest_date})"
        )

    adj_coverage: float | None = None
    if k_item.latest_date and a_item.latest_date == k_item.latest_date and k_item.row_count > 0:
        k_df = pl.read_parquet(
            partition_path(root, "daily_kline", k_item.latest_date),
            columns=["code", "exchange"],
        )
        a_df = pl.read_parquet(
            partition_path(root, "adj_factor", a_item.latest_date),
            columns=["code", "exchange"],
        )
        matched = k_df.join(a_df.unique(), on=["code", "exchange"], how="inner").height
        adj_coverage = round(matched / k_df.height, 6)
        if adj_coverage < 0.99:
            warnings.append(
                f"adj_factor 覆盖率偏低 {adj_coverage:.2%} ({matched}/{k_df.height} on {k_item.latest_date})"
            )

    shortline_status: dict[str, dict[str, Any]] = {}
    if include_shortline:
        for sl_tbl in SHORTLINE_DAILY_TABLES:
            sl_dates = list_partition_dates(root, sl_tbl)
            landed = bool(target and target in sl_dates)
            rows = 0
            if landed and target:
                rows = pl.read_parquet(partition_path(root, sl_tbl, target)).height
            shortline_status[sl_tbl] = {
                "landed": landed,
                "latest_date": sl_dates[-1] if sl_dates else None,
                "rows": rows,
            }

    return DailyQualityReport(
        report_date=target,
        tier=tier_norm,
        tables=items,
        adj_factor_aligned=adj_aligned,
        adj_factor_coverage=adj_coverage,
        warnings=warnings,
        shortline_status=shortline_status,
    )


def write_batch_status(
    workspace_dir: str | Path,
    *,
    completed_date: str,
    status: str,
    tier: str = "pro",
    aligned: bool = True,
    details: dict[str, Any] | None = None,
) -> Path:
    """原子写入 workspace/batch_status.json，供 18:40 死信开关检查当日批处理是否完成。"""
    ws = Path(workspace_dir)
    ws.mkdir(parents=True, exist_ok=True)
    out = ws / "batch_status.json"
    payload = {
        "last_completed_date": completed_date.replace("-", "")[:8],
        "status": status,
        "tier": tier,
        "aligned": bool(aligned),
        "updated_at": datetime.now(UTC).isoformat(),
        "details": details or {},
    }
    raw = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    # 同目录 mkstemp + os.replace 实现原子落盘，避免监控侧读到写入一半的非法 JSON
    fd, tmp_name = tempfile.mkstemp(prefix=".batch_status.", suffix=".tmp", dir=str(ws))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(raw)
        os.replace(tmp_name, out)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return out


def run_quality_report(
    cfg: AppConfig,
    src_cfg: SourcesConfig,
    *,
    trade_date: str | None = None,
    notifier: NotificationRouter | None = None,
    write_status: bool = True,
) -> DailyQualityReport:
    """执行盘后数据质量日报：生成报告、可选推送通知并更新 ``workspace/batch_status.json``。

    状态映射规则（写入 ``batch_status.json``）：
    - 全部质检通过：``"ok"``；
    - ``adj_factor`` 滞后于 ``daily_kline``：``"blocked_unaligned"``（下游选股/复盘须阻断）；
    - 其他质检告警：``"warning"``。
    """
    report = generate_quality_report(
        cfg.raw_dir,
        trade_date=trade_date,
        tier=src_cfg.tushare_tier,
    )
    if notifier is not None:
        level = "info" if report.ok else "error"
        notifier.dispatch(
            AlertMessage(
                level=level,
                title=f"bigb_stock 数据质量日报 ({report.report_date or 'N/A'})",
                body=report.format_text(),
            )
        )
    if write_status and report.report_date:
        st = "ok" if report.ok else ("blocked_unaligned" if not report.adj_factor_aligned else "warning")
        write_batch_status(
            cfg.workspace_dir,
            completed_date=report.report_date,
            status=st,
            tier=src_cfg.tushare_tier,
            aligned=report.adj_factor_aligned,
            details={"warnings": report.warnings, "adj_factor_coverage": report.adj_factor_coverage},
        )
    return report
