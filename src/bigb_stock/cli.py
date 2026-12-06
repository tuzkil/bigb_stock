"""bigb_stock 统一命令行入口（CLI）。

模块职责与所属层级：
    - 作为全系统的单一命令行调度门面（`bigb ...`），向定时任务容器（`bigb-batch`）、
      盘中盯盘容器（`bigb-monitor`）、Web/API 网关容器（`bigb-api`）以及本地开发运维提供
      15 大领域命令组：`ingest`、`signal`、`eval`、`rank`、`review`、`batch`、`monitor`、
      `workbench`、`db`、`api`、`plugin`、`bot`、`chart`、`ths`、`indicators`。
    - 顶层入口强制最先安装 Loguru 密钥自动脱敏过滤（`install_loguru_redaction`），确保所有
      后续子命令日志均不泄露 Token/密码。

关键架构约束：
    - **按需延迟导入（Lazy Import）**：所有重度科学计算/数据库/绘图依赖（Polars、DuckDB、
      Pandas、LightGBM、Matplotlib、FastAPI 等）严格置于各子命令函数内部导入，绝不在模块顶层导入，
      以保障 `bigb-monitor`（192MB 内存上限）调用 `bigb monitor start/check-health` 时零重依赖加载。
    - **双目录分离**：通过 `--home`（默认 `$BIGB_HOME`）与 `--config`/`--sources` 统一解析运行态配置，
      代码仓本身不持有任何密钥或行情数据。
"""

from __future__ import annotations

import asyncio
import json
import os
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import click
from loguru import logger

from bigb_stock.core.calendar import TradingCalendar
from bigb_stock.core.config import install_loguru_redaction, load_app_config, load_sources_config
from bigb_stock.core.notifier import BarkChannel, FeishuChannel, NotificationRouter


def _build_router(cfg: Any) -> NotificationRouter:
    """根据应用配置构建统一告警路由器（汇总飞书与 Bark 推送通道）。"""
    return NotificationRouter(
        feishu=FeishuChannel(cfg.feishu),
        bark=BarkChannel(cfg.bark),
    )


def _load_cfg(ctx: click.Context):
    """按 CLI 全局上下文中的 `--config` 与 `--home` 参数加载应用主配置 `AppConfig`。"""
    return load_app_config(ctx.obj["config_path"], home=ctx.obj["home"])


def _load_src_cfg(ctx: click.Context):
    """按 CLI 全局上下文中的 `--sources` 与 `--home` 参数加载多源路由配置 `SourcesConfig`。"""
    return load_sources_config(ctx.obj["sources_path"], home=ctx.obj["home"])


def _resolve_moneyflow_tier(ctx: click.Context, tier_opt: str | None) -> str:
    """解析资金流数据读取档位（`pro` / `free` / `auto`）。

    优先采用命令行显式 `--tier`，未指定时自动跟随 `sources.toml` 的 `tushare_tier`，
    配置异常时安全兜底为 `"pro"`。
    """
    if tier_opt:
        return tier_opt.strip().lower()
    try:
        return str(_load_src_cfg(ctx).tushare_tier).strip().lower() or "pro"
    except Exception:
        return "pro"


# ==============================================================================
# 顶层 CLI 根命令组：全局路径初始化与日志脱敏守卫
# ==============================================================================
@click.group()
@click.option("--workdir", default=None, help="工作目录（设置后会先切换目录再解析相对路径）。")
@click.option("--home", "home_dir", default=None, help="BIGB_HOME 运行与数据根目录（默认读环境变量 BIGB_HOME）。")
@click.option("--config", "config_path", default=None, help="settings.toml 路径（默认自动解析 BIGB_HOME/config/settings.toml）。")
@click.option("--sources", "sources_path", default=None, help="sources.toml 路径（默认自动解析 BIGB_HOME/config/sources.toml）。")
@click.pass_context
def cli(
    ctx: click.Context,
    workdir: str | None,
    home_dir: str | None,
    config_path: str | None,
    sources_path: str | None,
) -> None:
    """bigb_stock — 多源量化行情仓库、策略选股、AI复盘与盘中盯盘系统。"""
    # 在任何业务模块输出日志前安装单点密钥脱敏钩子，贯彻“零明文密钥落日志”红线
    install_loguru_redaction()
    if workdir:
        os.chdir(workdir)
    ctx.ensure_object(dict)
    ctx.obj["home"] = home_dir
    ctx.obj["config_path"] = config_path
    ctx.obj["sources_path"] = sources_path


# ==============================================================================
# 命令组 1：ingest — 行情湖多源采集、历史种子无损迁移、滴灌补齐与数据质检
# ==============================================================================
@cli.group()
def ingest() -> None:
    """数据同步、种子迁移与多源接入。"""


@ingest.command("migrate-seed")
@click.option(
    "--source-dir",
    "source_dirs",
    multiple=True,
    required=True,
    help="按优先级升序传入种子行情目录（可多次指定，靠后者优先覆盖重叠日期）。",
)
@click.option("--target-dir", default=None, help="目标行情湖目录（默认 cfg.raw_dir）。")
@click.option("--catalog-db", default=None, help="目标元数据库路径（默认 cfg.db_path）。")
@click.option("--overwrite", is_flag=True, default=False, help="是否覆盖已存在的目标分区。")
@click.option("--workers", type=int, default=4, show_default=True, help="分区并发重写线程数。")
@click.pass_context
def ingest_migrate_seed(
    ctx: click.Context,
    source_dirs: tuple[str, ...],
    target_dir: str | None,
    catalog_db: str | None,
    overwrite: bool,
    workers: int,
) -> None:
    """一次性无损重写历史种子 Parquet 至统一 (code, exchange, asset_type) + YYYYMMDD 架构。"""
    from bigb_stock.ingest.migrate import migrate_seed_parquet

    cfg = _load_cfg(ctx)
    dst_raw = Path(target_dir) if target_dir else cfg.raw_dir
    dst_db = Path(catalog_db) if catalog_db else cfg.db_path
    # 按优先级升序合并多份种子目录，剔除 ts_code 列并重建 DuckDB 分区目录元数据
    report = migrate_seed_parquet(
        source_dirs=list(source_dirs),
        target_raw_dir=dst_raw,
        catalog_db_path=dst_db,
        overwrite=overwrite,
        workers=workers,
    )
    click.echo(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))


@ingest.command("plan")
@click.option("--start-date", default="2022-01-01", show_default=True, help="盘点起始日期 YYYY-MM-DD。")
@click.option("--end-date", default=None, help="盘点结束日期 YYYY-MM-DD（默认今天）。")
@click.pass_context
def ingest_plan(ctx: click.Context, start_date: str, end_date: str | None) -> None:
    """只读盘点行情湖各表分区缺口（零网络调用）。"""
    from bigb_stock.ingest.pipeline import IngestPipeline

    cfg = _load_cfg(ctx)
    src_cfg = _load_src_cfg(ctx)
    pipe = IngestPipeline(cfg, src_cfg)
    plan = pipe.plan_gaps(start_date=start_date, end_date=end_date)
    click.echo(json.dumps(plan, ensure_ascii=False, indent=2))


@ingest.command("sync")
@click.option("--start-date", default=None, help="起始日期 YYYY-MM-DD（默认近 7 天增量）。")
@click.option("--end-date", default=None, help="结束日期 YYYY-MM-DD（默认今天）。")
@click.pass_context
def ingest_sync(
    ctx: click.Context,
    start_date: str | None,
    end_date: str | None,
) -> None:
    """按 sources.toml 多源路由同步行情湖数据。"""
    from bigb_stock.ingest.pipeline import IngestPipeline

    cfg = _load_cfg(ctx)
    src_cfg = _load_src_cfg(ctx)
    pipe = IngestPipeline(cfg, src_cfg, notifier=_build_router(cfg))
    # 指定 start_date 时执行历史区间回补（先刷新交易日历与证券维表）；否则走常规近 7 日增量同步
    if start_date:
        pipe.sync_base_tables(start_date=start_date)
        res = pipe.sync_range(start_date=start_date, end_date=end_date)
    else:
        res = pipe.sync_daily()
    click.echo(json.dumps(res, ensure_ascii=False, indent=2))


@ingest.command("sync-st")
@click.option("--start-date", default="2022-01-01", show_default=True)
@click.option("--end-date", default=None)
@click.option("--max-symbols", type=int, default=0, help="限制同步标的数（0=全量主板池）。")
@click.pass_context
def ingest_sync_st(
    ctx: click.Context,
    start_date: str,
    end_date: str | None,
    max_symbols: int,
) -> None:
    """通过 BaoStock 补齐历史每日 is_st 标记，根治 ST 未来函数。"""
    from bigb_stock.core.pit_reader import PointInTimeReader
    from bigb_stock.ingest.pipeline import IngestPipeline
    from bigb_stock.markets import CNAStockMarket

    cfg = _load_cfg(ctx)
    src_cfg = _load_src_cfg(ctx)
    # 仅筛选主板合规标的池进行逐日历史 ST 标记回补，用于替换静态当前名称判断
    reader = PointInTimeReader(cfg.raw_dir)
    basic = reader.load_stock_basic().to_dicts()
    mkt = CNAStockMarket()
    symbols = [
        str(r["full_code"])
        for r in basic
        if r.get("full_code") and mkt.is_eligible_universe(str(r["full_code"]), main_board_only=True)
    ]
    if max_symbols > 0:
        symbols = symbols[:max_symbols]
    end = end_date or date.today().strftime("%Y-%m-%d")
    pipe = IngestPipeline(cfg, src_cfg)
    days = pipe.sync_hist_st_for_universe(start_date=start_date, end_date=end, symbols=symbols)
    click.echo(f"hist_st_flags 同步完成，覆盖 {days} 个交易日（标的数={len(symbols)}）。")


@ingest.command("drip-sync")
@click.option("--max-days", type=int, default=1, show_default=True, help="单次滴灌最多补齐的 adj_factor 交易日数。")
@click.option("--end-date", default=None, help="检查截止日期 YYYYMMDD 或 YYYY-MM-DD（默认最新日线分区）。")
@click.option(
    "--trigger-evening/--no-trigger-evening",
    default=True,
    show_default=True,
    help="滴灌补齐并达成复权对齐后，若当日盘后批处理尚未完成则自动放行选股与复盘。",
)
@click.option("--ranker", "ranker_name", type=click.Choice(["whitebox", "scorecard", "lgbm"]), default="scorecard")
@click.option("--no-notify", is_flag=True, default=False, help="不推送通知（测试/离线演练用）。")
@click.pass_context
def ingest_drip_sync(
    ctx: click.Context,
    max_days: int,
    end_date: str | None,
    trigger_evening: bool,
    ranker_name: str,
    no_notify: bool,
) -> None:
    """每小时滴灌巡检：无缺口秒退；有 adj_factor 缺口则按日限流补齐，追平后自动放行盘后链路。"""
    from bigb_stock.ingest.pipeline import IngestPipeline

    cfg = _load_cfg(ctx)
    src_cfg = _load_src_cfg(ctx)
    router = None if no_notify else _build_router(cfg)
    pipe = IngestPipeline(cfg, src_cfg, notifier=router)
    # 针对 Tushare 免费/低积分档复权因子晚出或限频场景：每小时最多补齐 max_days 天，无缺口直接秒退
    res = pipe.drip_sync_adj_factor(max_days=max_days, end_date=end_date)
    res["evening_triggered"] = False

    if trigger_evening and res.get("ready_for_evening"):
        target_td = (res.get("alignment") or {}).get("kline_last_date")
        if target_td:
            # 幂等检查 batch_status.json：仅当目标日尚未完成盘后批处理时才自动补跑选股与复盘
            status_file = cfg.workspace_dir / "batch_status.json"
            already_done = False
            if status_file.exists():
                try:
                    st_data = json.loads(status_file.read_text(encoding="utf-8"))
                    already_done = (
                        str(st_data.get("last_completed_date") or "").replace("-", "")[:8] == target_td
                        and str(st_data.get("status") or "").strip().lower() in {"ok", "completed", "success"}
                    )
                except Exception:
                    already_done = False
            if not already_done:
                logger.info(f"[drip-sync] adj_factor 已追平至 {target_td}，自动放行盘后选股与复盘链路")
                # 复用 batch_evening 跳过重复拉取与短线采集，直接穿越对齐闸门执行 signal -> rank -> review
                ctx.invoke(
                    batch_evening,
                    trade_date=target_td,
                    ranker_name=ranker_name,
                    skip_sync=True,
                    no_shortline=True,
                    no_notify=no_notify,
                )
                res["evening_triggered"] = True

    click.echo(json.dumps(res, ensure_ascii=False, indent=2))


@ingest.command("quality-report")
@click.option("--date", "trade_date", default=None, help="质检日期 YYYYMMDD 或 YYYY-MM-DD（默认最新日线分区）。")
@click.option(
    "--format",
    "output_fmt",
    type=click.Choice(["text", "json"], case_sensitive=False),
    default="text",
    show_default=True,
    help="终端输出格式：text 或 json。",
)
@click.option("--notify/--no-notify", default=False, show_default=True, help="是否推送数据质量日报至通知渠道。")
@click.option("--write-status/--no-write-status", default=False, show_default=True, help="是否写入 workspace/batch_status.json。")
@click.pass_context
def ingest_quality_report(
    ctx: click.Context,
    trade_date: str | None,
    output_fmt: str,
    notify: bool,
    write_status: bool,
) -> None:
    """运行盘后数据质量日报（行数环比、关键列空值率、复权对齐与覆盖率、短线落盘检查）。"""
    from bigb_stock.ingest.quality_report import run_quality_report

    cfg = _load_cfg(ctx)
    src_cfg = _load_src_cfg(ctx)
    router = _build_router(cfg) if notify else None
    report = run_quality_report(
        cfg,
        src_cfg,
        trade_date=trade_date,
        notifier=router,
        write_status=write_status,
    )
    if output_fmt.lower() == "json":
        click.echo(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
    else:
        click.echo(report.format_text())


@ingest.command("shortline-daily")
@click.option("--date", "trade_date", default=None, help="采集交易日 YYYYMMDD 或 YYYY-MM-DD（默认今日）。")
@click.option("--timeout", "timeout_sec", type=float, default=15.0, show_default=True, help="单次请求超时秒数。")
@click.option("--retries", "max_retries", type=int, default=3, show_default=True, help="失败最大重试次数。")
@click.option("--strict", is_flag=True, default=False, help="采集失败时抛出异常（默认非阻断静默降级）。")
@click.pass_context
def ingest_shortline_daily(
    ctx: click.Context,
    trade_date: str | None,
    timeout_sec: float,
    max_retries: int,
    strict: bool,
) -> None:
    """净室采集当日不可回补的短线盘面、ETF 与题材快照（默认失败不阻断主链）。"""
    from bigb_stock.ingest.shortline_daily import ShortlineDailyCollector

    cfg = _load_cfg(ctx)
    collector = ShortlineDailyCollector(
        cfg.raw_dir,
        catalog_db_path=cfg.db_path,
        timeout_sec=timeout_sec,
        max_retries=max_retries,
    )
    res = collector.collect_daily(trade_date=trade_date, fail_silently=not strict)
    click.echo(json.dumps(res.to_dict(), ensure_ascii=False, indent=2))


@ingest.command("sync-intraday")
@click.option(
    "--symbol",
    "symbols",
    multiple=True,
    help="显式指定需要入库 1m 的标的（可多次传入，如 --symbol 002439.SZ）；省略时自动同步全部启用自选股。",
)
@click.option("--count", type=int, default=2400, show_default=True, help="单只标的拉取最新 1m 根数（2400 约 10 个交易日）。")
@click.option("--pause", "pause_sec", type=float, default=0.12, show_default=True, help="相邻标的拉取间隔秒数（防免费源限流）。")
@click.option("--no-pg", is_flag=True, default=False, help="仅从 workspace/manual_watch.json 读取自选，不连接 PostgreSQL。")
@click.pass_context
def ingest_sync_intraday(
    ctx: click.Context,
    symbols: tuple[str, ...],
    count: int,
    pause_sec: float,
    no_pg: bool,
) -> None:
    """将自选股（或指定标的）的 1 分钟不复权 K 线增量原子落盘至 data/raw/intraday_1m/。"""
    from bigb_stock.ingest.intraday_store import sync_watchlist_intraday_1m

    cfg = _load_cfg(ctx)
    res = sync_watchlist_intraday_1m(
        cfg,
        symbols=list(symbols) if symbols else None,
        count=count,
        pause_sec=pause_sec,
        include_pg=not no_pg,
    )
    click.echo(json.dumps(res, ensure_ascii=False, indent=2))


# ==============================================================================
# 命令组 2：signal — 严格 <= T 时点因果海选、双引擎 V2-B 与月度 VPA 选股
# ==============================================================================
@cli.group()
def signal() -> None:
    """严格 <= T 海选与策略扫描引擎。"""


@signal.command("run")
@click.option("--date", "trade_date", default=None, help="单日运行 YYYYMMDD 或 YYYY-MM-DD。")
@click.option("--start-date", default=None, help="批量回跑起点。")
@click.option("--end-date", default=None, help="批量回跑终点。")
@click.option("--force", is_flag=True, default=False, help="强制覆盖重算已有快照文件。")
@click.pass_context
def signal_run(
    ctx: click.Context,
    trade_date: str | None,
    start_date: str | None,
    end_date: str | None,
    force: bool,
) -> None:
    """生成严格因果信号快照 artifacts/signals_snapshot/date=YYYYMMDD/data.parquet。"""
    from bigb_stock.core.pit_reader import PointInTimeReader
    from bigb_stock.signal.engine import SignalEngine

    cfg = _load_cfg(ctx)
    cal = TradingCalendar.from_parquet(cfg.raw_dir)
    reader = PointInTimeReader(cfg.raw_dir)
    engine = SignalEngine(reader=reader, artifacts_dir=cfg.artifacts_dir)

    # 区间批量扫描跳过已有快照以支持断点续跑（传入 --force 时强制重算）；单日模式则直接覆盖目标日
    if start_date:
        end_s = (end_date or date.today().strftime("%Y%m%d")).replace("-", "")
        days = cal.trading_days_between(start_date, end_s)
        summary = engine.scan_range(days, write_snapshot=True, skip_existing=not force)
        click.echo(f"信号批量扫描完成：运行 {summary['days']} 个交易日，产出 {summary['snapshots']} 条信号快照。")
        return

    target = trade_date or cal.prev_trading_day(date.today().strftime("%Y%m%d"), inclusive=True)
    if not target:
        click.echo("无可用交易日。")
        return
    snaps = engine.scan_date(target, write_snapshot=True)
    click.echo(f"信号扫描完成：[{target}] 产出 {len(snaps)} 条信号快照。")


@signal.command("dual-v2")
@click.option("--date", "trade_date", default=None, help="选股交易日 YYYYMMDD 或 YYYY-MM-DD，默认最新交易日。")
@click.option("--top-k", type=int, default=5, show_default=True, help="最多输出候选数量。")
@click.option(
    "--exit-mode",
    type=click.Choice(["E2", "U2"], case_sensitive=False),
    default="E2",
    show_default=True,
    help="退出方式：E2(全仓-10%追踪) 或 U2(破MA10骑牛)。",
)
@click.option(
    "--tier",
    "moneyflow_tier",
    type=click.Choice(["pro", "free", "auto"], case_sensitive=False),
    default=None,
    help="资金流数据源档位（默认跟随 sources.toml 的 tushare_tier）。",
)
@click.option("--json-out", default=None, help="可选保存结果到 JSON 文件路径。")
@click.pass_context
def signal_dual_v2(
    ctx: click.Context,
    trade_date: str | None,
    top_k: int,
    exit_mode: str,
    moneyflow_tier: str | None,
    json_out: str | None,
) -> None:
    """运行已验证 V2-B 双引擎选股（A2+B2 含股性过滤，输出买点及 E2/U2 退出计划）。"""
    from bigb_stock.core.pit_reader import PointInTimeReader
    from bigb_stock.signal.dual_v2 import DualV2Scanner

    cfg = _load_cfg(ctx)
    cal = TradingCalendar.from_parquet(cfg.raw_dir)
    target = trade_date or cal.prev_trading_day(date.today().strftime("%Y%m%d"), inclusive=True)
    if not target:
        click.echo("无可用交易日。")
        return
    eff_tier = _resolve_moneyflow_tier(ctx, moneyflow_tier)
    reader = PointInTimeReader(cfg.raw_dir)
    res = DualV2Scanner(reader=reader, moneyflow_tier=eff_tier).scan_date(  # type: ignore[arg-type]
        target,
        top_k=top_k,
        exit_mode=exit_mode.upper(),
    )
    payload = json.dumps(res, ensure_ascii=False, indent=2)
    if json_out:
        out_p = Path(json_out)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        out_p.write_text(payload, encoding="utf-8")
    click.echo(payload)


@signal.command("vpa-monthly")
@click.option("--date", "trade_date", default=None, help="月末信号交易日 YYYYMMDD 或 YYYY-MM-DD，默认最新交易日。")
@click.option(
    "--mode",
    type=click.Choice(["hybrid", "bull-only"], case_sensitive=False),
    default="hybrid",
    show_default=True,
    help="执行模式：hybrid(方案乙全天候主推，同时标注方案甲) 或 bull-only(仅方案甲纯牛市猎手)。",
)
@click.option(
    "--tier",
    "moneyflow_tier",
    type=click.Choice(["pro", "free", "auto"], case_sensitive=False),
    default=None,
    help="资金流数据源档位（默认跟随 sources.toml 的 tushare_tier）。",
)
@click.option(
    "--output",
    "output_fmt",
    type=click.Choice(["report", "json"], case_sensitive=False),
    default="report",
    show_default=True,
    help="终端输出格式：report(可读报告) 或 json。",
)
@click.option("--json-out", default=None, help="可选保存完整 JSON 结果到指定路径。")
@click.option("--csv-out", default=None, help="可选保存本期入选+替补池 CSV 到指定路径。")
@click.pass_context
def signal_vpa_monthly(
    ctx: click.Context,
    trade_date: str | None,
    mode: str,
    moneyflow_tier: str | None,
    output_fmt: str,
    json_out: str | None,
    csv_out: str | None,
) -> None:
    """运行 VPA+EMA20 大盘自适应月度选股（双模式同屏判定 + 持仓清单 + 精确止盈止损价）。"""
    import pandas as pd

    from bigb_stock.core.pit_reader import PointInTimeReader
    from bigb_stock.signal.vpa_monthly import VPAMonthlyScanner, format_vpa_monthly_report

    cfg = _load_cfg(ctx)
    cal = TradingCalendar.from_parquet(cfg.raw_dir)
    target = trade_date or cal.prev_trading_day(date.today().strftime("%Y%m%d"), inclusive=True)
    if not target:
        click.echo("无可用交易日。")
        return
    eff_tier = _resolve_moneyflow_tier(ctx, moneyflow_tier)
    reader = PointInTimeReader(cfg.raw_dir)
    res = VPAMonthlyScanner(reader=reader, moneyflow_tier=eff_tier).scan_date(  # type: ignore[arg-type]
        target,
        mode=mode.lower(),
    )
    if json_out:
        out_p = Path(json_out)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        out_p.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    # 可选扁平化导出 CSV（使用 utf-8-sig 带 BOM 头，避免 Excel 打开中文乱码）
    if csv_out:
        rows = [*res["picks"], *res["backups"], *res["watchlist"]]
        flat_rows = []
        for r in rows:
            ep = r["exit_plan"]
            flat_rows.append(
                {
                    "signal_date": res["signal_date"],
                    "macro_state": res["macro_regime"]["macro_state"],
                    "role": r["role"],
                    "rank": r["rank"],
                    "code": r["code"],
                    "exchange": r["exchange"],
                    "full_code": r["full_code"],
                    "name": r["name"],
                    "board": r["board"],
                    "industry": r["industry"],
                    "slot_weight_pct": r["slot_weight_pct"],
                    "close": r["close"],
                    "entry_low": ep["entry_price_band"][0],
                    "entry_high": ep["entry_price_band"][1],
                    "sl_ref_price": ep["sl_ref_price"],
                    "tp_trail_activate_price": ep["tp_trail_activate_price"],
                    "tp_floor_lock_price": ep["tp_floor_lock_price"],
                    "mv_yi": r["mv_yi"],
                    "score": r["score"],
                }
            )
        pd.DataFrame(flat_rows).to_csv(csv_out, index=False, encoding="utf-8-sig")

    if output_fmt.lower() == "json":
        click.echo(json.dumps(res, ensure_ascii=False, indent=2))
    else:
        click.echo(format_vpa_monthly_report(res))


# ==============================================================================
# 命令组 3：eval — 离线归因实验室（全仓唯一合法使用 OutcomeReader 读取 > T 未来收益处）
# ==============================================================================
@cli.group("eval")
def eval_cmd() -> None:
    """离线归因实验室（唯一允许读 > T 数据）。"""


@eval_cmd.command("backfill")
@click.option("--start-date", default="2022-01-01", show_default=True)
@click.option("--end-date", default=None)
@click.pass_context
def eval_backfill(ctx: click.Context, start_date: str, end_date: str | None) -> None:
    """按 T+1 开盘价口径回填 1/3/5/15/20 日表现并输出 signal_outcomes.parquet。"""
    from bigb_stock.core.pit_reader import OutcomeReader
    from bigb_stock.eval_lab.outcomes import OutcomeBackfiller

    cfg = _load_cfg(ctx)
    end_s = end_date or date.today().strftime("%Y%m%d")
    # 离线回填专用 OutcomeReader，用于计算信号触发后的 T+1 开盘买入及后续多窗口实际收益
    reader = OutcomeReader(cfg.raw_dir)
    bf = OutcomeBackfiller(reader, artifacts_dir=cfg.artifacts_dir)
    out = bf.backfill_from_snapshots(start_date=start_date, end_date=end_s)
    click.echo(f"回填完成 → {out}")


@eval_cmd.command("report")
@click.option("--horizon", type=click.Choice(["5d", "20d"]), default="20d")
@click.pass_context
def eval_report(ctx: click.Context, horizon: str) -> None:
    """输出大涨组 vs 一般组因子归因与四路滚动盲测对比报告。"""
    import polars as pl

    from bigb_stock.eval_lab.attribution import (
        compute_factor_attribution,
        format_attribution_markdown,
    )
    from bigb_stock.eval_lab.outcomes import join_snapshots_and_outcomes
    from bigb_stock.eval_lab.walkforward import (
        evaluate_rankers_walkforward,
        format_walkforward_markdown,
    )
    from bigb_stock.ranker import LGBMRanker, ScorecardRanker, WhiteboxRanker

    cfg = _load_cfg(ctx)
    snap_files = sorted((cfg.artifacts_dir / "signals_snapshot").glob("date=*/data.parquet"))
    out_file = cfg.artifacts_dir / "signal_outcomes.parquet"
    if not snap_files or not out_file.exists():
        raise click.ClickException("缺少 signals_snapshot 或 signal_outcomes.parquet，请先运行 signal run 与 eval backfill")

    # 合并历史信号快照与回填收益，计算 16 项量价/换手/相对强度因子的组间区分度
    snaps = pl.read_parquet([str(p) for p in snap_files])
    outcomes = pl.read_parquet(out_file)
    joined = join_snapshots_and_outcomes(snaps, outcomes).to_dicts()

    factors = [
        "vol_ratio",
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
        "dist_to_supply_pct",
        "range_pos_250d",
        "sector_rps",
        "market_breadth20",
        "signal_count_10",
    ]
    target_col = f"is_top20_{horizon}"
    ret_col = f"fwd_ret_{horizon}"
    stats = compute_factor_attribution(joined, factors, target_flag=target_col, return_col=ret_col)
    attr_md = format_attribution_markdown(stats, title=f"{horizon} 因子区分度归因")

    try:
        cal = TradingCalendar.from_parquet(cfg.raw_dir)
    except FileNotFoundError:
        cal = None

    # 同口径执行 Whitebox / Scorecard / LightGBM 三路排序器严格样本外滚动盲测（含 Purged 隔离带）
    rankers = [WhiteboxRanker(), ScorecardRanker(), LGBMRanker()]
    wf = evaluate_rankers_walkforward(
        joined,
        rankers,
        horizon=horizon,
        return_col=ret_col,
        calendar=cal,
    )
    wf_md = format_walkforward_markdown(wf)

    report = f"# bigb_stock 归因与样本外盲测报告 ({horizon})\n\n{attr_md}\n\n{wf_md}\n"
    report_path = cfg.artifacts_dir / f"eval_report_{horizon}.md"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(report, encoding="utf-8")
    click.echo(report)
    click.echo(f"报告已保存 → {report_path}")


# ==============================================================================
# 命令组 4：rank — 精选排序层（弱市熔断控制 0~5 只标的）
# ==============================================================================
@cli.group()
def rank() -> None:
    """精选排序插件（0~5 只 + 弱市熔断）。"""


@rank.command("run")
@click.option("--date", "trade_date", default=None)
@click.option("--ranker", "ranker_name", type=click.Choice(["whitebox", "scorecard", "lgbm"]), default="scorecard")
@click.pass_context
def rank_run(ctx: click.Context, trade_date: str | None, ranker_name: str) -> None:
    """对指定交易日信号快照执行精选排序与大盘弱市熔断，输出 daily_picks JSON。"""
    from bigb_stock.ranker import RankerPipeline, build_ranker

    cfg = _load_cfg(ctx)
    cal = TradingCalendar.from_parquet(cfg.raw_dir)
    td = trade_date or cal.prev_trading_day(date.today().strftime("%Y%m%d"), inclusive=True)
    if not td:
        raise click.ClickException("无法解析最近交易日")
    pipe = RankerPipeline(cfg, ranker=build_ranker(ranker_name))
    decision, picks, out_path = pipe.run_for_date(td)
    click.echo(f"{td} 精选 {len(picks)} 只 ({decision.reason}) → {out_path}")


# ==============================================================================
# 命令组 5：review — 盘后多模态复盘（动态前复权出图 + 两段隔离 AI 解读 + 推送）
# ==============================================================================
@cli.group()
def review() -> None:
    """盘后自动出图 + AI 裸K复盘 + 数值护栏 + 告警推送。"""


@review.command("run")
@click.option("--date", "trade_date", default=None)
@click.option("--no-chart", is_flag=True, default=False)
@click.pass_context
def review_run(ctx: click.Context, trade_date: str | None, no_chart: bool) -> None:
    """读取当日 daily_picks，按严格 <= T 动态前复权出图并生成次日交易计划与通知推送。"""
    from bigb_stock.core.contracts import DailyPick
    from bigb_stock.core.pit_reader import PointInTimeReader
    from bigb_stock.review import ReviewPipeline

    cfg = _load_cfg(ctx)
    cal = TradingCalendar.from_parquet(cfg.raw_dir)
    td = (trade_date or cal.prev_trading_day(date.today().strftime("%Y%m%d"), inclusive=True) or "").replace("-", "")
    # 将次日计划生效日期锚定到交易日历的下一交易日，周末/节假日顺延
    plan_date = cal.next_trading_day(td, inclusive=False) or (datetime.strptime(td, "%Y%m%d") + timedelta(days=1)).strftime("%Y%m%d")

    picks_file = cfg.workspace_dir / "daily_picks" / f"{td}.json"
    if not picks_file.exists():
        raise click.ClickException(f"未找到精选文件: {picks_file}")
    picks_raw = json.loads(picks_file.read_text(encoding="utf-8"))
    picks = [DailyPick.from_dict(p) for p in picks_raw.get("picks", [])]

    reader = PointInTimeReader(cfg.raw_dir)
    pipe = ReviewPipeline(cfg, notifier=_build_router(cfg))
    plans = []
    if picks:
        syms = [p.symbol for p in picks]
        # 严格以 as_of_date=td 回溯近 200 自然日动态前复权 K 线，确保历史重跑零未来信息泄漏
        start_s = (datetime.strptime(td, "%Y%m%d") - timedelta(days=200)).strftime("%Y%m%d")
        bars_df = reader.load_bars_up_to(as_of_date=td, start_date=start_s, symbols=syms, adj="dynamic_qfq")
        by_sym: dict[str, list[dict[str, Any]]] = {}
        for r in bars_df.to_dicts():
            fc = str(r.get("full_code") or f"{r.get('code', '')}.{r.get('exchange', '')}")
            by_sym.setdefault(fc, []).append(r)
        # 加载标的上市日期、当日 ST 状态与交易日历，保证复盘次日涨跌停与新股无涨跌幅窗口精确对齐 plan_date
        sb_df = reader.load_stock_basic()
        list_date_by_sym: dict[str, str] = {}
        if sb_df is not None and not sb_df.is_empty():
            for sr in sb_df.to_dicts():
                fc = str(sr.get("full_code") or f"{sr.get('code', '')}.{sr.get('exchange', '')}")
                ld = str(sr.get("list_date") or "").replace("-", "")[:8]
                if fc and ld:
                    list_date_by_sym[fc] = ld
        st_by_sym: dict[str, bool] = {}
        st_df = reader.load_optional_table_up_to("hist_st_flags", as_of_date=td, start_date=td, symbols=syms)
        if st_df is not None and not st_df.is_empty():
            for sr in st_df.to_dicts():
                fc = str(sr.get("full_code") or f"{sr.get('code', '')}.{sr.get('exchange', '')}")
                if fc:
                    st_by_sym[fc] = bool(sr.get("is_st", False))
        try:
            cal = TradingCalendar.from_parquet(cfg.raw_dir)
            trading_dates: tuple[str, ...] | None = tuple(cal.trading_days_between("19900101", "20991231"))
        except Exception:
            trading_dates = None

        for pk in picks:
            plans.append(
                pipe.review_single_pick(
                    pk,
                    bars=by_sym.get(pk.symbol, []),
                    plan_date=plan_date,
                    render_chart=not no_chart,
                    is_st=st_by_sym.get(pk.symbol),
                    list_date=list_date_by_sym.get(pk.symbol),
                    trading_dates=trading_dates,
                )
            )
    out = pipe.save_and_notify(signal_date=td, plan_date=plan_date, plans=plans)
    click.echo(f"复盘完成 ({len(plans)} 只) → {out}")


# ==============================================================================
# 命令组 6：batch — 盘后编排批处理（串联同步、对齐闸门、选股复盘与质量日报）
# ==============================================================================
@cli.group()
def batch() -> None:
    """盘后短生命周期批处理链路（供 supercronic 定时调用）。"""


@batch.command("evening")
@click.option("--date", "trade_date", default=None, help="目标交易日 YYYYMMDD 或 YYYY-MM-DD（默认最新交易日）。")
@click.option("--ranker", "ranker_name", type=click.Choice(["whitebox", "scorecard", "lgbm"]), default="scorecard")
@click.option("--skip-sync", is_flag=True, default=False, help="跳过数据同步，直接执行对齐闸门及后续链路。")
@click.option("--no-shortline", is_flag=True, default=False, help="跳过可选短线日频采集。")
@click.option("--no-intraday", is_flag=True, default=False, help="跳过自选股 1 分钟不复权 K 线盘后增量沉淀。")
@click.option("--no-notify", is_flag=True, default=False, help="不推送通知（测试/离线演练用）。")
@click.pass_context
def batch_evening(
    ctx: click.Context,
    trade_date: str | None,
    ranker_name: str,
    skip_sync: bool,
    no_shortline: bool,
    no_intraday: bool,
    no_notify: bool,
) -> None:
    """完整盘后链：ingest sync → holidays导出 → 短线/自选1m沉淀 → 复权对齐闸门 → signal/rank/review → 质量日报。"""
    from bigb_stock.core.contracts import AlertMessage
    from bigb_stock.ingest.intraday_store import sync_watchlist_intraday_1m
    from bigb_stock.ingest.pipeline import IngestPipeline
    from bigb_stock.ingest.quality_report import run_quality_report, write_batch_status
    from bigb_stock.ingest.shortline_daily import ShortlineDailyCollector
    from bigb_stock.ingest.storage import list_partition_dates

    cfg = _load_cfg(ctx)
    src_cfg = _load_src_cfg(ctx)
    router = None if no_notify else _build_router(cfg)

    if not skip_sync:
        ctx.invoke(ingest_sync)

    # 1. 自动导出 holidays.json 供 bigb-monitor 非交易日休眠与死信开关判断
    target_td: str | None = trade_date.replace("-", "")[:8] if trade_date else None
    try:
        cal = TradingCalendar.from_parquet(cfg.raw_dir)
        cal.export_holidays_json(
            cfg.workspace_dir / "holidays.json",
            start_date=f"{date.today().year - 1}0101",
            end_date=f"{date.today().year + 1}1231",
        )
        if target_td is None:
            target_td = cal.prev_trading_day(date.today().strftime("%Y%m%d"), inclusive=True)
    except Exception as exc:
        logger.warning(f"[batch evening] 读取交易日历或导出 holidays.json 跳过: {exc}")

    # 交易日历不可用时退化为扫描 daily_kline 最新分区日期，确保批处理仍能定位目标交易日
    if target_td is None:
        kline_dates = list_partition_dates(cfg.raw_dir, "daily_kline")
        target_td = kline_dates[-1] if kline_dates else date.today().strftime("%Y%m%d")

    # 2. 可选短线不可回补数据日落盘（严格非阻断：即使外网源抖动也绝不中断主选股链路）
    shortline_dict: dict[str, Any] | None = None
    if not no_shortline:
        try:
            sl_res = ShortlineDailyCollector(cfg.raw_dir, catalog_db_path=cfg.db_path).collect_daily(
                trade_date=target_td,
                fail_silently=True,
            )
            shortline_dict = sl_res.to_dict()
        except Exception as exc:
            logger.warning(f"[batch evening] 短线日频采集异常跳过（不阻断主链）: {exc}")
            shortline_dict = {"ok": False, "trade_date": target_td, "error": str(exc)}

    # 2.5 自选股 1 分钟不复权 K 线盘后增量沉淀（仅自选标的，非阻断：失败不影响主链）
    intraday_dict: dict[str, Any] | None = None
    if not no_intraday:
        try:
            intraday_res = sync_watchlist_intraday_1m(cfg, count=720)
            intraday_dict = {
                "ok": intraday_res.get("ok", False),
                "synced": intraday_res.get("synced", 0),
                "failed": intraday_res.get("failed", 0),
                "total_added_bars": intraday_res.get("total_added_bars", 0),
            }
        except Exception as exc:
            logger.warning(f"[batch evening] 自选股 1m 增量入库异常跳过（不阻断主链）: {exc}")
            intraday_dict = {"ok": False, "error": str(exc)}

    # 3. 强制复权对齐闸门：adj_factor 未与 daily_kline 齐平时严禁放行 signal/rank/review
    pipe = IngestPipeline(cfg, src_cfg, notifier=router)
    alignment = pipe.check_adj_factor_alignment(trade_date=target_td)
    if not alignment.aligned:
        logger.warning(f"[batch evening] adj_factor 对齐闸门拦阻选股与复盘: {alignment.reason}")
        report = run_quality_report(
            cfg,
            src_cfg,
            trade_date=target_td,
            notifier=router,
            write_status=False,
        )
        # 若质量日报本身未触发告警（report.ok=True），补发一条明确说明拦截原因的 error 通知
        if router is not None and report.ok:
            router.dispatch(
                AlertMessage(
                    level="error",
                    title=f"bigb_stock 复权对齐闸门拦截 ({target_td})",
                    body=f"adj_factor 未与 daily_kline 对齐，已拦阻盘后选股与复盘：{alignment.reason}",
                    metadata={"trade_date": target_td, "alignment": alignment.to_dict()},
                )
            )
        # 记录 blocked_unaligned 状态，供后续每小时 drip-sync 补齐后自动识别并补跑
        write_batch_status(
            cfg.workspace_dir,
            completed_date=target_td,
            status="blocked_unaligned",
            tier=src_cfg.tushare_tier,
            aligned=False,
            details={
                "alignment": alignment.to_dict(),
                "warnings": report.warnings,
                "shortline": shortline_dict,
            },
        )
        click.echo(
            json.dumps(
                {
                    "status": "blocked_unaligned",
                    "trade_date": target_td,
                    "alignment": alignment.to_dict(),
                    "shortline": shortline_dict,
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return

    # 4. 闸门放行：依次执行 signal -> rank -> review
    ctx.invoke(signal_run, trade_date=target_td)
    ctx.invoke(rank_run, trade_date=target_td, ranker_name=ranker_name)
    ctx.invoke(review_run, trade_date=target_td)

    # 5. 生成并推送每日数据质量日报，最后原子落盘 batch_status.json（确认全链完成）
    report = run_quality_report(
        cfg,
        src_cfg,
        trade_date=target_td,
        notifier=router,
        write_status=False,
    )
    write_batch_status(
        cfg.workspace_dir,
        completed_date=target_td,
        status="completed",
        tier=src_cfg.tushare_tier,
        aligned=True,
        details={
            "quality_ok": report.ok,
            "warnings": report.warnings,
            "adj_factor_coverage": report.adj_factor_coverage,
            "shortline": shortline_dict,
            "intraday_1m": intraday_dict,
        },
    )
    click.echo(
        json.dumps(
            {
                "status": "completed",
                "trade_date": target_td,
                "quality_ok": report.ok,
                "alignment": alignment.to_dict(),
                "shortline": shortline_dict,
                "intraday_1m": intraday_dict,
            },
            ensure_ascii=False,
            indent=2,
        )
    )


# ==============================================================================
# 命令组 7：monitor — 极轻异步盘中盯盘（运行于 192MB 限制的 bigb-monitor 容器）
# ==============================================================================
@cli.group()
def monitor() -> None:
    """盘中极轻异步盯盘（零重度依赖）。"""


@monitor.command("start")
@click.option("--plan-date", default=None, help="初始执行计划日期 YYYYMMDD，默认今天（跨午夜自动切换至次日计划）。")
@click.pass_context
def monitor_start(ctx: click.Context, plan_date: str | None) -> None:
    """启动常驻异步盘中盯盘主循环（支持主备行情源切换、非交易日自动休眠与手动自选热加载）。"""
    from bigb_stock.monitor import MonitorRunner

    cfg = _load_cfg(ctx)
    src_cfg = _load_src_cfg(ctx)
    runner = MonitorRunner.from_configs(cfg, src_cfg, notifier=_build_router(cfg), plan_date=plan_date)
    logger.info(
        f"启动盘中异步盯盘 (primary={runner.primary.name}, fallback={runner.fallback.name if runner.fallback else 'none'})"
    )
    asyncio.run(runner.run_forever())


@monitor.command("check-health")
@click.option("--heartbeat", "only_heartbeat", is_flag=True, default=False, help="仅检查盘中 monitor 心跳（>5m 触发 critical 告警）。")
@click.option("--deadline", "only_deadline", is_flag=True, default=False, help="仅检查交易日 18:40 盘后日更截止时间。")
@click.option("--max-stale-sec", type=float, default=300.0, show_default=True, help="心跳最大允许停滞秒数。")
@click.option("--deadline-hour", type=int, default=18, show_default=True, help="盘后批处理截止小时（CST）。")
@click.option("--deadline-minute", type=int, default=40, show_default=True, help="盘后批处理截止分钟（CST）。")
@click.option("--notify/--no-notify", default=True, show_default=True, help="异常时是否通过通知路由器推送告警。")
@click.option("--fail-on-alert", is_flag=True, default=False, help="检查不通过时返回非零退出码。")
@click.pass_context
def monitor_check_health(
    ctx: click.Context,
    only_heartbeat: bool,
    only_deadline: bool,
    max_stale_sec: float,
    deadline_hour: int,
    deadline_minute: int,
    notify: bool,
    fail_on_alert: bool,
) -> None:
    """心跳死信开关检查（极轻零重度依赖，供 supercronic 定时调用）。"""
    from bigb_stock.monitor.watchdog import check_system_health

    cfg = _load_cfg(ctx)
    # 两个开关均未指定时默认同时执行心跳与盘后截止时间检查
    do_hb = True if (not only_heartbeat and not only_deadline) else only_heartbeat
    do_dl = True if (not only_heartbeat and not only_deadline) else only_deadline
    router = _build_router(cfg) if notify else None

    result = check_system_health(
        cfg.workspace_dir,
        notifier=router,
        check_heartbeat=do_hb,
        check_deadline=do_dl,
        max_stale_sec=max_stale_sec,
        deadline_hour=deadline_hour,
        deadline_minute=deadline_minute,
    )
    click.echo(json.dumps(result.to_dict(), ensure_ascii=False, indent=2))
    if fail_on_alert and not result.ok:
        ctx.exit(1)


@monitor.command("export-holidays")
@click.option("--start-date", default=None, help="起始日期 YYYYMMDD（默认全量交易日历起点）。")
@click.option("--end-date", default=None, help="结束日期 YYYYMMDD（默认全量交易日历终点）。")
@click.pass_context
def monitor_export_holidays(ctx: click.Context, start_date: str | None, end_date: str | None) -> None:
    """从 trade_cal 导出 workspace/holidays.json 供 bigb-monitor 非交易日自动休眠。"""
    cfg = _load_cfg(ctx)
    cal = TradingCalendar.from_parquet(cfg.raw_dir)
    out_path = cfg.workspace_dir / "holidays.json"
    holidays = cal.export_holidays_json(out_path, start_date=start_date, end_date=end_date)
    click.echo(f"已导出 {len(holidays)} 个非交易工作日 → {out_path}")


# ==============================================================================
# 命令组 8：workbench — 交互式 K 线后视镜审阅工作台与规则提炼
# ==============================================================================
@cli.group("workbench")
def workbench() -> None:
    """交互式 K 线后视镜审阅工作台。"""


@workbench.command("build")
@click.option("--n-per-engine", type=int, default=100, show_default=True, help="每个引擎抽样张数（默认 A2=100, B2=100）。")
@click.option("--min-mfe20", type=float, default=10.0, show_default=True, help="审阅池最低20日最大涨幅过滤(%)。")
@click.option("--strategy-version", type=click.Choice(["v2b", "v1"], case_sensitive=False), default="v2b", show_default=True)
@click.option("--exit-rule", type=click.Choice(["E2", "U2", "E4"], case_sensitive=False), default="E2", show_default=True)
@click.option("--seed", type=int, default=42, show_default=True)
@click.pass_context
def workbench_build(
    ctx: click.Context,
    n_per_engine: int,
    min_mfe20: float,
    strategy_version: str,
    exit_rule: str,
    seed: int,
) -> None:
    """生成 2022~2025 审阅卡片数据集与锁定 2026 黑箱验证集。"""
    from bigb_stock.eval_lab.workbench_data import build_workbench_bundle

    cfg = _load_cfg(ctx)
    res = build_workbench_bundle(
        cfg,
        n_per_engine=n_per_engine,
        min_mfe20=min_mfe20,
        strategy_version=strategy_version.lower(),
        exit_rule=exit_rule.upper(),
        seed=seed,
    )
    logger.info(f"工作台数据构建完成: {res['counts']} -> {res['dataset_path']}")
    click.echo(json.dumps(res, ensure_ascii=False, indent=2))


@workbench.command("start")
@click.option("--host", default="0.0.0.0", show_default=True)
@click.option("--port", type=int, default=18920, show_default=True)
@click.pass_context
def workbench_start(ctx: click.Context, host: str, port: int) -> None:
    """启动零打字交互式 K 线审阅 Web 工作台。"""
    from bigb_stock.workbench import WorkbenchPaths, run_workbench_server

    cfg = _load_cfg(ctx)
    wb_dir = cfg.workspace_dir / "workbench"
    paths = WorkbenchPaths(
        dataset_path=wb_dir / "datasets" / "dual_a2_b2_2022_2025.json",
        annotations_path=wb_dir / "annotations" / "default.json",
        blackbox_path=wb_dir / "blackbox_2026.parquet",
    )
    logger.info(f"K 线审阅工作台监听 http://{host}:{port} (dataset={paths.dataset_path})")
    run_workbench_server(host=host, port=port, paths=paths)


@workbench.command("distill")
@click.pass_context
def workbench_distill_cmd(ctx: click.Context) -> None:
    """汇总当前已标注结果并提炼量化过滤规则。"""
    from bigb_stock.eval_lab.workbench_distill import distill_annotations

    cfg = _load_cfg(ctx)
    wb_dir = cfg.workspace_dir / "workbench"
    rep = distill_annotations(
        wb_dir / "datasets" / "dual_a2_b2_2022_2025.json",
        wb_dir / "annotations" / "default.json",
    )
    click.echo(json.dumps(rep, ensure_ascii=False, indent=2))


# ==============================================================================
# 命令组 9：db — 第三层 PostgreSQL 业务单库编号迁移与 stocks_dim 维表同步
# ==============================================================================
@cli.group("db")
def db_cmd() -> None:
    """PostgreSQL 业务单库迁移与基础维表同步。"""


@db_cmd.command("migrate")
@click.option("--dsn", default=None, help="PostgreSQL 连接串（默认自动解析 BIGB_PG_DSN / BIGB_PG_*）。")
@click.pass_context
def db_migrate(ctx: click.Context, dsn: str | None) -> None:
    """按序执行未应用的编号 SQL 迁移脚本并记录至 schema_migrations。"""
    from bigb_stock.storage_pg import resolve_pg_dsn, run_migrations

    cfg = _load_cfg(ctx)
    target_dsn = dsn or resolve_pg_dsn(cfg)
    applied = run_migrations(target_dsn)
    click.echo(json.dumps({"applied": applied, "count": len(applied)}, ensure_ascii=False, indent=2))


@db_cmd.command("sync-dim")
@click.option("--dsn", default=None, help="PostgreSQL 连接串（默认自动解析 BIGB_PG_DSN / BIGB_PG_*）。")
@click.option("--listed-only", is_flag=True, default=False, help="仅同步在市股票（默认含历史退市股以保外键完整）。")
@click.pass_context
def db_sync_dim(ctx: click.Context, dsn: str | None, listed_only: bool) -> None:
    """从本地 Parquet（stock_basic / sw_classify / sw_members / stock_company）刷新 stocks_dim 维表。"""
    from bigb_stock.storage_pg import (
        PostgresRepository,
        resolve_pg_dsn,
        sync_stocks_dim_from_parquet,
    )

    cfg = _load_cfg(ctx)
    target_dsn = dsn or resolve_pg_dsn(cfg)
    repo = PostgresRepository(target_dsn)
    stats = sync_stocks_dim_from_parquet(repo, cfg.raw_dir, include_delisted=not listed_only)
    click.echo(json.dumps(stats, ensure_ascii=False, indent=2))


# ==============================================================================
# 命令组 10：api — bigb-api FastAPI 网关服务（只读挂载行情湖 + 读写 PG 业务库）
# ==============================================================================
@cli.group("api")
def api_cmd() -> None:
    """bigb-api FastAPI 业务与行情只读网关服务。"""


@api_cmd.command("start")
@click.option("--host", default="0.0.0.0", show_default=True, help="监听地址。")
@click.option("--port", type=int, default=18930, show_default=True, help="监听端口。")
@click.option("--migrate/--no-migrate", default=True, show_default=True, help="启动前自动执行未应用的 PostgreSQL 迁移。")
@click.pass_context
def api_start(ctx: click.Context, host: str, port: int, migrate: bool) -> None:
    """启动 bigb-api（支持 Bearer/HttpOnly Cookie 鉴权、内网 IP 守卫、全周期重采样与自选同步）。"""
    from bigb_stock.api import run_api_server
    from bigb_stock.storage_pg import resolve_pg_dsn, run_migrations

    cfg = _load_cfg(ctx)
    src_cfg = _load_src_cfg(ctx)
    # 默认在网关监听前自动补齐缺失的编号 SQL 迁移，确保代码与表结构版本一致
    if migrate:
        applied = run_migrations(resolve_pg_dsn(cfg))
        if applied:
            logger.info(f"[bigb-api] 已自动应用 PostgreSQL 迁移: {applied}")
    logger.info(
        f"启动 bigb-api 监听 http://{host}:{port} (web_public_enabled={cfg.web.web_public_enabled}, tier={src_cfg.tushare_tier})"
    )
    run_api_server(cfg=cfg, src_cfg=src_cfg, host=host, port=port)


# ==============================================================================
# 命令组 11：plugin — DatasetPlugin 多源插件自动发现与隔离执行
# ==============================================================================
@cli.group("plugin")
def plugin_cmd() -> None:
    """DatasetPlugin 数据集插件发现与执行管理。"""


@plugin_cmd.command("list")
@click.option("--check-health", is_flag=True, default=False, help="顺带调用各插件 health_check()。")
@click.pass_context
def plugin_list(ctx: click.Context, check_health: bool) -> None:
    """列出全部已发现的内置、外部与入口点 DatasetPlugin 及其数据集声明。"""
    from bigb_stock.plugins import discover_plugins

    cfg = _load_cfg(ctx)
    src_cfg = _load_src_cfg(ctx)
    reg = discover_plugins(cfg=cfg, src_cfg=src_cfg)
    summary = reg.status_summary(check_health=check_health)
    click.echo(json.dumps({"count": len(summary), "plugins": summary}, ensure_ascii=False, indent=2))


@plugin_cmd.command("run")
@click.argument("plugin_id")
@click.option("--dataset", "datasets", multiple=True, help="指定要运行的数据集名（可多次传入，默认运行该插件全部启用数据集）。")
@click.option("--date", "trade_date", default=None, help="目标交易日 YYYYMMDD 或 YYYY-MM-DD（默认今日）。")
@click.option("--strict", is_flag=True, default=False, help="失败时抛出异常（默认按 DatasetSpec.optional 非阻断）。")
@click.pass_context
def plugin_run(
    ctx: click.Context,
    plugin_id: str,
    datasets: tuple[str, ...],
    trade_date: str | None,
    strict: bool,
) -> None:
    """通过 PluginRunner 安全执行指定插件的数据集采集与原子落盘。"""
    from bigb_stock.plugins import PluginRunner, discover_plugins

    cfg = _load_cfg(ctx)
    src_cfg = _load_src_cfg(ctx)
    reg = discover_plugins(cfg=cfg, src_cfg=src_cfg)
    runner = PluginRunner(cfg.raw_dir, catalog_db_path=cfg.db_path, registry=reg)
    results = runner.run_plugin(
        plugin_id,
        datasets=list(datasets) if datasets else None,
        trade_date=trade_date,
        fail_silently=False if strict else None,
    )
    click.echo(
        json.dumps(
            {
                "plugin_id": plugin_id,
                "count": len(results),
                "results": [r.to_dict() for r in results],
            },
            ensure_ascii=False,
            indent=2,
        )
    )


# ==============================================================================
# 命令组 12：bot — 微信官方 ClawBot iLink 通道验证与安全对话助手
# ==============================================================================
@cli.group("bot")
def bot_cmd() -> None:
    """微信官方 ClawBot iLink 对话助手与 M3 PoC 验证工具。"""


@bot_cmd.command("ilink-poc")
@click.option("--timeout", "timeout_sec", type=float, default=120.0, show_default=True, help="等待扫码确认的超时秒数。")
@click.option("--poll-interval", "poll_interval_sec", type=float, default=2.0, show_default=True, help="扫码状态轮询间隔秒数。")
@click.option("--wait-echo/--no-wait-echo", default=False, show_default=True, help="是否额外等待 1 条入站回声消息。")
@click.pass_context
def bot_ilink_poc(
    ctx: click.Context,
    timeout_sec: float,
    poll_interval_sec: float,
    wait_echo: bool,
) -> None:
    """M3 iLink PoC 关卡验证：扫码登录 → 发送测试文本 → 发送测试 K 线图 → 输出通过结论。"""
    from bigb_stock.bot import ILinkClient, run_ilink_poc

    cfg = _load_cfg(ctx)
    client = ILinkClient.from_config(cfg)

    def _show_qr(qr: Any) -> None:
        """在终端 stderr 渲染可直接手机扫码的 UTF-8 离线二维码，保持 stdout 为纯净 JSON 报告。"""
        from bigb_stock.bot.qr_render import render_qr_terminal

        click.echo(f"\n请使用手机微信扫描下方二维码确认绑定 (qrcode={qr.qrcode})：", err=True)
        if qr.qrcode_img_content and not str(qr.qrcode_img_content).startswith("data:image/"):
            try:
                click.echo(render_qr_terminal(str(qr.qrcode_img_content)), err=True)
            except Exception:
                pass
        click.echo(f"扫码原始链接：{qr.qrcode_img_content}\n", err=True)

    report = run_ilink_poc(
        client,
        poll_timeout_sec=timeout_sec,
        poll_interval_sec=poll_interval_sec,
        wait_echo=wait_echo,
        on_qrcode=_show_qr,
    )
    click.echo(json.dumps(report, ensure_ascii=False, indent=2))


@bot_cmd.command("start")
@click.option("--dsn", default=None, help="PostgreSQL 连接串（默认自动解析 BIGB_PG_DSN / BIGB_PG_*）。")
@click.option("--poll-timeout", type=float, default=35.0, show_default=True, help="iLink 长轮询单次超时秒数。")
@click.pass_context
def bot_start(ctx: click.Context, dsn: str | None, poll_timeout: float) -> None:
    """启动微信 ClawBot iLink 长轮询 AI 助手（零 LLM 直写 + 短码二次确认）。"""
    from bigb_stock.bot import ILinkClient, WeChatBotAgent
    from bigb_stock.core.pit_reader import PointInTimeReader
    from bigb_stock.review import DualSlotLLMRouter
    from bigb_stock.storage_pg import PostgresRepository, resolve_pg_dsn

    cfg = _load_cfg(ctx)
    router = _build_router(cfg)
    repo = PostgresRepository(dsn or resolve_pg_dsn(cfg))
    reader = PointInTimeReader(cfg.raw_dir)
    # 组装双槽位（CHAT/VISION）LLM 路由器与 iLink 客户端；未绑定凭证时拒绝启动
    llm_router = DualSlotLLMRouter.from_app_config(cfg, repo=repo, notifier=router)
    ilink = ILinkClient.from_config(cfg)
    if not ilink.is_authenticated:
        raise click.ClickException("微信 iLink 尚未绑定凭证，请先运行 `bigb bot ilink-poc` 或通过 Web 扫码登录。")

    agent = WeChatBotAgent(
        cfg=cfg,
        repo=repo,
        reader=reader,
        llm_router=llm_router,
    )
    logger.info(f"启动微信 ClawBot 助手 (bot_id={ilink.credential.bot_id}, user_id={ilink.credential.user_id})")
    agent.run_forever(ilink, poll_timeout_sec=poll_timeout)


# ==============================================================================
# 命令组 13：chart — 服务端暗色多实例指标高清 PNG K 线出图
# ==============================================================================
@cli.group("chart")
def chart_cmd() -> None:
    """服务端 TradingView 风格暗色多实例指标高清出图。"""


@chart_cmd.command("render")
@click.argument("exchange")
@click.argument("code")
@click.option("--tf", default="1D", show_default=True, help="周期：1D/3D/1W/1M 或 1m..240m（如 8m/15m/60m）。")
@click.option("--adj", default="qfq", show_default=True, help="复权方式：qfq/hfq/raw。")
@click.option("--limit", type=int, default=120, show_default=True, help="渲染 K 线根数。")
@click.option("--preset", default="default", show_default=True, help="指标预设名称（默认双布林带）。")
@click.option("--date", "as_of_date", default=None, help="截止交易日 YYYYMMDD。")
@click.option("--out", "output_path", default=None, help="输出 PNG 路径（默认 workspace/charts/<code>_<exch>_<tf>.png）。")
@click.pass_context
def chart_render(
    ctx: click.Context,
    exchange: str,
    code: str,
    tf: str,
    adj: str,
    limit: int,
    preset: str,
    as_of_date: str | None,
    output_path: str | None,
) -> None:
    """按全颗粒度周期与多实例指标预设渲染高清暗色 PNG K 线图。"""
    from bigb_stock.api.bars_service import load_resampled_bars
    from bigb_stock.core.pit_reader import PointInTimeReader
    from bigb_stock.core.symbols import SymbolNormalizer
    from bigb_stock.indicators import (
        DEFAULT_DUAL_BOLL_INSTANCES,
        TdxIntradayProvider,
        compute_indicators,
        render_pro_chart_png,
    )
    from bigb_stock.review import compute_pa_features

    cfg = _load_cfg(ctx)
    # 规范化联合主键 (code, exchange)，再按目标周期动态前复权或通达信分钟线重采样
    sym = SymbolNormalizer.normalize(code, exchange=exchange)
    reader = PointInTimeReader(cfg.raw_dir)
    bar_res = load_resampled_bars(
        reader,
        code=sym.code,
        exchange=sym.exchange,
        tf=tf,
        adj=adj,
        limit=limit,
        as_of_date=as_of_date,
        intraday_provider=TdxIntradayProvider(),
    )
    bars = bar_res["bars"]
    if not bars:
        raise click.ClickException(f"未找到 {sym.full_code} 在周期 {tf} 下的行情数据")

    # 同步计算双布林多实例指标与价格行为（PA）形态标签后渲染暗色 PNG 落盘
    ind_res = compute_indicators(bars, instances=DEFAULT_DUAL_BOLL_INSTANCES)
    pa_report = compute_pa_features(bars)
    out_p = (
        Path(output_path)
        if output_path
        else (cfg.workspace_dir / "charts" / f"{sym.code}_{sym.exchange}_{bar_res['timeframe']}.png")
    )
    png_bytes = render_pro_chart_png(
        bars,
        code=sym.code,
        exchange=sym.exchange,
        name=sym.full_code,
        timeframe=bar_res["timeframe"],
        indicator_result=ind_res,
        pa_features=pa_report,
        output_path=out_p,
    )
    click.echo(
        json.dumps(
            {
                "full_code": sym.full_code,
                "timeframe": bar_res["timeframe"],
                "preset": preset,
                "bars": len(bars),
                "output_path": str(out_p),
                "bytes": len(png_bytes),
            },
            ensure_ascii=False,
            indent=2,
        )
    )


# ==============================================================================
# 命令组 14：ths — 同花顺云端自选股只读单向增量同步（软停用保护备注与价位）
# ==============================================================================
@cli.group("ths")
def ths_cmd() -> None:
    """同花顺云端自选股只读单向同步与 PoC 验证工具。"""


@ths_cmd.command("poc")
@click.option("--cookie", default=None, help="同花顺浏览器 Cookie（默认读取环境变量 BIGB_THS_COOKIE）。")
@click.option("--base-url", default=None, help="覆盖同花顺云端接口 Base URL。")
@click.pass_context
def ths_poc(ctx: click.Context, cookie: str | None, base_url: str | None) -> None:
    """验证同花顺云端自选只读拉取与 SymbolNormalizer 标准化（零写库）。"""
    import os

    from bigb_stock.plugins.builtin.ths_watchlist import ThsCloudClient, run_ths_poc

    raw_cookie = (cookie or os.getenv("BIGB_THS_COOKIE", "")).strip()
    if not raw_cookie:
        raise click.ClickException("请通过 --cookie 或环境变量 BIGB_THS_COOKIE 提供同花顺 Cookie")
    client = ThsCloudClient(base_url=base_url) if base_url else None
    result = run_ths_poc(raw_cookie, client=client)
    click.echo(json.dumps(result, ensure_ascii=False, indent=2))
    if not result.get("ok"):
        ctx.exit(1)


@ths_cmd.command("sync")
@click.option("--dsn", default=None, help="PostgreSQL 连接串（默认自动解析 BIGB_PG_DSN / BIGB_PG_*）。")
@click.option("--cookie", default=None, help="可选一次性覆盖 Cookie（不传则使用加密库内已存 Cookie）。")
@click.option("--notify/--no-notify", default=True, show_default=True, help="Cookie 失效时是否推送异常告警。")
@click.pass_context
def ths_sync(ctx: click.Context, dsn: str | None, cookie: str | None, notify: bool) -> None:
    """执行同花顺云端自选单向增量同步（软停用保护个人备注与价位，并原子导出 manual_watch.json）。"""
    from bigb_stock.plugins.builtin.ths_watchlist import ThsWatchlistSyncService
    from bigb_stock.storage_pg import PostgresRepository, resolve_pg_dsn

    cfg = _load_cfg(ctx)
    repo = PostgresRepository(dsn or resolve_pg_dsn(cfg))
    router = _build_router(cfg) if notify else None
    # 同步后自动原子覆写 workspace/manual_watch.json，使盘中盯盘容器无需重启即可热加载变更
    svc = ThsWatchlistSyncService(
        repo,
        notifier=router,
        manual_watch_path=cfg.workspace_dir / "manual_watch.json",
    )
    res = svc.sync_once(raw_cookie=cookie)
    click.echo(json.dumps(res, ensure_ascii=False, indent=2))
    if not res.get("ok"):
        ctx.exit(1)


# ==============================================================================
# 命令组 15：indicators — 受限安全公式 DSL 求值与诊断（零 eval/exec）
# ==============================================================================
@cli.group("indicators")
def indicators_cmd() -> None:
    """受限安全公式指标 DSL 求值与诊断工具。"""


@indicators_cmd.command("eval-dsl")
@click.argument("exchange")
@click.argument("code")
@click.option("--formula", default=None, help="受限公式 DSL 字符串（与 --formula-file 二选一）。")
@click.option("--formula-file", type=click.Path(exists=True, dir_okay=False), default=None, help="从文件读取 DSL 公式。")
@click.option("--tf", default="1D", show_default=True, help="周期：1D/3D/1W/1M 或 1m..240m。")
@click.option("--adj", default="qfq", show_default=True, help="复权方式：qfq/hfq/raw。")
@click.option("--limit", type=int, default=120, show_default=True, help="加载 K 线根数。")
@click.option("--date", "as_of_date", default=None, help="截止交易日 YYYYMMDD。")
@click.pass_context
def indicators_eval_dsl(
    ctx: click.Context,
    exchange: str,
    code: str,
    formula: str | None,
    formula_file: str | None,
    tf: str,
    adj: str,
    limit: int,
    as_of_date: str | None,
) -> None:
    """在本地行情湖上安全解析并执行受限公式 DSL（零 eval/exec），输出绘图与信号摘要。"""
    from bigb_stock.api.bars_service import load_resampled_bars
    from bigb_stock.core.pit_reader import PointInTimeReader
    from bigb_stock.core.symbols import SymbolNormalizer
    from bigb_stock.indicators import DSLError, TdxIntradayProvider, evaluate_dsl

    if formula_file:
        formula_text = Path(formula_file).read_text(encoding="utf-8")
    elif formula:
        formula_text = formula
    else:
        raise click.ClickException("请通过 --formula 或 --formula-file 提供 DSL 公式")

    cfg = _load_cfg(ctx)
    sym = SymbolNormalizer.normalize(code, exchange=exchange)
    reader = PointInTimeReader(cfg.raw_dir)
    bar_res = load_resampled_bars(
        reader,
        code=sym.code,
        exchange=sym.exchange,
        tf=tf,
        adj=adj,
        limit=limit,
        as_of_date=as_of_date,
        intraday_provider=TdxIntradayProvider(),
    )
    bars = bar_res["bars"]
    if not bars:
        raise click.ClickException(f"未找到 {sym.full_code} 在周期 {tf} 下的行情数据")

    # 通过白名单递归下降解析器安全求值（严禁 eval/exec），语法或白名单违规直接以 ClickException 退出
    try:
        res = evaluate_dsl(formula_text, bars)
    except DSLError as exc:
        raise click.ClickException(f"DSL 校验失败: {exc}") from exc

    click.echo(
        json.dumps(
            {
                "full_code": sym.full_code,
                "timeframe": bar_res["timeframe"],
                "count": res["count"],
                "variables": res["variables"],
                "overlays_count": len(res["overlays"]),
                "panes_count": len(res["panes"]),
                "signals_count": len(res["signals"]),
                "latest_overlays": {o["label"]: o["latest"] for o in res["overlays"]},
                "latest_panes": {p["label"]: p["latest"] for p in res["panes"]},
                "signals": res["signals"][-10:],
            },
            ensure_ascii=False,
            indent=2,
        )
    )


# ==============================================================================
# 命令组 16：l2 — Level-2 逐笔成交按股/年转置 ETL、母单微结构精华表与 DuckDB 秒查工具
# ==============================================================================
@cli.group()
def l2() -> None:
    """Level-2 逐笔成交转置入库（按股/年 Parquet + 日频微结构精华表）与高速 SQL/筹码/大单查询。"""


def _l2_prepare_runtime(workers: int | None, mem_budget: str | None, fraction: float) -> Any:
    """在导入 Polars 之前锁定「剩余性能 × fraction」资源硬顶，并同步限制 Polars 内部线程池。"""
    from bigb_stock.l2.resources import compute_resource_budget, parse_size

    budget = compute_resource_budget(fraction, max_workers=workers, mem_budget_bytes=parse_size(mem_budget))
    # Polars 线程池在首次导入时固定；这里提前设置，保证解析与归并合计 CPU 不超硬顶
    os.environ.setdefault("POLARS_MAX_THREADS", str(budget.workers))
    return budget


def _l2_collect_symbols(symbols: str | None, symbols_file: str | None) -> frozenset[tuple[str, str]] | None:
    """合并 ``--symbols`` 与 ``--symbols-file`` 为标准化名单（都未提供时返回 ``None`` = 全市场）。"""
    if not symbols and not symbols_file:
        return None
    from bigb_stock.l2.symbols import load_symbols_file, parse_symbols_text

    keys: set[tuple[str, str]] = set()
    if symbols:
        keys |= parse_symbols_text(symbols)
    if symbols_file:
        keys |= load_symbols_file(symbols_file)
    if not keys:
        raise click.UsageError("名单为空：请检查 --symbols / --symbols-file")
    return frozenset(keys)


@l2.command("etl")
@click.option("--source-dir", required=True, help="原始按日逐笔归档根目录（支持 2018年/01月/*.7z、.zip 或日期目录）。")
@click.option("--store-dir", required=True, help="按「股票+年」明细 Parquet 输出目录（建议放在飞牛大容量盘）。")
@click.option("--raw-dir", default=None, help="行情湖 data/raw 路径（默认读取 BIGB_HOME/data/raw）。")
@click.option("--start-date", default="2018-01-01", show_default=True, help="起始日期（默认从 2018 年开始）。")
@click.option("--end-date", default=None, help="结束日期（缺省处理到最新归档）。")
@click.option("--symbols-file", default=None, help="逐笔明细关注名单文件（每行一个代码）；不传=全市场。日频精华表始终全市场。")
@click.option("--symbols", default=None, help="逐笔明细关注名单（逗号分隔，如 600732.SH,002677）。")
@click.option("--with-1m", is_flag=True, default=False, help="同时生成 1 分钟主力资金表 l2_bar_1m。")
@click.option("--no-ticks", is_flag=True, default=False, help="仅生成日频精华表，不写入按股逐笔明细 Parquet。")
@click.option("--no-micro", is_flag=True, default=False, help="仅转置按股逐笔明细，不生成日频精华表。")
@click.option("--workers", type=int, default=None, help="并发线程数（默认 = 当前空闲 CPU × 资源比例）。")
@click.option("--mem-budget", default=None, help="内存硬顶（如 4G；默认 = 当前剩余内存 × 资源比例）。")
@click.option("--resource-fraction", type=float, default=0.70, show_default=True, help="占用剩余性能的比例硬顶。")
@click.option("--temp-dir", default=None, help="临时解压目录（默认系统临时目录，建议 SSD）。")
@click.option("--no-resume", is_flag=True, default=False, help="忽略断点，重跑区间内全部交易日。")
@click.option("--duckdb-view", default=None, help="ETL 完成后顺手刷新只读 DuckDB 视图文件路径（如 l2_ticks.duckdb）。")
@click.pass_context
def l2_etl(
    ctx: click.Context,
    source_dir: str,
    store_dir: str,
    raw_dir: str | None,
    start_date: str,
    end_date: str | None,
    symbols_file: str | None,
    symbols: str | None,
    with_1m: bool,
    no_ticks: bool,
    no_micro: bool,
    workers: int | None,
    mem_budget: str | None,
    resource_fraction: float,
    temp_dir: str | None,
    no_resume: bool,
    duckdb_view: str | None,
) -> None:
    """断点续跑 L2 转置：全市场 l2_daily_micro + 名单内按股/年逐笔明细（按剩余性能 70% 硬顶调度）。"""
    budget = _l2_prepare_runtime(workers, mem_budget, resource_fraction)
    tick_symbols = _l2_collect_symbols(symbols, symbols_file)
    from bigb_stock.l2 import L2ETLConfig, L2TickStore, run_l2_etl

    cfg = _load_cfg(ctx)
    target_raw = Path(raw_dir).expanduser() if raw_dir else cfg.raw_dir
    etl_cfg = L2ETLConfig(
        source_dir=Path(source_dir).expanduser(),
        store_dir=Path(store_dir).expanduser(),
        raw_dir=target_raw,
        start_date=start_date,
        end_date=end_date,
        write_by_stock_ticks=not no_ticks,
        write_daily_micro=not no_micro,
        write_bars_1m=with_1m,
        workers=budget.workers,
        mem_budget_bytes=budget.mem_budget_bytes,
        resource_fraction=resource_fraction,
        tick_symbols=tick_symbols,
        temp_dir=Path(temp_dir).expanduser() if temp_dir else None,
        resume=not no_resume,
    )
    report = run_l2_etl(etl_cfg)
    payload = report.to_dict()
    if duckdb_view and not no_ticks:
        view_path = L2TickStore(etl_cfg.store_dir).create_duckdb_view(duckdb_view)
        payload["duckdb_view"] = str(view_path)
    click.echo(json.dumps(payload, ensure_ascii=False, indent=2))


@l2.command("backfill")
@click.option("--source-dir", required=True, help="原始按日逐笔归档根目录。")
@click.option("--store-dir", required=True, help="按股/年逐笔明细库根目录。")
@click.option("--symbols", default=None, help="要补提历史逐笔的代码（逗号分隔）。")
@click.option("--symbols-file", default=None, help="要补提的代码名单文件。")
@click.option("--start-date", default="2018-01-01", show_default=True, help="补提起始日期。")
@click.option("--end-date", default=None, help="补提结束日期。")
@click.option("--workers", type=int, default=None, help="并发线程数（默认自动）。")
@click.option("--mem-budget", default=None, help="内存硬顶（默认自动）。")
@click.option("--resource-fraction", type=float, default=0.70, show_default=True, help="占用剩余性能的比例硬顶。")
@click.option("--temp-dir", default=None, help="临时解压目录。")
def l2_backfill(
    source_dir: str,
    store_dir: str,
    symbols: str | None,
    symbols_file: str | None,
    start_date: str,
    end_date: str | None,
    workers: int | None,
    mem_budget: str | None,
    resource_fraction: float,
    temp_dir: str | None,
) -> None:
    """为新加入名单的股票从原始 .7z 补提历史逐笔（只解压这几只的 CSV，独立断点，可中断续跑）。"""
    import hashlib

    budget = _l2_prepare_runtime(workers, mem_budget, resource_fraction)
    tick_symbols = _l2_collect_symbols(symbols, symbols_file)
    if tick_symbols is None:
        raise click.UsageError("backfill 必须指定 --symbols 或 --symbols-file")
    from bigb_stock.l2 import L2ETLConfig, run_l2_etl

    sym_list = sorted(f"{c}.{e}" for e, c in tick_symbols)
    tag = "backfill_" + hashlib.sha1(",".join(sym_list).encode("ascii")).hexdigest()[:10]
    store = Path(store_dir).expanduser()
    etl_cfg = L2ETLConfig(
        source_dir=Path(source_dir).expanduser(),
        store_dir=store,
        raw_dir=store / "_unused_raw",
        start_date=start_date,
        end_date=end_date,
        write_by_stock_ticks=True,
        write_daily_micro=False,
        write_bars_1m=False,
        workers=budget.workers,
        mem_budget_bytes=budget.mem_budget_bytes,
        resource_fraction=resource_fraction,
        tick_symbols=tick_symbols,
        temp_dir=Path(temp_dir).expanduser() if temp_dir else None,
        state_tag=tag,
    )
    payload = run_l2_etl(etl_cfg).to_dict()
    payload["state_tag"] = tag
    payload["symbols"] = sym_list
    click.echo(json.dumps(payload, ensure_ascii=False, indent=2))


@l2.command("export-symbols")
@click.option("--out", "out_path", required=True, help="输出名单文件路径（如 $BIGB_HOME/config/l2_symbols.txt）。")
@click.option("--watchlist/--no-watchlist", default=True, show_default=True, help="包含 PostgreSQL 自选表（含已停用条目）。")
@click.option("--picks/--no-picks", default=True, show_default=True, help="包含历史每日精选 workspace/daily_picks。")
@click.option("--include-signals", is_flag=True, default=False, help="额外包含历史全部信号候选（数量较多）。")
@click.option("--since", default=None, help="只收集该日期之后的精选/信号。")
@click.option("--extra", default=None, help="额外手工追加的代码（逗号分隔）。")
@click.option("--merge/--overwrite", default=True, show_default=True, help="与已有名单文件合并（只增不减）。")
@click.option("--dsn", default=None, help="可选 PostgreSQL DSN（默认读取配置）。")
@click.pass_context
def l2_export_symbols(
    ctx: click.Context,
    out_path: str,
    watchlist: bool,
    picks: bool,
    include_signals: bool,
    since: str | None,
    extra: str | None,
    merge: bool,
    dsn: str | None,
) -> None:
    """从自选表 + 历史策略标的导出逐笔明细关注名单（默认与旧名单合并，只增不减）。"""
    from bigb_stock.l2.symbols import (
        collect_daily_picks_symbols,
        collect_signal_snapshot_symbols,
        collect_watchlist_symbols,
        load_symbols_file,
        parse_symbols_text,
        write_symbols_file,
    )

    cfg = _load_cfg(ctx)
    sources: dict[str, int] = {}
    keys: set[tuple[str, str]] = set()
    target = Path(out_path).expanduser()
    if merge and target.exists():
        prev = load_symbols_file(target)
        sources["previous_file"] = len(prev)
        keys |= prev
    if watchlist:
        from bigb_stock.storage_pg import PostgresRepository, resolve_pg_dsn

        wl = collect_watchlist_symbols(PostgresRepository(dsn or resolve_pg_dsn(cfg)))
        sources["watchlist"] = len(wl)
        keys |= wl
    if picks:
        pk = collect_daily_picks_symbols(cfg.workspace_dir, start_date=since)
        sources["daily_picks"] = len(pk)
        keys |= pk
    if include_signals:
        sg = collect_signal_snapshot_symbols(cfg.artifacts_dir, start_date=since)
        sources["signals_snapshot"] = len(sg)
        keys |= sg
    if extra:
        ex = parse_symbols_text(extra)
        sources["extra"] = len(ex)
        keys |= ex
    write_symbols_file(target, keys, header="bigb l2 逐笔明细关注名单（自动生成，可手工追加）")
    click.echo(json.dumps({"out": str(target), "total": len(keys), "sources": sources}, ensure_ascii=False, indent=2))


@l2.command("compact")
@click.option("--store-dir", required=True, help="按股/年逐笔明细库根目录。")
@click.option("--year", required=True, help="待归并暂存桶的四位年份（如 2025）。")
@click.option("--chunk-stocks", type=int, default=200, show_default=True, help="单批股票数上限（真正分批依据为内存硬顶）。")
@click.option("--mem-budget", default=None, help="内存硬顶（默认 = 剩余内存 × 70%）。")
def l2_compact(store_dir: str, year: str, chunk_stocks: int, mem_budget: str | None) -> None:
    """手动归并指定年份未完成的暂存分桶至最终单股年度 Parquet 文件。"""
    budget = _l2_prepare_runtime(None, mem_budget, 0.70)
    from bigb_stock.l2 import compact_year_staging

    n = compact_year_staging(store_dir, year, chunk_stocks=chunk_stocks, mem_budget_bytes=budget.mem_budget_bytes)
    click.echo(json.dumps({"year": year, "compacted_stock_files": n}, ensure_ascii=False, indent=2))

@l2.command("query")
@click.argument("symbol")
@click.option("--store-dir", required=True, help="按股/年逐笔明细库根目录。")
@click.option("--start-date", required=True, help="起始日期 YYYYMMDD 或 YYYY-MM-DD。")
@click.option("--end-date", default=None, help="结束日期（默认等于起始日期）。")
@click.option("--side", type=click.Choice(["B", "S"], case_sensitive=False), default=None, help="过滤主买(B)/主卖(S)。")
@click.option("--min-amount", type=float, default=None, help="单笔成交额下限（元）。")
@click.option("--min-parent", type=float, default=None, help="主动方原始母单规模下限（元）。")
@click.option("--start-time", default=None, help="日内起始时间（如 09:30:00）。")
@click.option("--end-time", default=None, help="日内结束时间（如 10:00:00）。")
@click.option("--limit", type=int, default=50, show_default=True, help="返回最大逐笔条数。")
def l2_query(
    symbol: str,
    store_dir: str,
    start_date: str,
    end_date: str | None,
    side: str | None,
    min_amount: float | None,
    min_parent: float | None,
    start_time: str | None,
    end_time: str | None,
    limit: int,
) -> None:
    """按股票与日期区间毫秒级查询逐笔明细（零解压，直接顺读单股年度 Parquet）。"""
    from bigb_stock.l2 import L2TickStore, format_time_ms

    store = L2TickStore(store_dir)
    df = store.query_ticks(
        symbol,
        start_date,
        end_date,
        side=side,
        min_amount_yuan=min_amount,
        min_parent_yuan=min_parent,
        start_time=start_time,
        end_time=end_time,
        limit=limit,
    )
    rows = df.to_dicts()
    for r in rows:
        r["time_str"] = format_time_ms(int(r.get("trade_time_ms") or 0))
    click.echo(json.dumps({"symbol": symbol, "count": len(rows), "rows": rows}, ensure_ascii=False, indent=2))


@l2.command("profile")
@click.argument("symbol")
@click.option("--store-dir", required=True, help="按股/年逐笔明细库根目录。")
@click.option("--start-date", required=True, help="起始日期 YYYYMMDD 或 YYYY-MM-DD。")
@click.option("--end-date", default=None, help="结束日期（默认等于起始日期）。")
@click.option("--bins", type=int, default=24, show_default=True, help="价格分桶档位数。")
def l2_profile(symbol: str, store_dir: str, start_date: str, end_date: str | None, bins: int) -> None:
    """计算单只股票指定区间内的分价筹码分布（Volume Profile）、POC 主筹码峰与 70% 价值区。"""
    from bigb_stock.l2 import L2TickStore

    res = L2TickStore(store_dir).volume_profile(symbol, start_date, end_date, bins=bins)
    click.echo(json.dumps(res, ensure_ascii=False, indent=2))


@l2.command("whales")
@click.argument("symbol")
@click.option("--store-dir", required=True, help="按股/年逐笔明细库根目录。")
@click.option("--date", "trade_date", required=True, help="目标交易日 YYYYMMDD 或 YYYY-MM-DD。")
@click.option("--min-parent", type=float, default=1_000_000.0, show_default=True, help="特大单母单门槛（元）。")
@click.option("--window-sec", type=int, default=60, show_default=True, help="攻击波段聚合窗口（秒）。")
@click.option("--top-k", type=int, default=20, show_default=True, help="输出金额最大的前 K 次主力异动。")
def l2_whales(
    symbol: str,
    store_dir: str,
    trade_date: str,
    min_parent: float,
    window_sec: int,
    top_k: int,
) -> None:
    """输出单只股票当日主力大单/抢筹扫单攻击时间轴（可直接用于复盘与 AI 事实段）。"""
    from bigb_stock.l2 import L2TickStore

    events = L2TickStore(store_dir).whale_timeline(
        symbol,
        trade_date,
        min_parent_yuan=min_parent,
        window_sec=window_sec,
        top_k=top_k,
    )
    click.echo(json.dumps({"symbol": symbol, "trade_date": trade_date, "events": events}, ensure_ascii=False, indent=2))


@l2.command("build-duckdb-view")
@click.option("--store-dir", required=True, help="按股/年逐笔明细库根目录。")
@click.option("--db-path", required=True, help="输出只读 DuckDB 视图库文件路径（如 /vol1/l2_ticks.duckdb）。")
def l2_build_duckdb_view(store_dir: str, db_path: str) -> None:
    """生成轻量级 DuckDB SQL 视图库（仅数 KB），方便 DataGrip / DBeaver / Python 直接 SQL 查逐笔。"""
    from bigb_stock.l2 import L2TickStore

    out = L2TickStore(store_dir).create_duckdb_view(db_path)
    click.echo(json.dumps({"duckdb_view": str(out), "view_name": "l2_ticks"}, ensure_ascii=False, indent=2))


# ==============================================================================
# 命令组 17：wind — Wind AliceMarket MCP 只读情报通道状态诊断、握手探测与排雷实测
# ==============================================================================
@cli.group()
def wind() -> None:
    """Wind AliceMarket 只读情报 MCP 诊断、探测与个股公告排雷（严禁写行情湖）。"""


def _build_cli_wind_client(
    ctx: click.Context,
    *,
    url: str | None = None,
    transport: str = "streamable_http",
    timeout: float = 20.0,
):
    """按 CLI 配置或临时 `--url` 构造只读 Wind MCP 客户端，密钥始终由 `secrets.env`/环境变量注入。"""
    from bigb_stock.review.mcp_intel import WindMCPIntelClient

    cfg = _load_cfg(ctx)
    if url:
        return WindMCPIntelClient(
            endpoint_url=url,
            token=cfg.wind_mcp_token or None,
            transport=transport,
            timeout_sec=timeout,
        )
    return WindMCPIntelClient.from_app_config(cfg)


@wind.command("status")
@click.pass_context
def wind_status(ctx: click.Context) -> None:
    """查看 Wind MCP 脱敏配置状态（绝不打印 Token 明文）。"""
    client = _build_cli_wind_client(ctx)
    click.echo(json.dumps(client.status_dict(), ensure_ascii=False, indent=2))


@wind.command("ping")
@click.option("--url", default=None, help="临时覆盖测试的 Wind MCP 端点 URL（无需先改 mcp_servers.toml）。")
@click.option(
    "--use-default-url",
    is_flag=True,
    default=False,
    help="未启用 mcp_servers.toml 时直接探测官方默认入口 https://mcp.wind.com.cn/vserver_wind_tools/mcp/。",
)
@click.option("--transport", default="streamable_http", show_default=True, help="MCP 传输协议模式。")
@click.option("--topic", default="risk_check", show_default=True, help="预匹配工具的主题名称。")
@click.option("--timeout", type=float, default=20.0, show_default=True, help="单次请求超时时间（秒）。")
@click.option("--show-tools", is_flag=True, default=False, help="打印远端 tools/list 完整工具名与参数列表。")
@click.pass_context
def wind_ping(
    ctx: click.Context,
    url: str | None,
    use_default_url: bool,
    transport: str,
    topic: str,
    timeout: float,
    show_tools: bool,
) -> None:
    """测试 Wind MCP 握手（initialize + tools/list）并列出已发现的只读工具。"""
    from bigb_stock.review.mcp_intel import DEFAULT_WIND_MCP_URL

    resolved_url = url or (DEFAULT_WIND_MCP_URL if use_default_url else None)
    client = _build_cli_wind_client(ctx, url=resolved_url, transport=transport, timeout=timeout)
    res = client.ping(topic=topic)
    if not show_tools:
        for item in res.get("results", []):
            tools = item.get("tools") or []
            item["sample_tools"] = [t.get("name", "") for t in tools[:25]]
            item.pop("tools", None)
    click.echo(json.dumps(res, ensure_ascii=False, indent=2))
    if not res.get("ok"):
        raise SystemExit(1)


@wind.command("check")
@click.argument("symbol")
@click.option("--topic", default="risk_check", show_default=True, help="查询主题（risk_check/announcements/events/news/financials）。")
@click.option("--tool", "tool_name", default=None, help="显式指定远端只读工具名（如 get_company_announcements）。")
@click.option("--days", "lookback_days", type=int, default=90, show_default=True, help="向前检索天数窗口。")
@click.option("--date", "trade_date", default=None, help="参考日期 YYYYMMDD 或 YYYY-MM-DD（默认今天）。")
@click.option("--url", default=None, help="临时覆盖测试的 Wind MCP 端点 URL。")
@click.option("--transport", default="streamable_http", show_default=True, help="MCP 传输协议模式。")
@click.pass_context
def wind_check(
    ctx: click.Context,
    symbol: str,
    topic: str,
    tool_name: str | None,
    lookback_days: int,
    trade_date: str | None,
    url: str | None,
    transport: str,
) -> None:
    """对单只标的执行 Wind MCP 只读公告/风险排雷查询（绝不写入行情湖）。"""
    client = _build_cli_wind_client(ctx, url=url, transport=transport)
    res = client.query(
        symbol,
        topic=topic,
        trade_date=trade_date,
        lookback_days=lookback_days,
        tool_name=tool_name,
    )
    click.echo(json.dumps(res, ensure_ascii=False, indent=2))
    if not res.get("ok"):
        raise SystemExit(1)


@wind.command("call")
@click.argument("tool_name")
@click.option("--args", "args_json", default="{}", show_default=True, help="传给远端工具的 JSON 对象参数。")
@click.option("--server", "server_name", default=None, help="多服务配置时指定 mcp_servers.toml 中的服务名。")
@click.option("--url", default=None, help="临时覆盖测试的 Wind MCP 端点 URL。")
@click.option("--transport", default="streamable_http", show_default=True, help="MCP 传输协议模式。")
@click.pass_context
def wind_call(
    ctx: click.Context,
    tool_name: str,
    args_json: str,
    server_name: str | None,
    url: str | None,
    transport: str,
) -> None:
    """直接调用指定的 Wind MCP 只读工具并打印结构化结果（调试/联调用）。"""
    try:
        parsed_args = json.loads(args_json)
    except json.JSONDecodeError as exc:
        raise click.BadParameter(f"--args 必须是合法 JSON 对象: {exc}") from exc
    if not isinstance(parsed_args, dict):
        raise click.BadParameter("--args 必须是 JSON 对象（例如 '{\"wind_code\": \"000001.SZ\"}'）")
    client = _build_cli_wind_client(ctx, url=url, transport=transport)
    res = client.call_tool(tool_name, parsed_args, server_name=server_name)
    click.echo(json.dumps(res, ensure_ascii=False, indent=2))
    if not res.get("ok"):
        raise SystemExit(1)


if __name__ == "__main__":
    cli()
